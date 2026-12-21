//go:build linux

package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sys/unix"
)

const mediaStage = ".freeze.tmp"

var (
	mediaName = regexp.MustCompile(`^[0-9a-f]{16}\.jpeg$`)
	// Allow two concurrent images across chats: each full-size RGBA buffer
	// alone can take 64 MiB, in addition to the source and JPEG data.
	imageSlots = make(chan struct{}, 2)
)

// FrozenImage describes the exact JPEG available for replay.
type FrozenImage struct {
	Ref    string `json:"media_ref"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Bytes  int    `json:"bytes"`
}

func (s *Store) openMedia(data *os.File) error {
	dir, err := openAt(data, "media", os.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	s.media = dir
	info, err := dir.Stat()
	if err != nil || info.Mode().Perm()&0o077 != 0 {
		return errors.New("expected a private directory")
	}
	// The writer lock is held. A crash before rename can leave only this
	// unpublished file; completed images never need to be rewritten.
	if err := unix.Unlinkat(int(dir.Fd()), mediaStage, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove incomplete image: %w", err)
	}
	return probeAndSync(dir)
}

func mediaRef(data []byte) string {
	return fmt.Sprintf("%016x.jpeg", xxhash.Sum64(data))
}

// FreezeImage preserves JPEGs verbatim and converts PNG, static WebP or the
// first GIF frame at original resolution. The snapshot is durable on return.
func (s *Store) FreezeImage(ctx context.Context, src []byte) (FrozenImage, error) {
	return s.FreezeImageFrom(ctx, func() ([]byte, error) { return src, nil })
}

// AcquireImageSlot shares the process-wide decode budget across image sources.
func AcquireImageSlot(ctx context.Context) (release func(), err error) {
	select {
	case imageSlots <- struct{}{}:
		return func() { <-imageSlots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// FreezeImageFrom reserves an image slot before loading the source, so
// concurrent downloads don't buffer images while waiting to decode them.
func (s *Store) FreezeImageFrom(ctx context.Context, load func() ([]byte, error)) (FrozenImage, error) {
	release, err := AcquireImageSlot(ctx)
	if err != nil {
		return FrozenImage{}, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return FrozenImage{}, err
	}
	src, err := load()
	if err != nil {
		return FrozenImage{}, err
	}
	if err := ctx.Err(); err != nil {
		return FrozenImage{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return FrozenImage{}, fmt.Errorf("%w: %w", ErrPersistence, os.ErrClosed)
	}
	data, cfg, err := snapshotJPEG(src)
	if err != nil {
		return FrozenImage{}, err
	}
	ref := mediaRef(data)
	s.mediaMu.Lock()
	defer s.mediaMu.Unlock()
	if err := ctx.Err(); err != nil {
		return FrozenImage{}, err
	}
	if err := publishMedia(s.media, ref, data); err != nil {
		return FrozenImage{}, fmt.Errorf("%w: freeze image: %w", ErrPersistence, err)
	}
	return FrozenImage{Ref: ref, Width: cfg.Width, Height: cfg.Height, Bytes: len(data)}, nil
}

func publishMedia(dir *os.File, ref string, data []byte) error {
	existing, err := readMedia(dir, ref)
	if err == nil {
		// xxHash identifies a candidate for reuse, not proof of equality.
		if !bytes.Equal(existing, data) {
			return errors.New("media reference already contains different bytes")
		}
		// A previous rename may have succeeded but failed its directory sync.
		return dir.Sync()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := openAt(dir, mediaStage, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return err
	}
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	fd := int(dir.Fd())
	if err == nil {
		err = unix.Renameat(fd, mediaStage, fd, ref)
	}
	if err != nil {
		return errors.Join(err, unix.Unlinkat(fd, mediaStage, 0))
	}
	return dir.Sync()
}

// ReadMedia resolves a journal reference only against the private media
// directory. Missing or altered content is never replaced from the sandbox.
func (s *Store) ReadMedia(ref string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return nil, fmt.Errorf("%w: %w", ErrPersistence, os.ErrClosed)
	}
	if !mediaName.MatchString(ref) {
		return nil, errors.New("invalid media reference")
	}
	data, err := readMedia(s.media, ref)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPersistence, err)
	}
	if mediaRef(data) != ref {
		return nil, fmt.Errorf("%w: invalid frozen image", ErrPersistence)
	}
	return data, nil
}

func readMedia(dir *os.File, ref string) ([]byte, error) {
	file, size, err := openRegular(dir, ref, os.O_RDONLY)
	if err != nil {
		return nil, fmt.Errorf("open frozen image: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, errors.New("cannot read frozen image")
	}
	if size == 0 || int64(len(data)) != size {
		return nil, errors.New("invalid frozen image size")
	}
	return data, nil
}
