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
	"syscall"

	"github.com/cespare/xxhash/v2"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const mediaStage = ".freeze.tmp"

var (
	mediaName  = regexp.MustCompile(`^[0-9a-f]{16}\.jpeg$`)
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
	dir, err := openAt(data, "media", os.O_RDONLY|syscall.O_DIRECTORY)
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
	if err := syscall.Unlinkat(int(dir.Fd()), mediaStage); err != nil && !errors.Is(err, os.ErrNotExist) {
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
	select {
	case imageSlots <- struct{}{}:
		defer func() { <-imageSlots }()
	case <-ctx.Done():
		return FrozenImage{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return FrozenImage{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return FrozenImage{}, os.ErrClosed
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
		return FrozenImage{}, fmt.Errorf("freeze image: %w", err)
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
		err = syscall.Renameat(fd, mediaStage, fd, ref)
	}
	if err != nil {
		return errors.Join(err, syscall.Unlinkat(fd, mediaStage))
	}
	return dir.Sync()
}

// ReadMedia resolves a journal reference only against the private media
// directory. Missing or altered content is never replaced from the sandbox.
func (s *Store) ReadMedia(ref string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return nil, os.ErrClosed
	}
	if !mediaName.MatchString(ref) {
		return nil, errors.New("invalid media reference")
	}
	data, err := readMedia(s.media, ref)
	if err != nil {
		return nil, err
	}
	if mediaRef(data) != ref {
		return nil, errors.New("invalid frozen image")
	}
	return data, nil
}

func readMedia(dir *os.File, ref string) ([]byte, error) {
	file, size, err := openRegular(dir, ref, os.O_RDONLY)
	if err != nil {
		return nil, fmt.Errorf("open frozen image: %w", err)
	}
	defer file.Close()
	if size <= 0 || size > protocol.MaxFileUploadBytes {
		return nil, errors.New("invalid frozen image size")
	}
	data := make([]byte, size+1)
	n, err := file.ReadAt(data, 0)
	if err != io.EOF || int64(n) != size {
		return nil, errors.New("cannot read frozen image")
	}
	return data[:n], nil
}
