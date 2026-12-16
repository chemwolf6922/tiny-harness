//go:build linux

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	"io"
	"os"
	"regexp"
	"syscall"
)

const mediaStage = ".freeze.tmp"

var (
	mediaName  = regexp.MustCompile(`^[0-9a-f]{64}\.(png|jpeg)$`)
	imageSlots = make(chan struct{}, 2)
)

// FrozenImage describes the exact bytes available for replay, not the source.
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

func mediaRef(data []byte, format string) string {
	return fmt.Sprintf("%x.%s", sha256.Sum256(data), format)
}

// FreezeImage normalizes a PNG or JPEG and durably publishes it before its
// reference can be used in a message. All stores share the image memory limit.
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
	img, format, err := decodeImage(src)
	if err != nil {
		return FrozenImage{}, err
	}
	data, format, err := encodeImage(img, format)
	if err != nil {
		return FrozenImage{}, err
	}
	ref := mediaRef(data, format)
	s.mediaMu.Lock()
	defer s.mediaMu.Unlock()
	if err := ctx.Err(); err != nil {
		return FrozenImage{}, err
	}
	if err := publishMedia(s.media, ref, data); err != nil {
		return FrozenImage{}, fmt.Errorf("freeze image: %w", err)
	}
	return FrozenImage{Ref: ref, Width: img.Bounds().Dx(), Height: img.Bounds().Dy(), Bytes: len(data)}, nil
}

func publishMedia(dir *os.File, ref string, data []byte) error {
	if _, err := readMedia(dir, ref); err == nil {
		// A previous rename may have succeeded but failed its directory sync.
		return dir.Sync()
	} else if !errors.Is(err, os.ErrNotExist) {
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
	return readMedia(s.media, ref)
}

func readMedia(dir *os.File, ref string) ([]byte, error) {
	if !mediaName.MatchString(ref) {
		return nil, errors.New("invalid media reference")
	}
	file, size, err := openRegular(dir, ref, os.O_RDONLY)
	if err != nil {
		return nil, fmt.Errorf("open frozen image: %w", err)
	}
	defer file.Close()
	if size > maxMediaBytes {
		return nil, errors.New("frozen image exceeds 2 MiB")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxMediaBytes+1))
	if err != nil || int64(len(data)) != size {
		return nil, errors.New("cannot read frozen image")
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || max(cfg.Width, cfg.Height) > maxMediaEdge || mediaRef(data, format) != ref {
		return nil, errors.New("invalid frozen image")
	}
	return data, nil
}
