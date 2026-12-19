//go:build linux

package store

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
)

func pngBytes(t *testing.T, img image.Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.NoCompression}
	if err := enc.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sourceJPEG(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, image.NewGray(image.Rect(0, 0, 2048, 16)), nil); err != nil {
		t.Fatal(err)
	}
	// A JPEG comment makes any decode/re-encode round trip observable.
	return bytes.Join([][]byte{buf.Bytes()[:2], []byte("\xff\xfe\x00\x06test"), buf.Bytes()[2:]}, nil)
}

func TestFrozenImageReplayAfterRestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	want := sourceJPEG(t)
	src := bytes.Clone(want)
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	clear(src)
	if meta.Ref != fmt.Sprintf("%016x.jpeg", xxhash.Sum64(want)) || meta.Bytes != len(want) || meta.Width != 2048 || meta.Height != 16 {
		t.Fatalf("wrong snapshot metadata: %+v", meta)
	}
	path := filepath.Join(dir, "media", meta.Ref)
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("snapshot permissions: %v, %v", info, err)
	}
	msg := Message{TurnID: "t1", Role: "user", MediaRefs: []string{meta.Ref}}
	if _, err := s.Append("oc_one", msg); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadMedia(meta.Ref); !errors.Is(err, os.ErrClosed) || !errors.Is(err, ErrPersistence) {
		t.Fatalf("read after close: %v", err)
	}
	if _, err := s.FreezeImage(t.Context(), want); !errors.Is(err, os.ErrClosed) || !errors.Is(err, ErrPersistence) {
		t.Fatalf("freeze after close: %v", err)
	}

	stage := filepath.Join(dir, "media", mediaStage)
	if err := os.WriteFile(stage, []byte("torn"), 0o600); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incomplete snapshot survived recovery: %v", err)
	}
	var got []byte
	err = s.Replay("oc_one", func(rec Record) error {
		if len(rec.MediaRefs) != 1 || rec.MediaRefs[0] != meta.Ref {
			t.Fatal("lost media reference")
		}
		var err error
		got, err = s.ReadMedia(rec.MediaRefs[0])
		return err
	})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("frozen bytes changed on replay: %v", err)
	}
}

func TestFreezePNGKeepsResolutionAndQuality(t *testing.T) {
	s := openStore(t, t.TempDir())
	// Noise produces a JPEG larger than 2 MiB at high quality.
	img := image.NewNRGBA(image.Rect(0, 0, 2048, 1280))
	rand.NewChaCha8([32]byte{}).Read(img.Pix)
	for i := 3; i < len(img.Pix); i += 4 {
		img.Pix[i] = 255
	}
	clear(img.Pix[:16*img.Stride])
	meta, err := s.FreezeImage(t.Context(), pngBytes(t, img))
	if err != nil {
		t.Fatal(err)
	}
	data, err := s.ReadMedia(meta.Ref)
	if err != nil || len(data) <= 2<<20 || meta.Bytes != len(data) || meta.Ref != mediaRef(data) {
		t.Fatalf("expected full-quality JPEG: %+v, %v", meta, err)
	}
	got, err := jpeg.Decode(bytes.NewReader(data))
	if err != nil || got.Bounds() != img.Bounds() || image.Pt(meta.Width, meta.Height) != img.Bounds().Size() {
		t.Fatalf("expected original resolution: %+v, %v", meta, err)
	}
	if r, g, b, _ := got.At(0, 0).RGBA(); min(r, g, b) < 64000 {
		t.Fatal("transparent pixels were not flattened onto white")
	}
	again, err := s.FreezeImage(t.Context(), data)
	if err != nil || again != meta {
		t.Fatalf("reusing the JPEG changed its contents: %+v, %v", again, err)
	}
}

func TestFreezeGIFAndWebP(t *testing.T) {
	s := openStore(t, t.TempDir())
	var buf bytes.Buffer
	if err := gif.Encode(&buf, image.NewGray(image.Rect(0, 0, 3, 2)), nil); err != nil {
		t.Fatal(err)
	}
	webp, err := base64.StdEncoding.DecodeString("UklGRh4AAABXRUJQVlA4TBEAAAAvAkAAAAdQwP4XpP+BiOh/AAA=")
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range [][]byte{buf.Bytes(), webp} {
		meta, err := s.FreezeImage(t.Context(), src)
		if err != nil {
			t.Fatal(err)
		}
		data, err := s.ReadMedia(meta.Ref)
		if err != nil {
			t.Fatal(err)
		}
		if img, err := jpeg.Decode(bytes.NewReader(data)); err != nil || img.Bounds() != image.Rect(0, 0, 3, 2) {
			t.Fatalf("expected 3x2 JPEG: %v", err)
		}
	}
}

func TestFreezeRejectsBadSources(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	pngSrc := pngBytes(t, image.NewGray(image.Rect(0, 0, 4, 4)))
	jpegSrc := sourceJPEG(t)
	for _, src := range [][]byte{
		nil, []byte("secret-fixture"), pngSrc[:len(pngSrc)-8], jpegSrc[:len(jpegSrc)-8],
		pngBytes(t, image.NewGray(image.Rect(0, 0, 4097, 1))),
		pngBytes(t, image.NewGray(image.Rect(0, 0, 1, 4097))),
	} {
		if meta, err := s.FreezeImage(t.Context(), src); err == nil || meta.Ref != "" || strings.Contains(err.Error(), "secret-") {
			t.Fatalf("expected sanitized rejection, got %+v, %v", meta, err)
		}
	}
	if entries, err := os.ReadDir(filepath.Join(dir, "media")); err != nil || len(entries) != 0 {
		t.Fatalf("failed decode left files behind: %v, %v", entries, err)
	}
}

func TestLargeJPEGReplay(t *testing.T) {
	s := openStore(t, t.TempDir())
	// Padding after the JPEG keeps the decode small while exercising large files.
	src := make([]byte, (100<<20)+1)
	copy(src, sourceJPEG(t))
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadMedia(meta.Ref); err != nil || !bytes.Equal(got, src) {
		t.Fatalf("replayed %d of %d bytes: %v", len(got), len(src), err)
	}
}

func TestConcurrentFreezeDeduplicates(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	src := pngBytes(t, image.NewGray(image.Rect(0, 0, 16, 16)))
	var wg sync.WaitGroup
	var snapshots [12]FrozenImage
	for i := range snapshots {
		wg.Go(func() {
			meta, err := s.FreezeImage(t.Context(), src)
			if err != nil {
				t.Error(err)
			}
			snapshots[i] = meta
		})
	}
	wg.Wait()
	for _, meta := range snapshots {
		if meta != snapshots[0] {
			t.Fatal("identical sources produced different snapshots")
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "media"))
	if err != nil || len(entries) != 1 || entries[0].Name() != snapshots[0].Ref {
		t.Fatalf("expected one committed image: %v, %v", entries, err)
	}
	first, err := entries[0].Info()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.FreezeImage(t.Context(), src); err != nil {
		t.Fatal(err)
	}
	if after, err := os.Stat(filepath.Join(dir, "media", first.Name())); err != nil || !os.SameFile(first, after) {
		t.Fatal("duplicate replaced the existing file")
	}
}

func TestMediaCollisionKeepsOriginal(t *testing.T) {
	s := openStore(t, t.TempDir())
	src := sourceJPEG(t)
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	other := bytes.Replace(src, []byte("test"), []byte("diff"), 1)
	if err := publishMedia(s.media, meta.Ref, other); err == nil {
		t.Fatal("reused a matching name for different bytes")
	}
	if got, err := s.ReadMedia(meta.Ref); err != nil || !bytes.Equal(got, src) {
		t.Fatalf("original snapshot was not preserved: %v", err)
	}
}

func TestImageAdmissionIsCancelable(t *testing.T) {
	s := openStore(t, t.TempDir())
	src := pngBytes(t, image.NewGray(image.Rect(0, 0, 8, 8)))
	imageSlots <- struct{}{}
	imageSlots <- struct{}{}
	defer func() { <-imageSlots; <-imageSlots }()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if meta, err := s.FreezeImage(ctx, src); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrPersistence) || meta.Ref != "" {
		t.Fatalf("third operation did not wait for admission: %+v, %v", meta, err)
	}
}

func TestImageInputErrorsAreNotPersistenceFailures(t *testing.T) {
	s := openStore(t, t.TempDir())
	downloadErr := errors.New("download failed")
	for _, test := range []struct {
		name string
		data []byte
		err  error
		want error
	}{
		{"download", nil, downloadErr, downloadErr},
		{"invalid image", []byte("not an image"), nil, ErrInvalidImage},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := s.FreezeImageFrom(t.Context(), func() ([]byte, error) { return test.data, test.err })
			if !errors.Is(err, test.want) || errors.Is(err, ErrPersistence) {
				t.Fatalf("misclassified input failure: %v", err)
			}
		})
	}
}

func TestMediaRejectsUnsafeReferencesAndFiles(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	src := sourceJPEG(t)
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"../media/" + meta.Ref, "secret-fixture.png", "/data/media/" + meta.Ref} {
		if data, err := s.ReadMedia(ref); err == nil || errors.Is(err, ErrPersistence) || data != nil || strings.Contains(err.Error(), ref) {
			t.Fatalf("expected sanitized reference error, got %v", err)
		}
	}
	path := filepath.Join(dir, "media", meta.Ref)
	target := filepath.Join(dir, "original")
	if err := os.Rename(path, target); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadMedia(meta.Ref); !errors.Is(err, os.ErrNotExist) || !errors.Is(err, ErrPersistence) {
		t.Fatalf("missing snapshot: %v", err)
	}
	for name, create := range map[string]func() error{
		"symlink":   func() error { return os.Symlink(target, path) },
		"hard link": func() error { return os.Link(target, path) },
		"public": func() error {
			if err := os.WriteFile(path, src, 0o600); err != nil {
				return err
			}
			return os.Chmod(path, 0o644)
		},
		"corrupt": func() error { return os.WriteFile(path, append(src, 'x'), 0o600) },
	} {
		t.Run(name, func(t *testing.T) {
			if err := create(); err != nil {
				t.Fatal(err)
			}
			if data, err := s.ReadMedia(meta.Ref); !errors.Is(err, ErrPersistence) || data != nil {
				t.Fatalf("lost unsafe snapshot error: %v", err)
			}
			if _, err := s.FreezeImage(t.Context(), src); !errors.Is(err, ErrPersistence) {
				t.Fatalf("lost unsafe snapshot publication error: %v", err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOpenRejectsUnsafeMediaDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "media")
	if err := os.Symlink(t.TempDir(), path); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(dir); err == nil {
		s.Close()
		t.Fatal("followed a media directory symlink")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(dir); err == nil {
		s.Close()
		t.Fatal("accepted a non-private media directory")
	}
}
