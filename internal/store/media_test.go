//go:build linux

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func pngBytes(t *testing.T, img image.Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFrozenImageReplayAfterRestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	src := append(pngBytes(t, image.NewGray(image.Rect(0, 0, 7, 5))), "secret-trailer"...)
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	clear(src)
	want, err := s.ReadMedia(meta.Ref)
	if err != nil || bytes.Contains(want, []byte("secret-trailer")) {
		t.Fatalf("expected a re-encoded private copy: %v", err)
	}
	if meta.Ref != fmt.Sprintf("%x.png", sha256.Sum256(want)) || meta.Bytes != len(want) || meta.Width != 7 || meta.Height != 5 {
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
	if _, err := s.ReadMedia(meta.Ref); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after close: %v", err)
	}
	if _, err := s.FreezeImage(t.Context(), want); !errors.Is(err, os.ErrClosed) {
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
	err = s.Replay("oc_one", "model", func(rec Record) error {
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

func TestFreezeImageDimensions(t *testing.T) {
	s := openStore(t, t.TempDir())
	wide := image.NewGray(image.Rect(0, 0, 3136, 2))
	wide.Pix[0], wide.Pix[wide.Stride] = 255, 255
	var tall bytes.Buffer
	if err := jpeg.Encode(&tall, image.NewGray(image.Rect(0, 0, 8, 4096)), nil); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		src    []byte
		format string
		want   image.Point
	}{
		{pngBytes(t, wide), "png", image.Pt(1568, 1)},
		{tall.Bytes(), "jpeg", image.Pt(3, 1568)},
		{pngBytes(t, image.NewGray(image.Rect(0, 0, 1, 4096))), "png", image.Pt(1, 1568)},
	} {
		meta, err := s.FreezeImage(t.Context(), test.src)
		if err != nil {
			t.Fatal(err)
		}
		data, err := s.ReadMedia(meta.Ref)
		if err != nil {
			t.Fatal(err)
		}
		img, format, err := image.Decode(bytes.NewReader(data))
		if err != nil || format != test.format || img.Bounds().Size() != test.want || image.Pt(meta.Width, meta.Height) != test.want {
			t.Fatalf("expected %s %v, got %+v: %v", test.format, test.want, meta, err)
		}
		if test.want.X == 1568 {
			if r, _, _, _ := img.At(0, 0).RGBA(); r < 32000 || r > 33000 {
				t.Fatal("downsampling lost the thin white line")
			}
		}
	}
}

func TestFreezeJPEGOrientation(t *testing.T) {
	s := openStore(t, t.TempDir())
	src := image.NewGray(image.Rect(0, 0, 32, 16))
	for y := range 8 {
		for x := range 16 {
			src.Pix[y*src.Stride+x] = 255
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, src, nil); err != nil {
		t.Fatal(err)
	}
	// Insert a single orientation tag in an EXIF APP1 segment after SOI.
	withEXIF := func(order binary.ByteOrder, orientation uint16, offset uint32) []byte {
		app := make([]byte, 36)
		copy(app, "\xff\xe1\x00\x22Exif\x00\x00II")
		header := app[10:]
		if order == binary.BigEndian {
			copy(header, "MM")
		}
		order.PutUint16(header[2:], 42)
		order.PutUint32(header[4:], offset)
		order.PutUint16(header[8:], 1)
		order.PutUint16(header[10:], 0x0112)
		order.PutUint16(header[12:], 3)
		order.PutUint32(header[14:], 1)
		order.PutUint16(header[18:], orientation)
		return bytes.Join([][]byte{buf.Bytes()[:2], app, buf.Bytes()[2:]}, nil)
	}
	for _, test := range []struct {
		tag            uint16
		width, height  int
		whiteX, whiteY int
	}{
		{1, 32, 16, 0, 0}, {2, 32, 16, 31, 0}, {3, 32, 16, 31, 15}, {4, 32, 16, 0, 15},
		{5, 16, 32, 0, 0}, {6, 16, 32, 15, 0}, {7, 16, 32, 15, 31}, {8, 16, 32, 0, 31},
	} {
		var order binary.ByteOrder = binary.LittleEndian
		if test.tag%2 == 0 {
			order = binary.BigEndian
		}
		meta, err := s.FreezeImage(t.Context(), withEXIF(order, test.tag, 8))
		if err != nil || meta.Width != test.width || meta.Height != test.height {
			t.Fatalf("orientation %d: %+v, %v", test.tag, meta, err)
		}
		data, err := s.ReadMedia(meta.Ref)
		if err != nil || bytes.Contains(data, []byte("Exif")) {
			t.Fatalf("orientation %d: expected pixels without metadata, %v", test.tag, err)
		}
		img, err := jpeg.Decode(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if r, _, _, _ := img.At(test.whiteX, test.whiteY).RGBA(); r < 60000 {
			t.Fatalf("orientation %d: white corner is in the wrong position", test.tag)
		}
	}
	if _, err := s.FreezeImage(t.Context(), withEXIF(binary.LittleEndian, 6, 0xffffffff)); err == nil {
		t.Fatal("accepted an invalid EXIF directory offset")
	}
}

func TestFreezeLargePNG(t *testing.T) {
	s := openStore(t, t.TempDir())
	img := image.NewNRGBA(image.Rect(0, 0, 800, 800))
	rand.NewChaCha8([32]byte{}).Read(img.Pix)
	clear(img.Pix[:16*img.Stride])
	src := pngBytes(t, img)
	if len(src) <= 2<<20 {
		t.Fatal("fixture must exceed the PNG limit")
	}
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	data, err := s.ReadMedia(meta.Ref)
	if err != nil || len(data) > 2<<20 || meta.Bytes != len(data) || meta.Ref != fmt.Sprintf("%x.jpeg", sha256.Sum256(data)) {
		t.Fatalf("expected bounded JPEG fallback: %+v, %v", meta, err)
	}
	got, err := jpeg.Decode(bytes.NewReader(data))
	if err != nil || got.Bounds() != img.Bounds() {
		t.Fatalf("invalid JPEG: %v", err)
	}
	if r, g, b, _ := got.At(0, 0).RGBA(); min(r, g, b) < 64000 {
		t.Fatal("transparent pixels were not flattened onto white")
	}
}

func TestFreezeRejectsBadSources(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	valid := pngBytes(t, image.NewGray(image.Rect(0, 0, 4, 4)))
	for _, src := range [][]byte{
		nil, []byte("secret-fixture"), valid[:len(valid)-8],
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

func TestMediaByteLimits(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	// A decoder can stop at the end of the image. The limits still apply to
	// every supplied byte, including padding after the final PNG chunk.
	src := make([]byte, (100<<20)+1)
	copy(src, pngBytes(t, image.NewGray(image.Rect(0, 0, 1, 1))))
	if _, err := s.FreezeImage(t.Context(), src[:100<<20]); err != nil {
		t.Fatalf("source at limit: %v", err)
	}
	if _, err := s.FreezeImage(t.Context(), src); err == nil {
		t.Fatal("accepted source one byte over limit")
	}
	for _, n := range []int{2 << 20, (2 << 20) + 1} {
		ref := fmt.Sprintf("%x.png", sha256.Sum256(src[:n]))
		if err := os.WriteFile(filepath.Join(dir, "media", ref), src[:n], 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := s.ReadMedia(ref)
		if n == 2<<20 {
			if err != nil || !bytes.Equal(got, src[:n]) {
				t.Fatalf("read at limit: %d bytes, %v", len(got), err)
			}
		} else if err == nil || got != nil {
			t.Fatal("returned snapshot one byte over limit")
		}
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

func TestImageAdmissionIsCancelable(t *testing.T) {
	s := openStore(t, t.TempDir())
	src := pngBytes(t, image.NewGray(image.Rect(0, 0, 8, 8)))
	imageSlots <- struct{}{}
	imageSlots <- struct{}{}
	defer func() { <-imageSlots; <-imageSlots }()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if meta, err := s.FreezeImage(ctx, src); !errors.Is(err, context.DeadlineExceeded) || meta.Ref != "" {
		t.Fatalf("third operation did not wait for admission: %+v, %v", meta, err)
	}
}

func TestMediaRejectsUnsafeReferencesAndFiles(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	src := pngBytes(t, image.NewGray(image.Rect(0, 0, 4, 4)))
	meta, err := s.FreezeImage(t.Context(), src)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"../media/" + meta.Ref, "secret-fixture.png", "/data/media/" + meta.Ref} {
		if data, err := s.ReadMedia(ref); err == nil || data != nil || strings.Contains(err.Error(), ref) {
			t.Fatalf("expected sanitized reference error, got %v", err)
		}
	}
	path := filepath.Join(dir, "media", meta.Ref)
	target := filepath.Join(dir, "original")
	if err := os.Rename(path, target); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadMedia(meta.Ref); !errors.Is(err, os.ErrNotExist) {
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
			if data, err := s.ReadMedia(meta.Ref); err == nil || data != nil {
				t.Fatal("returned unsafe bytes")
			}
			if _, err := s.FreezeImage(t.Context(), src); err == nil {
				t.Fatal("reused or replaced an unsafe snapshot")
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
