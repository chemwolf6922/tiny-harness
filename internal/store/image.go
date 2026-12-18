//go:build linux

package store

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/draw"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"

	_ "golang.org/x/image/webp"
)

// ErrInvalidImage distinguishes an unusable preview from a storage failure.
var ErrInvalidImage = errors.New("invalid image")

func snapshotJPEG(src []byte) ([]byte, image.Config, error) {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(src))
	// At 4096 x 4096 the RGBA compositing buffer alone occupies 64 MiB.
	if err != nil || min(cfg.Width, cfg.Height) < 1 || max(cfg.Width, cfg.Height) > 4096 {
		return nil, image.Config{}, fmt.Errorf("%w header or dimensions over 4096 pixels", ErrInvalidImage)
	}
	// A truncated JPEG can have a valid header. Validate it before journaling.
	img, format, err := image.Decode(bytes.NewReader(src))
	if err != nil {
		return nil, image.Config{}, fmt.Errorf("%w: cannot decode source image; use JPEG, PNG, GIF or static WebP", ErrInvalidImage)
	}
	if format == "jpeg" {
		return src, cfg, nil
	}

	// JPEG has no alpha channel. Composite transparent pixels onto white.
	opaque := image.NewRGBA(image.Rect(0, 0, cfg.Width, cfg.Height))
	draw.Draw(opaque, opaque.Bounds(), image.White, image.Point{}, draw.Src)
	draw.Draw(opaque, opaque.Bounds(), img, image.Point{}, draw.Over)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, opaque, &jpeg.Options{Quality: 95}); err != nil {
		return nil, image.Config{}, errors.New("cannot encode JPEG snapshot")
	}
	return buf.Bytes(), cfg, nil
}
