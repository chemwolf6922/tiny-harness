//go:build linux

package store

import (
	"bytes"
	"errors"
	"image"
	"image/draw"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"

	_ "golang.org/x/image/webp"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func snapshotJPEG(src []byte) ([]byte, image.Config, error) {
	if int64(len(src)) > protocol.MaxFileUploadBytes {
		return nil, image.Config{}, errors.New("source image exceeds 100 MiB")
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(src))
	if err != nil || min(cfg.Width, cfg.Height) < 1 || max(cfg.Width, cfg.Height) > 4096 {
		return nil, image.Config{}, errors.New("invalid image header or dimensions over 4096 pixels")
	}
	// A truncated JPEG can have a valid header. Validate it before journaling.
	img, format, err := image.Decode(bytes.NewReader(src))
	if err != nil {
		return nil, image.Config{}, errors.New("cannot decode source image; use JPEG, PNG, GIF or static WebP")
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
