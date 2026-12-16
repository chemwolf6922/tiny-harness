//go:build linux

package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	maxSourceEdge = 4096
	maxMediaEdge  = 1568
	maxMediaBytes = 2 << 20
)

func decodeImage(src []byte) (image.Image, string, error) {
	if int64(len(src)) > protocol.MaxFileUploadBytes {
		return nil, "", errors.New("source image exceeds 100 MiB")
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(src))
	if err != nil || (format != "png" && format != "jpeg") {
		return nil, "", errors.New("expected a PNG or JPEG image")
	}
	if min(cfg.Width, cfg.Height) < 1 || max(cfg.Width, cfg.Height) > maxSourceEdge {
		return nil, "", errors.New("image dimensions must be between 1 and 4096 pixels")
	}
	img, decodedFormat, err := image.Decode(bytes.NewReader(src))
	pixels, ok := img.(image.RGBA64Image)
	if err != nil || !ok || decodedFormat != format || img.Bounds().Size() != image.Pt(cfg.Width, cfg.Height) {
		return nil, "", errors.New("cannot decode source image")
	}
	orientation := 1
	if format == "jpeg" {
		orientation, err = jpegOrientation(src)
		if err != nil {
			return nil, "", err
		}
	}
	return resizeImage(pixels, orientation), format, nil
}

// Go's JPEG decoder ignores EXIF. Read only APP1 before the first scan;
// never search the compressed pixels or retain the original metadata.
func jpegOrientation(src []byte) (int, error) {
	for len(src) >= 2 {
		if src[0] != 0xff || src[1] == 0xff {
			src = src[1:]
			continue
		}
		marker := src[1]
		src = src[2:]
		if marker == 0xda || marker == 0xd9 {
			break
		}
		if marker == 0 || (marker >= 0xd0 && marker <= 0xd8) {
			continue
		}
		if len(src) < 2 {
			return 0, errors.New("truncated JPEG segment")
		}
		n := int(binary.BigEndian.Uint16(src))
		if n < 2 || n > len(src) {
			return 0, errors.New("invalid JPEG segment length")
		}
		if marker == 0xe1 {
			if tiff, ok := bytes.CutPrefix(src[2:n], []byte("Exif\x00\x00")); ok {
				return exifOrientation(tiff)
			}
		}
		src = src[n:]
	}
	return 1, nil
}

func exifOrientation(tiff []byte) (int, error) {
	invalid := errors.New("invalid JPEG EXIF metadata")
	if len(tiff) < 8 {
		return 0, invalid
	}
	var order binary.ByteOrder
	switch string(tiff[:4]) {
	case "II*\x00":
		order = binary.LittleEndian
	case "MM\x00*":
		order = binary.BigEndian
	default:
		return 0, invalid
	}
	offset := order.Uint32(tiff[4:])
	if offset < 8 || offset > uint32(len(tiff)-2) {
		return 0, invalid
	}
	count := int(order.Uint16(tiff[offset:]))
	entries := tiff[offset+2:]
	if count > len(entries)/12 {
		return 0, invalid
	}
	for i := range count {
		tag := entries[12*i:]
		if order.Uint16(tag) != 0x0112 {
			continue
		}
		// Orientation is one inline SHORT in the primary image directory.
		value := int(order.Uint16(tag[8:]))
		if order.Uint16(tag[2:]) != 3 || order.Uint32(tag[4:]) != 1 || value < 1 || value > 8 {
			return 0, invalid
		}
		return value, nil
	}
	return 1, nil
}

func resizeImage(src image.RGBA64Image, orientation int) image.Image {
	b := src.Bounds()
	edge := max(b.Dx(), b.Dy())
	if edge <= maxMediaEdge && orientation == 1 {
		return src
	}
	edge = max(edge, maxMediaEdge)
	scale := func(n int) int { return max(1, (n*maxMediaEdge+edge/2)/edge) }
	w, h := scale(b.Dx()), scale(b.Dy())
	size := image.Pt(w, h)
	if orientation >= 5 {
		size = image.Pt(h, w)
	}
	dst := image.NewRGBA(image.Rectangle{Max: size})
	// Average premultiplied pixels in each source box so thin lines in
	// screenshots survive downsampling without an external resizer.
	for y := range h {
		y0, y1 := b.Min.Y+y*b.Dy()/h, b.Min.Y+(y+1)*b.Dy()/h
		for x := range w {
			x0, x1 := b.Min.X+x*b.Dx()/w, b.Min.X+(x+1)*b.Dx()/w
			var r, g, blue, a uint32
			for sy := y0; sy < y1; sy++ {
				for sx := x0; sx < x1; sx++ {
					c := src.RGBA64At(sx, sy)
					r += uint32(c.R)
					g += uint32(c.G)
					blue += uint32(c.B)
					a += uint32(c.A)
				}
			}
			n := uint32((x1 - x0) * (y1 - y0))
			dx, dy := x, y
			switch orientation {
			case 2:
				dx = w - 1 - x
			case 3:
				dx, dy = w-1-x, h-1-y
			case 4:
				dy = h - 1 - y
			case 5:
				dx, dy = y, x
			case 6:
				dx, dy = h-1-y, x
			case 7:
				dx, dy = h-1-y, w-1-x
			case 8:
				dx, dy = y, w-1-x
			}
			dst.SetRGBA64(dx, dy, color.RGBA64{R: uint16(r / n), G: uint16(g / n), B: uint16(blue / n), A: uint16(a / n)})
		}
	}
	return dst
}

func encodeImage(img image.Image, format string) ([]byte, string, error) {
	var buf bytes.Buffer
	if format == "png" {
		if err := png.Encode(&buf, img); err != nil {
			return nil, "", errors.New("cannot encode PNG snapshot")
		}
		if buf.Len() <= maxMediaBytes {
			return buf.Bytes(), "png", nil
		}
		// Flatten transparency onto white before falling back to JPEG.
		opaque := image.NewRGBA(img.Bounds())
		draw.Draw(opaque, opaque.Bounds(), image.White, image.Point{}, draw.Src)
		draw.Draw(opaque, opaque.Bounds(), img, img.Bounds().Min, draw.Over)
		img = opaque
	}
	for _, quality := range []int{90, 75, 60} {
		buf.Reset()
		if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: quality}); err != nil {
			return nil, "", errors.New("cannot encode JPEG snapshot")
		}
		if buf.Len() <= maxMediaBytes {
			return buf.Bytes(), "jpeg", nil
		}
	}
	return nil, "", errors.New("cannot fit frozen image within 2 MiB")
}
