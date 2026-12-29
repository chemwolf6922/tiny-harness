//go:build linux

package feishu

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"syscall"
	"unicode"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

// Upload is sandboxclient.Client.Upload. It owns src and closes it even on error.
type Upload func(ctx context.Context, chatID, path string, src io.ReadCloser) (*protocol.FileUploadResponse, error)

func inboxPath(messageID string, index int, file attachment, mediaType string) (string, error) {
	// Keep the full ID and post position so retries use the same path and
	// different attachments cannot overwrite each other. IDs contain no dots.
	prefix := fmt.Sprintf("%s.%d_", messageID, index+1)
	name := path.Base(strings.ReplaceAll(file.name, `\`, "/"))
	name = strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, name))
	if name == "" || name == "." || name == ".." || name == "/" {
		ext := map[string]string{
			"image/jpeg": ".jpg", "image/png": ".png", "image/gif": ".gif", "image/webp": ".webp",
			"video/mp4": ".mp4", "application/ogg": ".ogg", "audio/mpeg": ".mp3",
		}
		name = file.kind + cmp.Or(ext[mediaType], ".bin")
	}
	// Linux limits the entire filename component in bytes, not characters.
	available := syscall.NAME_MAX - len(prefix)
	if available <= 0 {
		return "", errors.New("feishu: message ID too long for inbox filename")
	}
	if len(name) > available {
		ext := path.Ext(name)
		if len(ext) >= available {
			ext = ""
		}
		name = strings.ToValidUTF8(name[:available-len(ext)], "") + ext
	}
	return "inbox/" + prefix + name, nil
}

func (r *Receiver) save(ctx context.Context, msg store.Intake, index int, file attachment, data []byte) (string, error) {
	mediaType, _, _ := strings.Cut(http.DetectContentType(data), ";")
	dest, err := inboxPath(msg.MessageID, index, file, mediaType)
	if err != nil {
		return "", err
	}
	saved, err := r.upload(ctx, msg.ThreadRootID, dest, io.NopCloser(bytes.NewReader(data)))
	if err != nil || saved.Path != "chats/"+msg.ThreadRootID+"/"+dest {
		return "", cmp.Or(ctx.Err(), errors.New("feishu: cannot save attachment"))
	}
	return fmt.Sprintf("[File attached by user: saved at %s (%d bytes, detected: %s)]", dest, saved.Bytes, mediaType), nil
}
