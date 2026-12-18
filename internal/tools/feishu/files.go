//go:build linux

package feishu

import (
	"bufio"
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

func (c *Client) save(ctx context.Context, msg store.Intake, index int, file attachment, upload Upload, snapshot io.Writer) (string, error) {
	src, err := c.resource(ctx, msg.MessageID, file)
	if err != nil {
		return "", err
	}
	// DetectContentType examines at most 512 bytes. Peek keeps them in the
	// upload and leaves any subsequent read error visible to the sandbox.
	const sniff = 512
	buf := bufio.NewReaderSize(src, sniff)
	head, err := buf.Peek(sniff)
	if err != nil && err != io.EOF {
		src.Close()
		return "", cmp.Or(ctx.Err(), errors.New("feishu: cannot read attachment"))
	}
	mediaType, _, _ := strings.Cut(http.DetectContentType(head), ";")
	dest, err := inboxPath(msg.MessageID, index, file, mediaType)
	if err != nil {
		src.Close()
		return "", err
	}
	var reader io.Reader = buf
	if snapshot != nil {
		reader = io.TeeReader(reader, snapshot)
	}
	body := struct {
		io.Reader
		io.Closer
	}{reader, src}
	saved, err := upload(ctx, msg.ChatID, dest, body)
	if err != nil || saved == nil || saved.Path != "chats/"+msg.ChatID+"/"+dest || saved.Bytes < 0 {
		return "", cmp.Or(ctx.Err(), errors.New("feishu: cannot save attachment"))
	}
	return fmt.Sprintf("[File attached by user: saved at %s (%d bytes, detected: %s)]", dest, saved.Bytes, mediaType), nil
}
