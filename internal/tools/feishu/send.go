//go:build linux

package feishu

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type recipientKey struct{}

func (c *Client) replyToken(ctx context.Context) (*tenantToken, error) {
	recipient, _ := ctx.Value(recipientKey{}).(string)
	// Feishu's reply API allows five sends per second to one user across all threads.
	value, _ := c.replySlots.LoadOrStore(recipient, make(chan struct{}, 5))
	slots := value.(chan struct{})
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	token, err := c.accessToken(ctx)
	if err != nil {
		<-slots
		return nil, err
	}
	time.AfterFunc(time.Second, func() { <-slots })
	return token, nil
}

// SendMessage replies in the thread rooted at the opening user message.
func (c *Client) SendMessage(ctx context.Context, rootID, text string) error {
	return c.replyText(ctx, rootID, text, messageRequestTimeout)
}

func (c *Client) replyText(ctx context.Context, rootID, text string, timeout time.Duration) error {
	if err := protocol.ValidateChatID(rootID); err != nil {
		return err
	}
	return c.reply(ctx, rootID, larkim.MsgTypeInteractive, map[string]any{
		"schema": "2.0",
		"body": map[string]any{
			"elements": []map[string]string{{"tag": "markdown", "content": text}},
		},
	}, timeout)
}

// SendFile uploads the completed sandbox download, then replies with its Lark key.
func (c *Client) SendFile(ctx context.Context, rootID, filename string, data []byte) error {
	if err := protocol.ValidateChatID(rootID); err != nil {
		return err
	}
	src := bytes.NewReader(data)
	mediaType := http.DetectContentType(data)
	switch mediaType {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
		key, err := c.uploadImage(ctx, src)
		if err != nil {
			return fmt.Errorf("image upload failed: %w", err)
		}
		return c.reply(ctx, rootID, larkim.MsgTypeImage, larkim.MessageImage{ImageKey: key}, messageRequestTimeout)
	}

	name := path.Base(path.Clean(filename))
	key, err := c.uploadFile(ctx, name, fileType(name, mediaType, data), src)
	if err != nil {
		return fmt.Errorf("file upload failed: %w", err)
	}
	return c.reply(ctx, rootID, larkim.MsgTypeFile, larkim.MessageFile{FileKey: key}, messageRequestTimeout)
}

func (c *Client) uploadImage(ctx context.Context, src io.Reader) (string, error) {
	token, err := c.transferToken(ctx)
	if err != nil {
		return "", err
	}
	resp, err := c.sdk.Im.Image.Create(ctx, larkim.NewCreateImageReqBuilder().
		Body(larkim.NewCreateImageReqBodyBuilder().
			ImageType(larkim.CreateImageImageTypeMessage).Image(src).Build()).Build(), token.use)
	if err != nil {
		return "", c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return "", c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	if resp.Data == nil || larkcore.StringValue(resp.Data.ImageKey) == "" {
		return "", errors.New("feishu: missing image key")
	}
	return *resp.Data.ImageKey, nil
}

func (c *Client) uploadFile(ctx context.Context, name, kind string, src io.Reader) (string, error) {
	token, err := c.transferToken(ctx)
	if err != nil {
		return "", err
	}
	resp, err := c.sdk.Im.File.Create(ctx, larkim.NewCreateFileReqBuilder().
		Body(larkim.NewCreateFileReqBodyBuilder().
			FileType(kind).FileName(name).File(src).Build()).Build(), token.use)
	if err != nil {
		return "", c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return "", c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	if resp.Data == nil || larkcore.StringValue(resp.Data.FileKey) == "" {
		return "", errors.New("feishu: missing file key")
	}
	return *resp.Data.FileKey, nil
}

func fileType(name, mediaType string, data []byte) string {
	if mediaType == "application/pdf" {
		return larkim.CreateFileFileTypePdf
	}
	// Only use a legacy Office extension for the shared MS-CFB container.
	if bytes.HasPrefix(data, []byte("\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")) {
		switch ext := strings.ToLower(path.Ext(name)); ext {
		case ".doc", ".xls", ".ppt":
			return ext[1:]
		}
	}
	return larkim.CreateFileFileTypeStream
}

// Do not retry or save a send, even when delivery is uncertain.
func (c *Client) reply(ctx context.Context, rootID, kind string, content any, timeout time.Duration) error {
	body, err := json.Marshal(content)
	if err != nil {
		return errors.New("feishu: cannot encode message")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	token, err := c.replyToken(ctx)
	if err != nil {
		return fmt.Errorf("cannot send message: %w", err)
	}
	resp, err := c.sdk.Im.Message.Reply(ctx,
		larkim.NewReplyMessageReqBuilder().MessageId(rootID).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				ReplyInThread(true).MsgType(kind).Content(string(body)).Build()).Build(), token.use)
	if err != nil {
		err = c.rejected(token, sdkError(ctx, err))
		if status, ok := errors.AsType[*HTTPError](err); ok && status.StatusCode/100 == 4 {
			return fmt.Errorf("message rejected: %w", err)
		}
		return fmt.Errorf("message delivery unconfirmed: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("message rejected: %w", c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code}))
	}
	if resp.Data == nil || larkcore.StringValue(resp.Data.MessageId) == "" {
		return errors.New("feishu: message delivery unconfirmed: invalid send response")
	}
	return nil
}
