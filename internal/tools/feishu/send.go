//go:build linux

package feishu

import (
	"context"
	"encoding/json/v2"
	"errors"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// SendMessage makes one Markdown send attempt. Nothing is retried or saved,
// including when an error leaves remote delivery uncertain.
func (c *Client) SendMessage(ctx context.Context, chatID, text string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := protocol.ValidateChatID(chatID); err != nil {
		return err
	}
	token, err := c.accessToken(ctx)
	if err != nil {
		return err
	}
	card, err := json.Marshal(map[string]any{
		"schema": "2.0",
		"body": map[string]any{
			"elements": []map[string]string{{"tag": "markdown", "content": text}},
		},
	})
	if err != nil {
		return errors.New("feishu: cannot encode card")
	}
	resp, err := c.sdk.Im.Message.Create(ctx,
		larkim.NewCreateMessageReqBuilder().ReceiveIdType("chat_id").
			Body(larkim.NewCreateMessageReqBodyBuilder().
				ReceiveId(chatID).MsgType("interactive").Content(string(card)).Build()).Build(),
		token)
	if err != nil {
		return sdkError(ctx, err)
	}
	if !resp.Success() {
		return &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code}
	}
	if resp.Data == nil || resp.Data.MessageId == nil || *resp.Data.MessageId == "" {
		return errors.New("feishu: invalid send response")
	}
	return nil
}
