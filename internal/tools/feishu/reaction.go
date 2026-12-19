//go:build linux

package feishu

import (
	"context"
	"errors"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func (c *Client) addThinking(ctx context.Context, messageID string) (string, error) {
	// Match the SDK's ten-second request budget, including token and body reads.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	token, err := c.accessToken(ctx)
	if err != nil {
		return "", err
	}
	resp, err := c.sdk.Im.MessageReaction.Create(ctx,
		larkim.NewCreateMessageReactionReqBuilder().MessageId(messageID).
			Body(larkim.NewCreateMessageReactionReqBodyBuilder().
				ReactionType(larkim.NewEmojiBuilder().EmojiType("THINKING").Build()).Build()).Build(),
		token.use)
	if err != nil {
		return "", c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return "", c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	if resp.Data == nil || larkcore.StringValue(resp.Data.ReactionId) == "" {
		return "", errors.New("feishu: missing reaction ID")
	}
	return *resp.Data.ReactionId, nil
}

func (c *Client) removeThinking(ctx context.Context, messageID, reactionID string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	token, err := c.accessToken(ctx)
	if err != nil {
		return err
	}
	resp, err := c.sdk.Im.MessageReaction.Delete(ctx,
		larkim.NewDeleteMessageReactionReqBuilder().MessageId(messageID).ReactionId(reactionID).Build(),
		token.use)
	if err != nil {
		return c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	return nil
}

func (r *Receiver) thinking(ctx context.Context, msg store.Intake) func() {
	id, err := r.api.addThinking(ctx, msg.MessageID)
	if err != nil {
		r.logger.WarnContext(ctx, "feishu: cannot add activity reaction",
			"chat_id", msg.ChatID, "message_id", msg.MessageID, "error", err)
		return func() {}
	}
	return func() {
		// /stop and shutdown cancel the turn, but removal still needs one
		// bounded attempt before this worker advances or joins the listener.
		cleanup := context.WithoutCancel(ctx)
		if err := r.api.removeThinking(cleanup, msg.MessageID, id); err != nil {
			r.logger.WarnContext(cleanup, "feishu: cannot remove activity reaction",
				"chat_id", msg.ChatID, "message_id", msg.MessageID, "error", err)
		}
	}
}
