//go:build linux

package feishu

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

const attachmentsOmitted = "[Attachments omitted. Ask the user to resend them directly if needed.]"

// Prepare turns an admitted or recovered intake into input for Agent.Run.
// The chat worker calls it after acknowledgement, not on the receive path.
func (r *Receiver) Prepare(ctx context.Context, msg store.Intake, api *Client, upload Upload) (agent.Turn, error) {
	if err := ctx.Err(); err != nil {
		return agent.Turn{}, err
	}
	if api == nil || upload == nil || protocol.ValidateChatID(msg.ChatID) != nil || msg.MessageID == "" || msg.MessageType == "" {
		return agent.Turn{}, errors.New("feishu: missing client, upload or message identity")
	}
	var body content
	var err error
	if msg.MessageType == "merge_forward" {
		body.text, err = r.preview(ctx, api, msg.ChatID, msg.MessageID)
	} else {
		body, err = r.parse(msg.MessageType, msg.RawContent, msg.Mentions)
	}
	if err != nil {
		return agent.Turn{}, err
	}
	var lines []string
	if parent := cmp.Or(msg.ParentID, msg.RootID); parent != "" {
		quote, err := r.preview(ctx, api, msg.ChatID, parent)
		if err != nil {
			if ctx.Err() != nil {
				return agent.Turn{}, ctx.Err()
			}
			r.logger.WarnContext(ctx, "feishu: cannot retrieve quoted message", "error", err)
			quote = "original message unavailable"
		}
		lines = append(lines, "[Replying to: "+quote+"]")
	}
	if body.text == "" {
		if len(body.files) != 0 {
			body.text = "[User sent a file with no accompanying text]"
		} else {
			body.text = "[User sent a message with no text]"
		}
	}
	lines = append(lines, body.text)
	if body.omitted {
		lines = append(lines, attachmentsOmitted)
	}
	turn := agent.Turn{ChatID: msg.ChatID, ID: msg.MessageID}
	for i, file := range body.files {
		var line string
		if file.kind == "image" {
			image, err := r.sessions.FreezeImageFrom(ctx, func() ([]byte, error) {
				var original bytes.Buffer
				var err error
				line, err = api.save(ctx, msg, i, file, upload, &original)
				if err != nil {
					return nil, err
				}
				return original.Bytes(), nil
			})
			switch {
			case errors.Is(err, store.ErrInvalidImage):
				r.logger.WarnContext(ctx, "feishu: image saved without a preview", "error", err)
				line += "\n[Image preview unavailable; use the saved original.]"
			case err != nil:
				return agent.Turn{}, err
			default:
				turn.MediaRefs = append(turn.MediaRefs, image.Ref)
			}
		} else {
			line, err = api.save(ctx, msg, i, file, upload, nil)
			if err != nil {
				return agent.Turn{}, err
			}
		}
		lines = append(lines, line)
	}
	if err := ctx.Err(); err != nil {
		return agent.Turn{}, err
	}
	turn.Text = strings.Join(lines, "\n")
	return turn, nil
}

// Get Message returns the requested message and, for a merge-forward, its
// children. Never retrieve resources from quoted or forwarded messages.
func (r *Receiver) preview(ctx context.Context, api *Client, chatID, id string) (string, error) {
	items, err := api.messages(ctx, id)
	if err != nil {
		return "", err
	}
	root := slices.IndexFunc(items, func(item messageItem) bool { return item.ID == id })
	if root < 0 || items[root].ChatID != chatID {
		return "", errors.New("feishu: unexpected message in response")
	}
	if items[root].Deleted {
		return "[Message deleted]", nil
	}
	var lines []string
	if items[root].Type == "merge_forward" {
		lines = append(lines, "[Forwarded messages]")
	} else {
		items = items[root : root+1]
	}
	omitted := false
	for _, item := range items {
		if item.Deleted || item.Type == "merge_forward" {
			continue
		}
		switch item.Type {
		case "image", "file", "media", "audio":
			omitted = true
			continue
		}
		var mentions []store.Mention
		for _, m := range item.Mentions {
			mentions = append(mentions, store.Mention{Key: m.Key, OpenID: m.ID, Name: m.Name})
		}
		body, err := r.parse(item.Type, item.Body.Content, mentions)
		if errors.Is(err, errContent) && len(items) > 1 {
			r.logger.WarnContext(ctx, "feishu: unreadable forwarded message")
			lines = append(lines, "[Forwarded message content unavailable]")
			continue
		}
		if err != nil {
			return "", err
		}
		if body.text != "" {
			lines = append(lines, body.text)
		}
		omitted = omitted || body.omitted || len(body.files) != 0
	}
	if omitted {
		lines = append(lines, attachmentsOmitted)
	}
	if len(lines) == 0 {
		return "[Message has no text]", nil
	}
	return strings.Join(lines, "\n"), nil
}
