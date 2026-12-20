//go:build linux

package llm

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strconv"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/responses"
)

func validUsage(u responses.ResponseUsage) bool {
	in, out := u.InputTokensDetails, u.OutputTokensDetails
	// The SDK also accepts booleans and numeric strings for integer fields.
	// Only exact token counts can anchor the next request's budget.
	for _, raw := range []string{u.JSON.InputTokens.Raw(), u.JSON.OutputTokens.Raw(),
		in.JSON.CachedTokens.Raw(), in.JSON.CacheWriteTokens.Raw(), out.JSON.ReasoningTokens.Raw()} {
		if raw == "" || raw == "null" {
			continue
		}
		if _, err := strconv.ParseInt(raw, 10, 64); err != nil {
			return false
		}
	}
	return u.JSON.InputTokens.Valid() && u.JSON.OutputTokens.Valid() &&
		in.CachedTokens >= 0 && in.CachedTokens <= u.InputTokens && in.CacheWriteTokens >= 0 &&
		out.ReasoningTokens >= 0 && out.ReasoningTokens <= u.OutputTokens
}

func savedUsage(raw jsontext.Value) (responses.ResponseUsage, error) {
	var usage responses.ResponseUsage
	if json.Unmarshal(raw, &usage) != nil || !validUsage(usage) {
		return usage, ErrInvalidRequest
	}
	return usage, nil
}

func (c *OpenAI) logUsage(ctx context.Context, u responses.ResponseUsage) {
	in := u.InputTokensDetails
	var hitRate float64
	if u.InputTokens != 0 {
		hitRate = 100 * float64(in.CachedTokens) / float64(u.InputTokens)
	}
	attrs := []slog.Attr{
		slog.Int64("input_tokens", u.InputTokens), slog.Int64("cached_tokens", in.CachedTokens),
		slog.Float64("cache_hit_percent", hitRate), slog.Int64("output_tokens", u.OutputTokens),
		slog.Int64("reasoning_tokens", u.OutputTokensDetails.ReasoningTokens),
	}
	if in.JSON.CacheWriteTokens.Valid() {
		attrs = append(attrs, slog.Int64("cache_write_tokens", in.CacheWriteTokens))
	}
	c.logger.LogAttrs(ctx, slog.LevelInfo, "llm usage", attrs...)
}

func (c *OpenAI) decode(ctx context.Context, body *responses.Response, req *Request) (*store.Message, error) {
	msg := &store.Message{TurnID: req.turnID, Role: "assistant", Model: c.cfg.Model}
	if body.JSON.Usage.Valid() {
		if !validUsage(body.Usage) {
			return nil, ErrInvalidResponse
		}
		c.logUsage(ctx, body.Usage)
		msg.Usage = jsontext.Value(body.Usage.RawJSON())
	}
	if body.JSON.Error.Valid() {
		if body.Error.Code == "context_length_exceeded" {
			return nil, ErrContextLength
		}
		return nil, errors.New("llm: provider failed")
	}
	switch body.Status {
	case "completed":
		if len(body.Output) == 0 || msg.Usage == nil {
			return nil, ErrInvalidResponse
		}
	case "incomplete":
		if body.IncompleteDetails.Reason != "max_output_tokens" {
			return nil, errors.New("llm: incomplete response")
		}
	case "failed", "cancelled":
		return nil, errors.New("llm: provider did not complete the response")
	default:
		return nil, ErrInvalidResponse
	}

	partial := body.Status == responses.ResponseStatusIncomplete
	summary := req.params.ToolChoice.OfToolChoiceMode.Value == responses.ToolChoiceOptionsNone
	var text strings.Builder
	for _, item := range body.Output {
		if !partial && item.Status != "" && item.Status != "completed" {
			return nil, ErrInvalidResponse
		}
		if !partial && !summary {
			msg.OpaqueItems = append(msg.OpaqueItems, jsontext.Value(item.RawJSON()))
		}
		switch item.Type {
		case "reasoning":
			// Only the opaque item is replayed. Never expose a reasoning summary as text.
		case "message":
			if item.Role != "assistant" || (!partial && len(item.Content) == 0) {
				return nil, ErrInvalidResponse
			}
			for _, part := range item.Content {
				switch {
				case part.Type == "output_text" && part.JSON.Text.Valid():
					text.WriteString(part.Text)
				case !summary && part.Type == "refusal" && part.JSON.Refusal.Valid():
					text.WriteString(part.Refusal)
				default:
					return nil, ErrInvalidResponse
				}
			}
		case "function_call":
			if partial {
				continue
			}
			if summary {
				return nil, ErrInvalidResponse
			}
			// Do not let SDK string coercion change the ID or arguments of an
			// executable call relative to the opaque item replayed to the model.
			var call store.ToolCall
			if json.Unmarshal([]byte(item.RawJSON()), &call) != nil || call.CallID == "" || call.Name == "" || call.Arguments == "" {
				return nil, ErrInvalidResponse
			}
			msg.ToolCalls = append(msg.ToolCalls, call)
		default:
			return nil, ErrInvalidResponse
		}
	}
	msg.Text = text.String()
	if partial {
		return msg, ErrOutputLimit
	}
	if summary && strings.TrimSpace(msg.Text) == "" {
		return nil, ErrInvalidResponse
	}
	var round store.ToolRound
	if err := round.Add(*msg); err != nil {
		return nil, ErrInvalidResponse
	}
	return msg, nil
}
