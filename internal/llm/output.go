//go:build linux

package llm

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type Usage struct {
	InputTokens      int
	CachedTokens     int
	CacheWriteTokens *int
	OutputTokens     int
	ReasoningTokens  int
}

// ParseUsage reads the same provider object from a live response or journal.
func ParseUsage(raw jsontext.Value) (Usage, error) {
	var u struct {
		Input        *int `json:"input_tokens"`
		Output       *int `json:"output_tokens"`
		InputDetails struct {
			Cached int  `json:"cached_tokens"`
			Write  *int `json:"cache_write_tokens"`
		} `json:"input_tokens_details"`
		OutputDetails struct {
			Reasoning int `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	}
	if json.Unmarshal(raw, &u) != nil || u.Input == nil || u.Output == nil {
		return Usage{}, ErrInvalidResponse
	}
	usage := Usage{
		InputTokens: *u.Input, CachedTokens: u.InputDetails.Cached, CacheWriteTokens: u.InputDetails.Write,
		OutputTokens: *u.Output, ReasoningTokens: u.OutputDetails.Reasoning,
	}
	if usage.CachedTokens < 0 || usage.CachedTokens > usage.InputTokens ||
		usage.ReasoningTokens < 0 || usage.ReasoningTokens > usage.OutputTokens ||
		(usage.CacheWriteTokens != nil && *usage.CacheWriteTokens < 0) {
		return Usage{}, ErrInvalidResponse
	}
	return usage, nil
}

func (u Usage) log(ctx context.Context, logger *slog.Logger) {
	var hitRate float64
	if u.InputTokens != 0 {
		hitRate = 100 * float64(u.CachedTokens) / float64(u.InputTokens)
	}
	attrs := []slog.Attr{
		slog.Int("input_tokens", u.InputTokens), slog.Int("cached_tokens", u.CachedTokens),
		slog.Float64("cache_hit_percent", hitRate), slog.Int("output_tokens", u.OutputTokens),
		slog.Int("reasoning_tokens", u.ReasoningTokens),
	}
	if u.CacheWriteTokens != nil {
		attrs = append(attrs, slog.Int("cache_write_tokens", *u.CacheWriteTokens))
	}
	logger.LogAttrs(ctx, slog.LevelInfo, "llm usage", attrs...)
}

type responseBody struct {
	Status string `json:"status"`
	Error  *struct {
		Code string `json:"code"`
	} `json:"error"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
	Output []jsontext.Value `json:"output"`
	Usage  jsontext.Value   `json:"usage"`
}

func (c *OpenAI) decode(ctx context.Context, resp *http.Response, turnID string) (*Response, error) {
	if resp.StatusCode != http.StatusOK && resp.StatusCode/100 != 4 {
		return nil, &HTTPError{StatusCode: resp.StatusCode}
	}
	// A read error can arrive with the last bytes of an otherwise valid JSON value.
	data, err := io.ReadAll(resp.Body)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, ErrTransport
	}
	var body responseBody
	err = json.Unmarshal(data, &body)
	if resp.StatusCode != http.StatusOK {
		status := &HTTPError{StatusCode: resp.StatusCode}
		if err == nil && body.Error != nil && body.Error.Code == "context_length_exceeded" {
			return nil, fmt.Errorf("%w: %w", status, ErrContextLength)
		}
		return nil, status
	}
	if err != nil {
		return nil, ErrInvalidResponse
	}
	result := &Response{Message: store.Message{TurnID: turnID, Role: "assistant", Model: c.cfg.Model}}
	if body.Usage != nil && body.Usage.Kind() != 'n' {
		usage, err := ParseUsage(body.Usage)
		if err != nil {
			return nil, err
		}
		usage.log(ctx, c.logger)
		result.Usage = usage
		result.Message.Usage = body.Usage
	}
	if body.Error != nil {
		if body.Error.Code == "context_length_exceeded" {
			return nil, ErrContextLength
		}
		return nil, errors.New("llm: provider failed")
	}
	partial := false
	switch body.Status {
	case "completed":
		if len(body.Output) == 0 || result.Message.Usage == nil {
			return nil, ErrInvalidResponse
		}
	case "incomplete":
		if body.IncompleteDetails.Reason != "max_output_tokens" {
			return nil, errors.New("llm: incomplete response")
		}
		partial = true
	case "failed", "cancelled":
		return nil, errors.New("llm: provider did not complete the response")
	default:
		return nil, ErrInvalidResponse
	}

	if err := decodeOutput(&result.Message, body.Output, partial); err != nil {
		return nil, err
	}
	if partial {
		return result, ErrOutputLimit
	}
	result.Message.OpaqueItems = body.Output
	return result, nil
}

func decodeOutput(msg *store.Message, items []jsontext.Value, partial bool) error {
	var text strings.Builder
	seen := make(map[string]bool)
	for _, raw := range items {
		var item struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Role    string `json:"role"`
			Content []struct {
				Type    string  `json:"type"`
				Text    *string `json:"text"`
				Refusal *string `json:"refusal"`
			} `json:"content"`
			store.ToolCall
		}
		if json.Unmarshal(raw, &item) != nil || (!partial && item.Status != "" && item.Status != "completed") {
			return ErrInvalidResponse
		}
		switch item.Type {
		case "reasoning":
			// Only the opaque item is replayed. Never expose a reasoning summary as text.
		case "message":
			if item.Role != "assistant" || (!partial && len(item.Content) == 0) {
				return ErrInvalidResponse
			}
			for _, part := range item.Content {
				switch {
				case part.Type == "output_text" && part.Text != nil:
					text.WriteString(*part.Text)
				case part.Type == "refusal" && part.Refusal != nil:
					text.WriteString(*part.Refusal)
				default:
					return ErrInvalidResponse
				}
			}
		case "function_call":
			if partial {
				continue
			}
			if item.CallID == "" || item.Name == "" || item.Arguments == "" || seen[item.CallID] {
				return ErrInvalidResponse
			}
			seen[item.CallID] = true
			msg.ToolCalls = append(msg.ToolCalls, item.ToolCall)
		default:
			return ErrInvalidResponse
		}
	}
	msg.Text = text.String()
	return nil
}
