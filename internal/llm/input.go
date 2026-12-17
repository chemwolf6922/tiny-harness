//go:build linux

package llm

import (
	"encoding/base64"
	"errors"
	"math"
	"slices"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type inputMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type inputPart struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	ImageURL string `json:"image_url,omitempty"`
	Detail   string `json:"detail,omitempty"`
}

type functionCall struct {
	Type string `json:"type"`
	store.ToolCall
}

type functionOutput struct {
	Type string `json:"type"`
	store.ToolResult
}

// Prepare budgets the next request before the caller commits a new user
// message. Images cost vision tokens, not the length of their base64 encoding.
func (c *OpenAI) Prepare(chatID string, messages []store.Message) (Request, error) {
	textBytes := uint64(len(c.instructions)) + uint64(len(c.tools))
	var prefix uint64
	tail := messages
	for i, msg := range slices.Backward(messages) {
		if msg.Role != "assistant" || msg.Model != c.cfg.Model || msg.Usage == nil {
			continue
		}
		usage, err := ParseUsage(msg.Usage)
		if err != nil {
			return Request{}, ErrInvalidRequest
		}
		// The last input count includes the static prompt and tools. Only
		// complete responses replay the full output, including reasoning.
		prefix = uint64(usage.InputTokens)
		textBytes = 0
		tail = messages[i:]
		if len(msg.OpaqueItems) != 0 {
			prefix += uint64(usage.OutputTokens)
			tail = tail[1:]
		}
		break
	}
	var images uint64
	for _, msg := range tail {
		textBytes += uint64(len(msg.Text))
		images += uint64(len(msg.MediaRefs))
		for _, call := range msg.ToolCalls {
			textBytes += uint64(len(call.Name) + len(call.CallID) + len(call.Arguments))
		}
		for _, result := range msg.ToolResults {
			textBytes += uint64(len(result.CallID) + len(result.Output))
		}
	}
	// Estimate mixed English/CJK at 3.5 bytes per token and each new image
	// at the OpenAI 1,536-patch vision budget until exact usage arrives.
	extra := uint64(math.Ceil(float64(textBytes)/3.5)) + images*1536
	if prefix > math.MaxInt || extra > math.MaxInt-prefix {
		return Request{}, ErrInvalidRequest
	}
	req := Request{ChatID: chatID, Messages: messages, EstimatedInputTokens: int(prefix + extra)}
	if _, err := c.outputBudget(req); err != nil {
		return Request{}, err
	}
	return req, nil
}

func (c *OpenAI) input(messages []store.Message) ([]any, error) {
	var input []any
	var round store.ToolRound
	var images []string
	for _, msg := range messages {
		if err := round.Add(msg); err != nil {
			return nil, ErrInvalidRequest
		}
		switch msg.Role {
		case "assistant":
			if msg.Model == c.cfg.Model && len(msg.OpaqueItems) != 0 {
				for _, item := range msg.OpaqueItems {
					input = append(input, item)
				}
			} else {
				// Model changes discard opaque items, not the conversation.
				if msg.Text != "" || len(msg.ToolCalls) == 0 {
					input = append(input, inputMessage{Role: "assistant", Content: msg.Text})
				}
				for _, call := range msg.ToolCalls {
					input = append(input, functionCall{Type: "function_call", ToolCall: call})
				}
			}
			continue
		case "tool":
			for _, result := range msg.ToolResults {
				input = append(input, functionOutput{Type: "function_call_output", ToolResult: result})
			}
			// Never put an image between parallel function outputs.
			images = append(images, msg.MediaRefs...)
			if round.Pending() || len(images) == 0 {
				continue
			}
		case "user":
			images = msg.MediaRefs
		default:
			return nil, ErrInvalidRequest
		}
		var content []inputPart
		if msg.Text != "" {
			content = append(content, inputPart{Type: "input_text", Text: msg.Text})
		}
		for _, ref := range images {
			if c.readMedia == nil {
				return nil, errors.New("llm: missing media store")
			}
			data, err := c.readMedia(ref)
			if err != nil || len(data) == 0 {
				return nil, errors.New("llm: cannot read frozen image")
			}
			content = append(content, inputPart{
				Type: "input_image", Detail: "auto",
				ImageURL: "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(data),
			})
		}
		if len(content) == 0 {
			return nil, ErrInvalidRequest
		}
		input = append(input, inputMessage{Role: "user", Content: content})
		images = nil
	}
	if round.Pending() {
		return nil, ErrInvalidRequest
	}
	return input, nil
}
