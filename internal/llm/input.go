//go:build linux

package llm

import (
	"encoding/base64"
	"errors"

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

func (c *OpenAI) input(messages []store.Message) ([]any, error) {
	var input []any
	pending := make(map[string]bool)
	var images []string
	for _, msg := range messages {
		if len(pending) != 0 && msg.Role != "tool" {
			return nil, ErrInvalidRequest
		}
		switch msg.Role {
		case "assistant":
			for _, call := range msg.ToolCalls {
				if call.CallID == "" || pending[call.CallID] {
					return nil, ErrInvalidRequest
				}
				pending[call.CallID] = true
			}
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
			if len(msg.ToolResults) == 0 || msg.Text != "" {
				return nil, ErrInvalidRequest
			}
			for _, result := range msg.ToolResults {
				if !pending[result.CallID] {
					return nil, ErrInvalidRequest
				}
				delete(pending, result.CallID)
				input = append(input, functionOutput{Type: "function_call_output", ToolResult: result})
			}
			// Never put an image between parallel function outputs.
			images = append(images, msg.MediaRefs...)
			if len(pending) != 0 || len(images) == 0 {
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
	if len(pending) != 0 {
		return nil, ErrInvalidRequest
	}
	return input, nil
}
