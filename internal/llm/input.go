//go:build linux

package llm

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/packages/param"
	"github.com/openai/openai-go/v4/responses"
)

func (c *OpenAI) estimate(messages []store.Message) (int, error) {
	textBytes := c.staticBytes
	var prefix uint64
	tail := messages
	for i, msg := range slices.Backward(messages) {
		if msg.Role != "assistant" || msg.Model != c.cfg.Model || msg.Usage == nil || msg.Unanchored {
			continue
		}
		var usage responses.ResponseUsage
		if json.Unmarshal(msg.Usage, &usage) != nil || !validUsage(usage) {
			return 0, ErrInvalidRequest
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
		if msg.Unanchored && msg.Role == "assistant" && msg.Model == c.cfg.Model &&
			msg.Usage != nil && len(msg.OpaqueItems) != 0 {
			var usage responses.ResponseUsage
			if json.Unmarshal(msg.Usage, &usage) != nil || !validUsage(usage) {
				return 0, ErrInvalidRequest
			}
			if prefix > math.MaxInt || uint64(usage.OutputTokens) > math.MaxInt-prefix {
				return 0, ErrInvalidRequest
			}
			prefix += uint64(usage.OutputTokens)
			continue
		}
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
		return 0, ErrInvalidRequest
	}
	return int(prefix + extra), nil
}

func (c *OpenAI) input(messages []store.Message) (responses.ResponseInputParam, error) {
	var input responses.ResponseInputParam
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
					input = append(input, param.Override[responses.ResponseInputItemUnionParam](json.RawMessage(item)))
				}
			} else {
				if msg.Text != "" || len(msg.ToolCalls) == 0 {
					input = append(input, responses.ResponseInputItemParamOfMessage(msg.Text, "assistant"))
				}
				for _, call := range msg.ToolCalls {
					input = append(input, responses.ResponseInputItemParamOfFunctionCall(call.Arguments, call.CallID, call.Name))
				}
			}
			continue
		case "tool":
			for _, result := range msg.ToolResults {
				output := responses.ResponseInputItemParamOfFunctionCallOutput(result.Output)
				output.OfFunctionCallOutput.CallID = param.NewOpt(result.CallID)
				input = append(input, output)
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
		var content responses.ResponseInputMessageContentListParam
		if msg.Text != "" {
			content = append(content, responses.ResponseInputContentParamOfInputText(msg.Text))
		}
		for _, ref := range images {
			if c.readMedia == nil {
				return nil, errors.New("llm: missing media store")
			}
			data, err := c.readMedia(ref)
			if errors.Is(err, store.ErrPersistence) {
				return nil, fmt.Errorf("%w: cannot read frozen image", store.ErrPersistence)
			}
			if err != nil || len(data) == 0 {
				return nil, errors.New("llm: cannot read frozen image")
			}
			image := responses.ResponseInputContentParamOfInputImage(responses.ResponseInputImageDetailAuto)
			image.OfInputImage.ImageURL = param.NewOpt("data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(data))
			content = append(content, image)
		}
		if len(content) == 0 {
			return nil, ErrInvalidRequest
		}
		input = append(input, responses.ResponseInputItemParamOfMessage(content, "user"))
		images = nil
	}
	if round.Pending() {
		return nil, ErrInvalidRequest
	}
	return input, nil
}
