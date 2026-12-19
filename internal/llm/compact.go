//go:build linux

package llm

import (
	"context"
	"encoding/json/v2"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/packages/param"
	"github.com/openai/openai-go/v4/responses"
)

const summaryInstruction = "Summarize this conversation for continuing the work. Preserve the user's goals, decisions, constraints, important workspace paths, files and images, completed work and remaining tasks. Return only the handoff summary, not a reply to the user."

// Reserve the handoff instruction at the existing 3.5 bytes/token estimate,
// plus the API's minimum output, so a completed reply can be summarized.
const summaryHeadroom = (len(summaryInstruction)*2+6)/7 + minOutputTokens

// NeedsCompaction reserves the configured output allowance. No independent
// threshold is needed: it is the input budget selected by the operator.
func (c *OpenAI) NeedsCompaction(messages []store.Message) (bool, error) {
	estimate, err := c.estimate(messages)
	return estimate > c.cfg.ContextWindow-c.cfg.MaxOutputTokens, err
}

// Summarize keeps the existing prefix, model, instructions and tool schemas.
// Tools are disabled; neither summary instructions nor opaque summary output
// become normal conversation messages.
func (c *OpenAI) Summarize(ctx context.Context, chatID string, messages []store.Message) (*store.Message, error) {
	input := append([]store.Message(nil), messages...)
	input = append(input, store.Message{Role: "user", TurnID: "compaction", Text: summaryInstruction})
	req, err := c.prepare(chatID, input, false)
	if err != nil {
		return nil, err
	}
	req.params.ToolChoice = responses.ResponseNewParamsToolChoiceUnion{OfToolChoiceMode: param.NewOpt(responses.ToolChoiceOptionsNone)}
	msg, err := c.Respond(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(msg.ToolCalls) != 0 || strings.TrimSpace(msg.Text) == "" {
		return nil, ErrInvalidResponse
	}
	for _, raw := range msg.OpaqueItems {
		var item responses.ResponseOutputItemUnion
		if json.Unmarshal(raw, &item) != nil {
			return nil, ErrInvalidResponse
		}
		for _, part := range item.Content {
			if part.Type == "refusal" {
				return nil, ErrInvalidResponse
			}
		}
	}
	return msg, nil
}
