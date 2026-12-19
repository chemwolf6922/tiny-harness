//go:build linux

package llm

import (
	"context"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/packages/param"
	"github.com/openai/openai-go/v4/responses"
)

const summaryInstruction = "Summarize this conversation for continuing the work. Preserve the user's goals, decisions, constraints, important workspace paths, files and images, completed work and remaining tasks. Return only the handoff summary, not a reply to the user."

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
	req, err := c.Prepare(chatID, input)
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
	return msg, nil
}
