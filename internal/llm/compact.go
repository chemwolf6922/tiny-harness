//go:build linux

package llm

import (
	"context"
	"slices"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/packages/param"
	"github.com/openai/openai-go/v4/responses"
)

const summaryInstruction = "Summarize this conversation for continuing the work. Preserve the user's goals, decisions, constraints, important workspace paths, files and images, completed work and remaining tasks. Return only the handoff summary, not a reply to the user."

var summaryHeadroom = int(estimatedTokens(uint64(len(summaryInstruction)), 0)) + minOutputTokens

func (c *OpenAI) CheckBudget(messages []store.Message) error {
	budget, err := c.outputBudget(messages, summaryHeadroom)
	if err != nil {
		return err
	}
	if budget < c.cfg.MaxOutputTokens {
		return ErrContextLength
	}
	return nil
}

func (c *OpenAI) PrepareFull(chatID string, messages []store.Message) (*Request, error) {
	if err := c.CheckBudget(messages); err != nil {
		return nil, err
	}
	return c.request(chatID, messages, c.cfg.MaxOutputTokens)
}

// Summarize keeps the existing prefix, model, instructions and tool schemas.
// Tools are disabled; neither summary instructions nor opaque summary output
// become normal conversation messages.
func (c *OpenAI) Summarize(ctx context.Context, chatID string, messages []store.Message) (*store.Message, error) {
	input := append(slices.Clip(messages), store.Message{Role: "user", TurnID: "compaction", Text: summaryInstruction})
	req, err := c.prepare(chatID, input, 0)
	if err != nil {
		return nil, err
	}
	req.params.ToolChoice = responses.ResponseNewParamsToolChoiceUnion{OfToolChoiceMode: param.NewOpt(responses.ToolChoiceOptionsNone)}
	return c.Respond(ctx, req)
}
