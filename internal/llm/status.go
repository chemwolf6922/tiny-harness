//go:build linux

package llm

import (
	"encoding/json/v2"
	"fmt"
	"math"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/responses"
)

// Status uses the same estimate as request admission without reading media or
// requiring a completed tool round.
func (c *OpenAI) Status(messages []store.Message) (string, error) {
	return c.StatusHistory(messages, messages)
}

func (c *OpenAI) StatusHistory(messages, active []store.Message) (string, error) {
	estimate, err := c.estimate(active)
	if err != nil {
		return "", err
	}
	var input, cached int64
	for _, msg := range messages {
		if msg.Role != "assistant" || msg.Usage == nil {
			continue
		}
		var usage responses.ResponseUsage
		if json.Unmarshal(msg.Usage, &usage) != nil || !validUsage(usage) ||
			usage.InputTokens < 0 || usage.OutputTokens < 0 ||
			usage.InputTokens > math.MaxInt64-input || usage.InputTokensDetails.CachedTokens > math.MaxInt64-cached {
			return "", ErrInvalidRequest
		}
		input += usage.InputTokens
		cached += usage.InputTokensDetails.CachedTokens
	}
	provider := "Azure OpenAI"
	if c.cfg.Endpoint == "https://api.openai.com/v1" {
		provider = "OpenAI"
	}
	rate := "not available (no input tokens recorded)"
	if input != 0 {
		rate = fmt.Sprintf("%.2f%%", 100*float64(cached)/float64(input))
	}
	return fmt.Sprintf("Provider: %s\nModel: %s\nEstimated prompt tokens: %d\nContext window: %d\nMax output tokens: %d\nCached / input tokens: %d / %d\nPrompt cache hit rate: %s\nCompaction: automatic at completed-turn boundaries",
		provider, c.cfg.Model, estimate, c.cfg.ContextWindow, c.cfg.MaxOutputTokens, cached, input, rate), nil
}
