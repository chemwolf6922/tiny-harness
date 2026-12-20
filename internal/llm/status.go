//go:build linux

package llm

import (
	"fmt"
	"math"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

// Status uses the same estimate as request admission without reading media or
// requiring a completed tool round.
func (c *OpenAI) Status(history store.History) (string, error) {
	estimate, err := c.estimate(history.Active)
	if err != nil {
		return "", err
	}
	var input, cached int64
	for _, raw := range history.Usage {
		usage, err := savedUsage(raw)
		if err != nil || usage.InputTokens > math.MaxInt64-input {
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
