//go:build linux

// Package llm translates private session messages to stateless model calls.
package llm

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/cespare/xxhash/v2"
	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

var (
	ErrInvalidRequest  = errors.New("llm: invalid request")
	ErrInvalidResponse = errors.New("llm: invalid response")
	ErrTransport       = errors.New("llm: transport failure")
	ErrContextLength   = errors.New("llm: input context length exceeded")
	ErrOutputLimit     = errors.New("llm: output token limit reached")
)

type HTTPError struct {
	StatusCode int
}

func (err *HTTPError) Error() string {
	return fmt.Sprintf("llm: HTTP %d", err.StatusCode)
}

type Client interface {
	Prepare(chatID string, messages []store.Message) (Request, error)
	Respond(context.Context, Request) (*Response, error)
}

type Request struct {
	ChatID               string
	Messages             []store.Message
	EstimatedInputTokens int
}

type Response struct {
	Message store.Message
	Usage   Usage
}

type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  jsontext.Value `json:"parameters"`
	Strict      bool           `json:"strict"`
}

type OpenAI struct {
	cfg          config.LLM
	instructions string
	tools        jsontext.Value
	readMedia    func(string) ([]byte, error)
	logger       *slog.Logger
	transport    http.RoundTripper
}

// NewOpenAI fixes the model, instructions and function schemas for all calls.
func NewOpenAI(cfg config.LLM, instructions string, tools []Tool, readMedia func(string) ([]byte, error), logger *slog.Logger) (*OpenAI, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		return nil, errors.New("llm: missing logger")
	}
	type function struct {
		Type string `json:"type"`
		Tool
	}
	functions := make([]function, len(tools))
	for i, tool := range tools {
		if tool.Name == "" || tool.Parameters.Kind() != '{' {
			return nil, errors.New("llm: invalid function definition")
		}
		functions[i] = function{Type: "function", Tool: tool}
	}
	slices.SortFunc(functions, func(a, b function) int { return cmp.Compare(a.Name, b.Name) })
	for i := 1; i < len(functions); i++ {
		if functions[i-1].Name == functions[i].Name {
			return nil, errors.New("llm: duplicate function name")
		}
	}
	// Sort keys only in the static schemas, never in provider replay items.
	definitions, err := json.Marshal(functions, jsontext.ReorderRawObjects(true))
	if err != nil {
		return nil, errors.New("llm: invalid function schema")
	}
	return &OpenAI{
		cfg: cfg, instructions: instructions, tools: definitions,
		readMedia: readMedia, logger: logger, transport: http.DefaultTransport,
	}, nil
}

type requestBody struct {
	Model     string   `json:"model"`
	Store     bool     `json:"store"`
	Include   []string `json:"include"`
	Reasoning struct {
		Effort string `json:"effort"`
	} `json:"reasoning,omitzero"`
	PromptCacheKey  string         `json:"prompt_cache_key"`
	Tools           jsontext.Value `json:"tools"`
	Instructions    string         `json:"instructions,omitempty"`
	Input           []any          `json:"input"`
	MaxOutputTokens int            `json:"max_output_tokens"`
}

func (c *OpenAI) outputBudget(req Request) (int, error) {
	if protocol.ValidateChatID(req.ChatID) != nil || len(req.Messages) == 0 ||
		req.Messages[len(req.Messages)-1].TurnID == "" || req.EstimatedInputTokens < 0 {
		return 0, ErrInvalidRequest
	}
	budget := min(c.cfg.MaxOutputTokens, c.cfg.ContextWindow-req.EstimatedInputTokens)
	// The Responses API sets a minimum of 16 for max_output_tokens. Rounding
	// up would exceed either the configured output cap or the context window.
	const minOutputTokens = 16
	if budget < minOutputTokens {
		return 0, fmt.Errorf("%w: Responses requires at least %d output tokens", ErrInvalidRequest, minOutputTokens)
	}
	return budget, nil
}

// Respond makes one request. On ErrOutputLimit the response contains any
// partial text and usage, never executable or replayable partial tool calls.
func (c *OpenAI) Respond(ctx context.Context, req Request) (*Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	budget, err := c.outputBudget(req)
	if err != nil {
		return nil, err
	}
	turnID := req.Messages[len(req.Messages)-1].TurnID
	input, err := c.input(req.Messages)
	if err != nil {
		return nil, err
	}
	body := requestBody{
		Model: c.cfg.Model, Include: []string{"reasoning.encrypted_content"},
		// Cache routing only. Keep raw chat IDs out of provider metadata.
		PromptCacheKey: fmt.Sprintf("th:%016x", xxhash.Sum64String(req.ChatID)),
		Tools:          c.tools, Instructions: c.instructions, Input: input,
		MaxOutputTokens: budget,
	}
	body.Reasoning.Effort = c.cfg.ReasoningEffort
	data, err := json.Marshal(body, jsontext.PreserveRawStrings(true))
	if err != nil {
		return nil, ErrInvalidRequest
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint+"/responses", bytes.NewReader(data))
	if err != nil {
		return nil, ErrInvalidRequest
	}
	r.Header.Set("Content-Type", "application/json")
	if r.URL.Host == "api.openai.com" {
		r.Header.Set("Authorization", "Bearer "+string(c.cfg.APIKey))
	} else {
		r.Header.Set("api-key", string(c.cfg.APIKey))
	}
	// A single RoundTrip never follows a redirect, even on the same host.
	resp, err := c.transport.RoundTrip(r)
	if err != nil {
		return nil, cmp.Or(ctx.Err(), ErrTransport)
	}
	defer resp.Body.Close()
	return c.decode(ctx, resp, turnID)
}
