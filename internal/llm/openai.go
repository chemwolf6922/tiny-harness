//go:build linux

// Package llm translates private session messages to stateless model calls.
package llm

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/cespare/xxhash/v2"
	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4/option"
	"github.com/openai/openai-go/v4/packages/param"
	"github.com/openai/openai-go/v4/responses"
	"github.com/openai/openai-go/v4/shared"
)

var (
	ErrInvalidRequest  = errors.New("llm: invalid request")
	ErrInvalidResponse = errors.New("llm: invalid response")
	ErrTransport       = errors.New("llm: transport failure")
	ErrContextLength   = errors.New("llm: input context length exceeded")
	ErrOutputLimit     = errors.New("llm: output token limit reached")
)

// The Responses API requires at least 16 max_output_tokens.
const minOutputTokens = 16

type HTTPError struct {
	StatusCode int
}

func (err *HTTPError) Error() string {
	return fmt.Sprintf("llm: HTTP %d", err.StatusCode)
}

type Client interface {
	Prepare(chatID string, messages []store.Message) (*Request, error)
	Respond(context.Context, *Request) (*store.Message, error)
	NeedsCompaction([]store.Message) (bool, error)
	Summarize(context.Context, string, []store.Message) (*store.Message, error)
}

type Request struct {
	turnID string
	params responses.ResponseNewParams
}

type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  jsontext.Value `json:"parameters"`
	Strict      bool           `json:"strict"`
}

type OpenAI struct {
	cfg         config.LLM
	api         responses.ResponseService
	http        *http.Client
	defaults    responses.ResponseNewParams
	staticBytes uint64
	readMedia   func(string) ([]byte, error)
	logger      *slog.Logger
}

// NewOpenAI fixes the model, instructions and function schemas for all calls.
func NewOpenAI(cfg config.LLM, instructions string, tools []Tool, readMedia func(string) ([]byte, error), logger *slog.Logger) (*OpenAI, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		return nil, errors.New("llm: missing logger")
	}
	auth := option.WithAPIKey(string(cfg.APIKey))
	if cfg.Endpoint != "https://api.openai.com/v1" {
		// Azure v1 uses the deployment as the model, without an api-version query.
		auth = option.WithHeader("api-key", string(cfg.APIKey))
	}
	c := &OpenAI{
		cfg: cfg, readMedia: readMedia, logger: logger,
		http: &http.Client{
			Transport:     http.DefaultTransport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	// Only the caller's context bounds model thinking time.
	c.api = responses.NewResponseService(option.WithBaseURL(cfg.Endpoint), auth,
		option.WithHTTPClient(c.http), option.WithMaxRetries(0), option.WithMiddleware(skipRejectedBody))
	c.defaults = responses.ResponseNewParams{
		Model:     cfg.Model,
		Store:     param.NewOpt(false),
		Include:   []responses.ResponseIncludable{responses.ResponseIncludableReasoningEncryptedContent},
		Reasoning: shared.ReasoningParam{Effort: shared.ReasoningEffort(cfg.ReasoningEffort)},
	}
	if instructions != "" {
		c.defaults.Instructions = param.NewOpt(instructions)
	}
	for _, tool := range tools {
		var schema map[string]any
		if err := json.Unmarshal(tool.Parameters, &schema); err != nil {
			return nil, errors.New("llm: invalid function schema")
		}
		fn := responses.ToolParamOfFunction(tool.Name, schema, tool.Strict)
		fn.OfFunction.Description = param.NewOpt(tool.Description)
		c.defaults.Tools = append(c.defaults.Tools, fn)
	}
	definitions, err := json.Marshal(c.defaults.Tools)
	if err != nil {
		return nil, errors.New("llm: invalid function schema")
	}
	c.staticBytes = uint64(len(instructions) + len(definitions))
	return c, nil
}

// Only 4xx bodies can supply an input-overflow diagnostic. Do not wait for
// a redirect or upstream failure to finish streaming its error page.
func skipRejectedBody(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
	resp, err := next(r)
	if err == nil && resp.StatusCode != http.StatusOK && resp.StatusCode/100 != 4 {
		resp.Body.Close()
		resp.Body = http.NoBody
	}
	return resp, err
}

// Prepare assembles the complete input before the agent commits a new user turn.
func (c *OpenAI) Prepare(chatID string, messages []store.Message) (*Request, error) {
	return c.prepare(chatID, messages, true)
}

func (c *OpenAI) prepare(chatID string, messages []store.Message, reserveSummary bool) (*Request, error) {
	if chatID == "" || len(messages) == 0 || messages[len(messages)-1].TurnID == "" {
		return nil, ErrInvalidRequest
	}
	estimate, err := c.estimate(messages)
	if err != nil {
		return nil, err
	}
	available := c.cfg.ContextWindow - estimate
	if reserveSummary {
		available -= summaryHeadroom
	}
	budget := min(c.cfg.MaxOutputTokens, available)
	// The Responses API sets a minimum of 16 for max_output_tokens. Rounding
	// up would exceed either the configured output cap or the context window.
	if budget < minOutputTokens {
		return nil, fmt.Errorf("%w: Responses requires at least %d output tokens", ErrInvalidRequest, minOutputTokens)
	}
	input, err := c.input(messages)
	if err != nil {
		return nil, err
	}
	p := c.defaults
	p.PromptCacheKey = param.NewOpt(fmt.Sprintf("th:%016x", xxhash.Sum64String(chatID)))
	p.MaxOutputTokens = param.NewOpt(int64(budget))
	p.Input.OfInputItemList = input
	return &Request{turnID: messages[len(messages)-1].TurnID, params: p}, nil
}

// Respond makes one request. On ErrOutputLimit the response contains any
// partial text and usage, never executable or replayable partial tool calls.
func (c *OpenAI) Respond(ctx context.Context, req *Request) (*store.Message, error) {
	var httpResp *http.Response
	var data []byte
	// The SDK's streaming JSON decoder accepts a valid first document followed
	// by junk. Require one complete document before admitting executable calls.
	_, err := c.api.New(ctx, req.params, option.WithResponseInto(&httpResp), option.WithResponseBodyInto(&data))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if httpResp != nil && httpResp.StatusCode != http.StatusOK {
		status := &HTTPError{StatusCode: httpResp.StatusCode}
		if apiErr, ok := errors.AsType[*responses.Error](err); ok && status.StatusCode/100 == 4 && apiErr.Code == "context_length_exceeded" {
			return nil, fmt.Errorf("%w: %w", status, ErrContextLength)
		}
		return nil, status
	}
	if err != nil {
		return nil, ErrTransport
	}
	var body responses.Response
	if json.Unmarshal(data, &body) != nil {
		return nil, ErrInvalidResponse
	}
	return c.decode(ctx, &body, req.turnID)
}
