//go:build linux

package llm

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func settings() config.LLM {
	return config.LLM{
		Endpoint: "https://api.openai.com/v1", Model: "deployment", APIKey: "private-key",
		ContextWindow: 4000, MaxOutputTokens: 1000,
	}
}

func TestSummarizePreservesRequestPrefixAndDisablesTools(t *testing.T) {
	c, err := NewOpenAI(settings(), "fixed instructions", []Tool{{
		Name: "shell", Description: "run", Parameters: []byte(`{"type":"object","properties":{}}`),
	}}, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	history := []store.Message{{TurnID: "turn", Role: "user", Text: "work"}}
	normal, err := c.Prepare("chat", history)
	if err != nil {
		t.Fatal(err)
	}
	_, previous := exchange(t, c, normal, completed)
	var summaryWire []byte
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		summaryWire, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completed))}, nil
	})
	result, err := c.Summarize(t.Context(), "chat", history)
	if err != nil || result.Text != "hello" || len(result.OpaqueItems) != 0 {
		t.Fatalf("summary result: %+v, %v", result, err)
	}
	var old, summary map[string]jsontext.Value
	if json.Unmarshal(previous, &old) != nil || json.Unmarshal(summaryWire, &summary) != nil {
		t.Fatal("invalid request")
	}
	for _, key := range []string{"model", "instructions", "tools", "prompt_cache_key", "reasoning", "store", "include"} {
		if !bytes.Equal(old[key], summary[key]) {
			t.Fatalf("summary changed %s", key)
		}
	}
	if !bytes.HasPrefix(summary["input"], bytes.TrimSuffix(old["input"], []byte("]"))) ||
		string(summary["tool_choice"]) != `"none"` {
		t.Fatalf("summary prefix/tool choice: %s", summaryWire)
	}
	for _, body := range []string{
		`{"status":"completed","usage":{"input_tokens":200,"output_tokens":2},"output":[{"type":"message","role":"assistant","content":[{"type":"refusal","refusal":"Cannot summarize"}]}]}`,
		`{"status":"completed","usage":{"input_tokens":200,"output_tokens":2},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"some text"},{"type":"refusal","refusal":"Cannot summarize"}]}]}`,
		`{"status":"completed","usage":{"input_tokens":200,"output_tokens":2},"output":[{"type":"function_call","call_id":"a","name":"shell","arguments":"{}"}]}`,
		`{"status":"completed","usage":{"input_tokens":200,"output_tokens":2},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":" " }]}]}`,
		`{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":200,"output_tokens":2},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]}]}`,
	} {
		c.http.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		if _, err := c.Summarize(t.Context(), "chat", history); err == nil {
			t.Fatal("accepted unusable summary")
		}
	}
}

func TestCompactionUsesConfiguredInputBudget(t *testing.T) {
	c, err := NewOpenAI(settings(), "", nil, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	budget := c.cfg.ContextWindow - c.cfg.MaxOutputTokens - summaryHeadroom
	for _, tokens := range []int{budget, budget + 1} {
		req, err := c.PrepareFull("chat", []store.Message{{TurnID: "turn", Role: "user", Text: strings.Repeat("x", tokens*7/2-int(c.staticBytes))}})
		if tokens == budget {
			if err != nil || req.params.MaxOutputTokens.Value != int64(c.cfg.MaxOutputTokens) {
				t.Fatalf("full output at budget boundary: %+v, %v", req, err)
			}
		} else if !errors.Is(err, ErrContextLength) {
			t.Fatalf("accepted over-budget input: %v", err)
		}
	}
}

func TestLowOutputCapTriggersRecoverableCompaction(t *testing.T) {
	cfg := settings()
	cfg.MaxOutputTokens = minOutputTokens
	c, err := NewOpenAI(cfg, "", nil, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	history := []store.Message{
		{Role: "user", TurnID: "old", Text: "old"},
		{Role: "assistant", TurnID: "old", Model: c.cfg.Model, Text: "done",
			Usage: []byte(fmt.Sprintf(`{"input_tokens":%d,"output_tokens":%d}`,
				cfg.ContextWindow-summaryHeadroom-minOutputTokens, minOutputTokens)),
			OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`)},
		},
		{Role: "user", TurnID: "new", Text: "next"},
	}
	if _, err := c.Prepare("chat", history); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("fixture should exceed normal admission: %v", err)
	}
	if _, err := c.PrepareFull("chat", history); !errors.Is(err, ErrContextLength) {
		t.Fatalf("recoverable input skipped compaction: %v", err)
	}
	c.http.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completed))}, nil
	})
	if _, err := c.Summarize(t.Context(), "chat", history[:2]); err != nil {
		t.Fatalf("completed prefix should still fit summarization: %v", err)
	}
}
func TestNormalAdmissionReservesAFeasibleSummaryRequest(t *testing.T) {
	c, err := NewOpenAI(settings(), "", nil, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	estimate := c.cfg.ContextWindow - summaryHeadroom - minOutputTokens
	history := []store.Message{{Role: "user", TurnID: "turn",
		Text: strings.Repeat("x", estimate*7/2-int(c.staticBytes))}}
	req, err := c.Prepare("chat", history)
	if err != nil || req.params.MaxOutputTokens.Value != minOutputTokens {
		t.Fatalf("near-window admission: %+v, %v", req, err)
	}
	history = append(history, store.Message{Role: "assistant", TurnID: "turn", Model: c.cfg.Model, Text: "done",
		Usage:       []byte(fmt.Sprintf(`{"input_tokens":%d,"output_tokens":%d}`, estimate, minOutputTokens)),
		OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`)},
	})
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		var wire struct {
			Budget int `json:"max_output_tokens"`
		}
		data, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(data, &wire) != nil || wire.Budget != minOutputTokens {
			t.Fatalf("summary did not fit reserved headroom: %s, %v", data, err)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completed))}, nil
	})
	if _, err := c.Summarize(t.Context(), "chat", history); err != nil {
		t.Fatalf("admitted completed reply could not be summarized: %v", err)
	}
}

func TestStatusUsesAdmissionEstimateAndSavedUsage(t *testing.T) {
	c, err := NewOpenAI(settings(), "", nil, func(string) ([]byte, error) {
		t.Fatal("status read frozen media")
		return nil, nil
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	messages := []store.Message{
		{Role: "assistant", Model: "previous-model", Usage: []byte(`{"input_tokens":100,"output_tokens":10,"input_tokens_details":{"cached_tokens":20}}`)},
		{Role: "assistant", Model: "deployment", Text: "private-text",
			Usage:       []byte(`{"input_tokens":900,"output_tokens":100,"input_tokens_details":{"cached_tokens":450}}`),
			OpaqueItems: []jsontext.Value{[]byte(`{"private":"reasoning"}`)}},
		{Role: "user", Text: "abcdefg", MediaRefs: []string{"private-media"}},
	}
	history := store.History{Active: messages, Usage: []jsontext.Value{messages[0].Usage, messages[1].Usage}}
	text, err := c.Status(history)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Provider: OpenAI", "Model: deployment", "Estimated prompt tokens: 2538",
		"Context window: 4000", "Max output tokens: 1000", "Cached / input tokens: 470 / 1000",
		"Prompt cache hit rate: 47.00%", "Compaction: automatic at completed-turn boundaries"} {
		if !strings.Contains(text, want) {
			t.Fatalf("status missing %q: %s", want, text)
		}
	}
	if strings.Contains(text, "private") || strings.Contains(text, "previous-model") {
		t.Fatal("status exposed saved content")
	}
	text, err = c.Status(store.History{})
	if err != nil || !strings.Contains(text, "not available (no input tokens recorded)") {
		t.Fatalf("empty status: %s, %v", text, err)
	}
	history.Usage[0] = []byte(`{"input_tokens":"100","output_tokens":10}`)
	if _, err := c.Status(history); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("accepted invalid saved usage: %v", err)
	}
}

func question(t *testing.T, c *OpenAI, chatID string) *Request {
	t.Helper()
	req, err := c.Prepare(chatID, []store.Message{{TurnID: "private-turn", Role: "user", Text: "hello"}})
	if err != nil {
		t.Fatal(err)
	}
	return req
}

const completed = `{"status":"completed","usage":{"input_tokens":200,"output_tokens":2},"output":[
	{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}]}`

func TestPrepareToolFollowUp(t *testing.T) {
	cfg := settings()
	cfg.ContextWindow += summaryHeadroom
	reads := 0
	c, err := NewOpenAI(cfg, "fixed prompt", nil, func(string) ([]byte, error) {
		reads++
		return []byte("jpeg"), nil
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	history := []store.Message{
		{Role: "user", TurnID: "t1", Text: "look at the chart"},
		{
			Role: "assistant", TurnID: "t1", Model: cfg.Model,
			Usage:       []byte(`{"input_tokens":2430,"output_tokens":16}`),
			ToolCalls:   []store.ToolCall{{CallID: "a", Name: "view_image", Arguments: "{}"}},
			OpaqueItems: []jsontext.Value{[]byte(`{"type":"function_call","call_id":"a","name":"view_image","arguments":"{}"}`)},
		},
		{Role: "tool", TurnID: "t1", MediaRefs: []string{"chart"}, ToolResults: []store.ToolResult{{CallID: "a", Output: "abcdef"}}},
	}
	// Leave exactly 16 output tokens after reserving summary headroom.
	if _, err := c.PrepareFull("chat", history); !errors.Is(err, ErrContextLength) || reads != 0 {
		t.Fatalf("loaded media before compaction: %d reads, %v", reads, err)
	}
	req, err := c.Prepare("chat", history)
	if err != nil || reads != 1 {
		t.Fatalf("preparing frozen image: %d reads, %v", reads, err)
	}
	history[2].ToolResults[0].Output += "g"
	_, wire := exchange(t, c, req, completed)
	var body struct {
		Budget int `json:"max_output_tokens"`
	}
	if json.Unmarshal(wire, &body) != nil || body.Budget != 16 || reads != 1 || bytes.Contains(wire, []byte("abcdefg")) {
		t.Fatal("respond did not use the prepared input and remaining budget")
	}
	if _, err := c.Prepare("chat", history); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("accepted a follow-up with only 15 tokens left: %v", err)
	}
	history[1].Model = "previous-model"
	if _, err := c.Prepare("chat", history); err != nil {
		t.Fatalf("reused incompatible model usage: %v", err)
	}
}

func TestResponsesWire(t *testing.T) {
	for _, test := range []struct {
		endpoint, path, effort, auth, key string
	}{
		{"api.openai.com/v1", "/v1/responses", "", "Bearer private-key", ""},
		{"example.services.ai.azure.com/openai/v1", "/openai/v1/responses", "minimal", "", "private-key"},
	} {
		t.Run(test.endpoint, func(t *testing.T) {
			cfg := settings()
			cfg.Endpoint, cfg.ReasoningEffort = "https://"+test.endpoint+"/", test.effort
			c, err := NewOpenAI(cfg, "fixed", nil, nil, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			var budgets []int
			c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if r.Method != "POST" || r.URL.String() != cfg.Endpoint+"responses" || r.URL.RequestURI() != test.path ||
					r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != test.auth ||
					r.Header.Get("api-key") != test.key {
					t.Fatal("wrong Responses endpoint, method or credentials")
				}
				data, err := io.ReadAll(r.Body)
				var fields map[string]jsontext.Value
				if err != nil || json.Unmarshal(data, &fields) != nil || bytes.Contains(data, []byte("private-")) {
					t.Fatal("invalid request or leaked local identifiers")
				}
				if string(fields["store"]) != "false" || string(fields["include"]) != `["reasoning.encrypted_content"]` ||
					string(fields["model"]) != `"deployment"` || string(fields["instructions"]) != `"fixed"` ||
					fields["previous_response_id"] != nil || fields["prompt_cache_options"] != nil {
					t.Fatal("incorrect stateless request options")
				}
				if test.effort == "" && fields["reasoning"] != nil || test.effort != "" && string(fields["reasoning"]) != `{"effort":"minimal"}` {
					t.Fatal("incorrect reasoning option")
				}
				var key string
				var budget int
				if json.Unmarshal(fields["prompt_cache_key"], &key) != nil || !strings.HasPrefix(key, "th:") || len(key) > 64 ||
					json.Unmarshal(fields["max_output_tokens"], &budget) != nil {
					t.Fatal("invalid cache key or output budget")
				}
				keys = append(keys, key)
				budgets = append(budgets, budget)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completed))}, nil
			})
			for _, chat := range []string{"oc_private-chat", "oc_private-chat", strings.Repeat("a", 64)} {
				result, err := c.Respond(t.Context(), question(t, c, chat))
				if err != nil || result.Text != "hello" || bytes.Contains(result.Usage, []byte("cache_write_tokens")) {
					t.Fatalf("unexpected result: %v", err)
				}
			}
			if keys[0] != keys[1] || keys[0] == keys[2] || budgets[0] != cfg.MaxOutputTokens {
				t.Fatalf("cache routing or output budget changed: %v, %v", keys, budgets)
			}
		})
	}
}

func TestLongModelResponseHasNoLocalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := NewOpenAI(settings(), "", nil, nil, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			if _, hasDeadline := r.Context().Deadline(); hasDeadline {
				t.Fatal("SDK imposed a model deadline")
			}
			time.Sleep(time.Hour)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completed))}, nil
		})
		if _, err := c.Respond(t.Context(), question(t, c, "chat")); err != nil {
			t.Fatal(err)
		}
	})
}

func TestEndpointAndRedirects(t *testing.T) {
	cfg := settings()
	cfg.Endpoint = "https://api.openai.com.example.org/v1"
	logger := slog.New(slog.DiscardHandler)
	if _, err := NewOpenAI(cfg, "", nil, nil, logger); err == nil {
		t.Fatal("client accepted an untrusted endpoint")
	}
	for _, location := range []string{"/next", "http://api.openai.com/downgrade", "https://example.org/?private-token"} {
		t.Run(location, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/responses" {
					t.Error("followed redirect")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.Header().Set("Location", location)
				w.WriteHeader(http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			c, err := NewOpenAI(settings(), "", nil, nil, logger)
			if err != nil {
				t.Fatal(err)
			}
			c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
				local := r.Clone(r.Context())
				local.URL.Host = server.Listener.Addr().String()
				return server.Client().Transport.RoundTrip(local)
			})
			_, err = c.Respond(t.Context(), question(t, c, "chat"))
			var status *HTTPError
			if !errors.As(err, &status) || status.StatusCode != 307 || strings.Contains(err.Error(), "private-") {
				t.Fatalf("redirect: %v", err)
			}
		})
	}
}

type unexpectedBody struct{ t *testing.T }

func (b unexpectedBody) Read([]byte) (int, error) {
	b.t.Error("waited for the body of a rejected response")
	return 0, io.EOF
}

func TestProviderFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"input", 400, `{"error":{"code":"context_length_exceeded","message":"private-message"}}`, ErrContextLength},
		{"unrelated", 400, `{"error":{"code":"private-code","message":"context_length_exceeded"}}`, nil},
		{"oversized", 413, `private-body`, nil},
		{"unavailable", 503, `{"error":{"code":"private-code"}}`, nil},
		{"failed", 200, `{"status":"failed","error":{"code":"private-code"}}`, nil},
		{"failed input", 200, `{"status":"failed","error":{"code":"context_length_exceeded"}}`, ErrContextLength},
		{"cancelled", 200, `{"status":"cancelled"}`, nil},
		{"filtered", 200, `{"status":"incomplete","incomplete_details":{"reason":"content_filter"},"usage":{"input_tokens":47,"output_tokens":8,"extra":"private-value"}}`, nil},
		{"trailing data", 200, completed + `private-junk`, ErrInvalidResponse},
		{"bad usage", 200, strings.Replace(completed, `"input_tokens":200`, `"input_tokens":"private-count"`, 1), ErrInvalidResponse},
		{"boolean usage", 200, strings.Replace(completed, `"input_tokens":200`, `"input_tokens":true`, 1), ErrInvalidResponse},
		{"numeric call ID", 200, `{"status":"completed","usage":{"input_tokens":1,"output_tokens":2},"output":[{"type":"function_call","call_id":12,"name":"shell","arguments":"{}"}]}`, ErrInvalidResponse},
		{"duplicate call IDs", 200, `{"status":"completed","usage":{"input_tokens":1,"output_tokens":2},"output":[{"type":"function_call","call_id":"same","name":"shell","arguments":"{}"},{"type":"function_call","call_id":"same","name":"shell","arguments":"{}"}]}`, ErrInvalidResponse},
		{"missing text", 200, strings.Replace(completed, `"text":"hello"`, `"other":"private-text"`, 1), ErrInvalidResponse},
		{"unknown item", 200, strings.Replace(completed, `"message"`, `"private-type"`, 1), ErrInvalidResponse},
		{"transport", 0, "", ErrTransport},
		{"interrupted body", 200, completed, ErrTransport},
		{"cancel", 0, "", context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			c, err := NewOpenAI(settings(), "", nil, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
				r.Body.Close()
				calls++
				if test.want == context.Canceled {
					cancel()
				}
				if test.status == 0 {
					return nil, errors.New("private-transport")
				}
				var body io.Reader = strings.NewReader(test.body)
				if test.status == 503 {
					body = unexpectedBody{t}
				}
				if test.name == "interrupted body" {
					body = iotest.DataErrReader(iotest.TimeoutReader(body))
				}
				return &http.Response{
					StatusCode: test.status, Status: "private-status",
					Header: http.Header{"X-Error": {"private-header"}}, Body: io.NopCloser(body),
				}, nil
			})
			result, err := c.Respond(ctx, question(t, c, "chat"))
			if err == nil || result != nil || calls != 1 || (test.want != nil && !errors.Is(err, test.want)) ||
				errors.Is(err, ErrContextLength) != (test.want == ErrContextLength) || errors.Is(err, ErrOutputLimit) {
				t.Fatalf("unexpected error classification or retry: %v", err)
			}
			var status *HTTPError
			if test.status >= 400 && (!errors.As(err, &status) || status.StatusCode != test.status) {
				t.Fatal("lost HTTP status")
			}
			if strings.Contains(fmt.Sprint(err, logs.String()), "private-") {
				t.Fatal("failure exposed private data")
			}
			if test.name == "filtered" && !strings.Contains(logs.String(), `"input_tokens":47`) {
				t.Fatal("lost usage for filtered output")
			}
		})
	}
}

func TestOutputExhaustion(t *testing.T) {
	const body = `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},
		"usage":{"input_tokens":4,"output_tokens":10,"output_tokens_details":{"reasoning_tokens":7}},
		"output":[{"type":"message","role":"assistant","status":"incomplete","content":[{"type":"output_text","text":"so far"}]},
		{"type":"function_call","call_id":"a","name":"shell","arguments":"{\"cmd\":"}]}`
	c, err := NewOpenAI(settings(), "", nil, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		r.Body.Close()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	result, err := c.Respond(t.Context(), question(t, c, "chat"))
	if !errors.Is(err, ErrOutputLimit) || errors.Is(err, ErrContextLength) || result == nil ||
		result.Text != "so far" || len(result.ToolCalls) != 0 || len(result.OpaqueItems) != 0 ||
		!bytes.Contains(result.Usage, []byte(`"reasoning_tokens":7`)) {
		t.Fatalf("partial output discarded or incomplete call admitted: %v", err)
	}
}
