//go:build linux

package tools

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type searchTransport func(*http.Request) (*http.Response, error)

func (f searchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestWebSearch(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{})
	var err error
	r, err = New(config.Search{TavilyAPIKey: "private-search-key"}, nil, r.sandbox, r.sender, r.media)
	if err != nil {
		t.Fatal(err)
	}
	excerpt := strings.Repeat("source excerpt ", 2000)
	payload := `{"query":"current Go release","results":[{"title":"Go","url":"https://go.dev/dl/","content":` +
		strconv.Quote(excerpt) + `,"score":0.95,"published_date":"2026-12-01","raw_content":"private-extra"}],
		"request_id":"private-request","answer":"private-answer"}`
	calls := 0
	r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		defer req.Body.Close()
		if req.Method != http.MethodPost || req.URL.String() != "https://api.tavily.com/search" ||
			req.Header.Get("Authorization") != "Bearer private-search-key" || req.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected search request")
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"query": "current Go release", "search_depth": "advanced", "topic": "news", "time_range": "week",
			"include_domains": []any{"go.dev"}, "exclude_domains": []any{"example.com"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("unexpected request arguments: %s", body)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(payload))}, nil
	})
	reply, err := r.Run(t.Context(), "private-chat", step(store.ToolCall{
		CallID: "search", Name: webSearch,
		Arguments: `{"query":"current Go release","search_depth":"advanced","topic":"news","time_range":"week","include_domains":["go.dev"],"exclude_domains":["example.com"]}`,
	}))
	if err != nil || len(reply.ToolResults) != 1 || calls != 1 || len(reply.MediaRefs) != 0 {
		t.Fatalf("search dispatch: %+v, %v, %d calls", reply, err, calls)
	}
	output := reply.ToolResults[0].Output
	var got searchResponse
	if err := json.Unmarshal([]byte(output), &got); err != nil || got.Query == nil ||
		*got.Query != "current Go release" || len(got.Results) != 1 ||
		got.Results[0] != (searchResult{Title: "Go", URL: "https://go.dev/dl/", Content: excerpt, Score: 0.95, PublishedDate: "2026-12-01"}) {
		t.Fatalf("lost search fields or truncated content: %v", err)
	}
	if strings.Contains(output, "private-") {
		t.Fatal("returned credentials, chat identity or extra provider fields")
	}
}

func TestWebSearchDisabledAndArguments(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{})
	r.transport = searchTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("contacted search provider")
		return nil, nil
	})
	for _, def := range r.Definitions() {
		if def.Name == webSearch {
			t.Fatal("advertised disabled search")
		}
	}
	reply, err := r.Run(t.Context(), "chat", step(store.ToolCall{Name: webSearch, Arguments: `{"query":"Go"}`}))
	if err != nil || !strings.Contains(reply.ToolResults[0].Output, "disabled") {
		t.Fatalf("disabled search: %+v, %v", reply, err)
	}
	r.search.TavilyAPIKey = "private-key"
	for _, args := range []string{
		`{}`, `{"query":" "}`, `{"query":null}`, `{"query":4}`, `{"query":"Go","query":"other"}`,
		`{"query":"Go","api_key":"private-key"}`, `{"query":"Go","url":"https://example.com"}`,
		`{"query":"Go","include_domains":null}`,
	} {
		reply, err := r.Run(t.Context(), "chat", step(store.ToolCall{Name: webSearch, Arguments: args}))
		if err != nil {
			t.Fatal(err)
		}
		checkFailure(t, reply.ToolResults[0])
	}
}

func TestWebSearchFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		err    error
		want   string
	}{
		{name: "redirect", status: 302, body: "private-location", want: "HTTP 302"},
		{name: "unauthorized", status: 401, body: "private-key", want: "HTTP 401"},
		{name: "rate limited", status: 429, body: "private-key", want: "HTTP 429"},
		{name: "upstream", status: 503, body: "private-body", want: "HTTP 503"},
		{name: "transport", err: errors.New("private-url?api_key=private-key"), want: "transport failure"},
		{name: "malformed", status: 200, body: `{"private-body"`, want: "invalid response"},
		{name: "missing results", status: 200, body: `{"query":"Go"}`, want: "invalid response"},
		{name: "missing source URL", status: 200, body: `{"query":"Go","results":[{}]}`, want: "invalid response"},
		{name: "null", status: 200, body: `null`, want: "invalid response"},
		{name: "trailing data", status: 200, body: `{"query":"Go","results":[]}{"private":"body"}`, want: "invalid response"},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := registry(t, t.TempDir(), stubSandbox{})
			r.search.TavilyAPIKey = "private-key"
			calls := 0
			r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				req.Body.Close()
				if test.err != nil {
					return nil, test.err
				}
				return &http.Response{StatusCode: test.status, Body: io.NopCloser(strings.NewReader(test.body))}, nil
			})
			reply, err := r.Run(t.Context(), "chat", step(store.ToolCall{Name: webSearch, Arguments: `{"query":"Go"}`}))
			if err != nil || calls != 1 || !strings.Contains(reply.ToolResults[0].Output, test.want) {
				t.Fatalf("failure or retry: %+v, %v, %d calls", reply, err, calls)
			}
			checkFailure(t, reply.ToolResults[0])
		})
	}
}

func TestWebSearchStalledResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		registry := &Registry{search: config.Search{TavilyAPIKey: "fixture"}}
		registry.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
			calls++
			req.Body.Close()
			reader, writer := io.Pipe()
			context.AfterFunc(req.Context(), func() { writer.CloseWithError(req.Context().Err()) })
			return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
		})
		start := time.Now()
		reply, err := registry.Run(t.Context(), "chat", step(store.ToolCall{Name: webSearch, Arguments: `{"query":"Go"}`}))
		if err != nil || calls != 1 || time.Since(start) != time.Minute || !strings.Contains(reply.ToolResults[0].Output, context.DeadlineExceeded.Error()) {
			t.Fatalf("stalled search: %+v, calls=%d, err=%v", reply, calls, err)
		}
	})
}

func TestWebSearchDefaultsAndCancellation(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{})
	r.search.TavilyAPIKey = "private-key"
	for _, cancelAt := range []string{"", "request", "body"} {
		ctx, cancel := context.WithCancel(t.Context())
		r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			data, err := io.ReadAll(req.Body)
			if err != nil || string(data) != `{"query":"Go"}` {
				t.Errorf("added unrequested provider settings: %s, %v", data, err)
			}
			switch cancelAt {
			case "request":
				cancel()
				return nil, req.Context().Err()
			case "body":
				cancel()
				body := io.MultiReader(strings.NewReader(`{"query":"Go","results":[]}`), iotest.ErrReader(req.Context().Err()))
				return &http.Response{StatusCode: 200, Body: io.NopCloser(body)}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"query":"Go","results":[]}`))}, nil
		})
		reply, err := r.Run(ctx, "chat", step(store.ToolCall{Name: webSearch, Arguments: `{"query":"Go"}`}))
		cancel()
		if cancelAt != "" {
			if !errors.Is(err, context.Canceled) || !strings.Contains(reply.ToolResults[0].Output, "context canceled") {
				t.Fatalf("lost cancellation: %+v, %v", reply, err)
			}
		} else if err != nil || reply.ToolResults[0].Output != `{"query":"Go","results":[]}` {
			t.Fatalf("empty search results: %+v, %v", reply, err)
		}
	}
}
