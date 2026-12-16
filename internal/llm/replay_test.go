//go:build linux

package llm

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func exchange(t *testing.T, c *OpenAI, req Request, reply string) (*Response, []byte) {
	t.Helper()
	var wire []byte
	c.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		var err error
		wire, err = io.ReadAll(r.Body)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}, err
	})
	result, err := c.Respond(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return result, wire
}

func TestReplayAcrossRestart(t *testing.T) {
	const reasoning = `{"type":"reasoning","id":"rs_1","encrypted_content":"private\u002f+==","summary":[{"type":"summary_text","text":"private-summary"}],"extra":1.2300e+4}`
	const message = `{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Checking"}]}`
	const shell = `{"type":"function_call","id":"fc_1","call_id":"a","name":"shell","arguments":"{\"cmd\":\"pwd\"}"}`
	const view = `{"type":"function_call","id":"fc_2","call_id":"b","name":"view_image","arguments":"{\"path\":\"s.jpg\"}"}`
	const usage = `{"input_tokens":2048,"input_tokens_details":{"cached_tokens":1536,"cache_write_tokens":512},"output_tokens":32,"output_tokens_details":{"reasoning_tokens":20},"extra":"private-usage"}`
	const step = `{"status":"completed","model":"provider-version","output":[` + reasoning + `,` + message + `,` + shell + `,` + view + `],"usage":` + usage + `}`

	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var photo bytes.Buffer
	if err := jpeg.Encode(&photo, image.NewGray(image.Rect(0, 0, 3, 2)), nil); err != nil {
		t.Fatal(err)
	}
	frozen, err := s.FreezeImage(t.Context(), photo.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := settings()
	tools := []Tool{
		{Name: "view_image", Parameters: []byte(`{"type":"object","properties":{"path":{"type":"string"}}}`)},
		{Name: "shell", Parameters: []byte(`{"type":"object","properties":{"cmd":{"type":"string"}}}`)},
	}
	client, err := NewOpenAI(cfg, "fixed prompt", tools, s.ReadMedia, logger)
	if err != nil {
		t.Fatal(err)
	}
	req := question()
	req.Messages[0].MediaRefs = []string{frozen.Ref}
	result, first := exchange(t, client, req, step)
	msg := result.Message
	wantCalls := []store.ToolCall{{CallID: "a", Name: "shell", Arguments: `{"cmd":"pwd"}`}, {CallID: "b", Name: "view_image", Arguments: `{"path":"s.jpg"}`}}
	if msg.TurnID != req.Messages[0].TurnID || msg.Model != cfg.Model || msg.Role != "assistant" ||
		msg.Text != "Checking" || !slices.Equal(msg.ToolCalls, wantCalls) || string(msg.Usage) != usage {
		t.Fatal("assistant message lost deployment identity, calls, text or usage")
	}
	u := result.Usage
	if u.InputTokens != 2048 || u.CachedTokens != 1536 || u.CacheWriteTokens == nil || *u.CacheWriteTokens != 512 ||
		u.OutputTokens != 32 || u.ReasoningTokens != 20 || !strings.Contains(logs.String(), `"cache_hit_percent":75`) ||
		strings.Contains(logs.String(), "private") {
		t.Fatal("incorrect usage or unsafe logging")
	}

	req.Messages = append(req.Messages, msg,
		store.Message{TurnID: msg.TurnID, Role: "tool", ToolResults: []store.ToolResult{{CallID: "b", Output: `{"path":"s.jpg"}`}}, MediaRefs: []string{frozen.Ref}},
		store.Message{TurnID: msg.TurnID, Role: "tool", ToolResults: []store.ToolResult{{CallID: "a", Output: "/workspace"}}},
	)
	for _, message := range req.Messages {
		if _, err := s.Append(req.ChatID, message); err != nil {
			t.Fatal(err)
		}
	}
	tools[0].Parameters = []byte(`{"properties":{"path":{"type":"string"}},"type":"object"}`)
	slices.Reverse(tools)
	_, next := exchange(t, client, req, completed)
	prefix, _, ok := bytes.Cut(first, []byte(`],"max_output_tokens":`))
	if !ok || !bytes.HasPrefix(next, prefix) {
		t.Fatal("adding a tool round changed the existing request prefix")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, model := range []string{cfg.Model, "different-model"} {
		req.Messages = nil
		if err := reopened.Replay(req.ChatID, model, func(rec store.Record) error {
			req.Messages = append(req.Messages, rec.Message)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		cfg.Model = model
		client, err := NewOpenAI(cfg, "fixed prompt", tools, reopened.ReadMedia, logger)
		if err != nil {
			t.Fatal(err)
		}
		_, wire := exchange(t, client, req, completed)
		if model == "different-model" {
			if bytes.Contains(wire, []byte("encrypted_content\":\"private")) || bytes.Contains(wire, []byte("fc_1")) ||
				!bytes.Contains(wire, []byte(`"content":"Checking"`)) || !bytes.Contains(wire, []byte(`"name":"shell","arguments":"{\"cmd\":\"pwd\"}"`)) {
				t.Fatal("model switch kept opaque items or lost normalized history")
			}
			continue
		}
		if !bytes.Equal(next, wire) {
			t.Fatal("request changed across restart or reordered tool definitions")
		}
		var got struct {
			Input []jsontext.Value `json:"input"`
			Tools []struct {
				Type string `json:"type"`
				Tool
			} `json:"tools"`
		}
		if err := json.Unmarshal(wire, &got); err != nil || len(got.Input) != 8 {
			t.Fatalf("invalid replay items: %v", err)
		}
		if len(got.Tools) != 2 || got.Tools[0].Type != "function" || got.Tools[0].Name != "shell" ||
			got.Tools[1].Name != "view_image" || string(got.Tools[1].Parameters) != `{"properties":{"path":{"type":"string"}},"type":"object"}` {
			t.Fatal("missing or unstable function definitions")
		}
		for i, want := range []string{reasoning, message, shell, view,
			`{"type":"function_call_output","call_id":"b","output":"{\"path\":\"s.jpg\"}"}`,
			`{"type":"function_call_output","call_id":"a","output":"/workspace"}`,
		} {
			if string(got.Input[i+1]) != want {
				t.Fatalf("provider item or matched output %d changed", i)
			}
		}
		imagePart := `{"type":"input_image","image_url":"data:image/jpeg;base64,` + base64.StdEncoding.EncodeToString(photo.Bytes()) + `","detail":"auto"}`
		if string(got.Input[0]) != `{"role":"user","content":[{"type":"input_text","text":"hello"},`+imagePart+`]}` ||
			string(got.Input[7]) != `{"role":"user","content":[`+imagePart+`]}` {
			t.Fatal("wrong JPEG data or image placement")
		}
	}
}

func TestInvalidHistoryStaysLocal(t *testing.T) {
	readMedia := func(string) ([]byte, error) { return nil, errors.New("private-path") }
	c, err := NewOpenAI(settings(), "", nil, readMedia, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	c.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		r.Body.Close()
		t.Fatal("sent invalid history to provider")
		return nil, nil
	})
	call := store.Message{Role: "assistant", TurnID: "turn", ToolCalls: []store.ToolCall{{CallID: "a", Name: "shell", Arguments: "{}"}}}
	output := store.Message{Role: "tool", TurnID: "turn", ToolResults: []store.ToolResult{{CallID: "a", Output: "ok"}}}
	for _, messages := range [][]store.Message{
		{call}, {output}, {call, output, output}, {call, question().Messages[0]},
		{{TurnID: "turn", Role: "user", MediaRefs: []string{"missing"}}},
	} {
		if _, err := c.Respond(t.Context(), Request{ChatID: "chat", Messages: messages}); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("expected a safe local error")
		}
	}
}
