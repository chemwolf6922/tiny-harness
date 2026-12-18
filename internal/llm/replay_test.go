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

func exchange(t *testing.T, c *OpenAI, req *Request, reply string) (*store.Message, []byte) {
	t.Helper()
	var wire []byte
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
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
		{Name: "shell", Parameters: []byte(`{"type":"object","properties":{"cmd":{"type":"string"}}}`)},
		{Name: "view_image", Parameters: []byte(`{"type":"object","properties":{"path":{"type":"string"}}}`)},
	}
	const chatID = "oc_private-chat"
	messages := []store.Message{{TurnID: "private-turn", Role: "user", Text: "hello", MediaRefs: []string{frozen.Ref}}}
	replay := func(s *store.Store, reply string) (*store.Message, []byte) {
		t.Helper()
		client, err := NewOpenAI(cfg, "fixed prompt", tools, s.ReadMedia, logger)
		if err != nil {
			t.Fatal(err)
		}
		req, err := client.Prepare(chatID, messages)
		if err != nil {
			t.Fatal(err)
		}
		return exchange(t, client, req, reply)
	}
	msg, first := replay(s, step)
	wantCalls := []store.ToolCall{{CallID: "a", Name: "shell", Arguments: `{"cmd":"pwd"}`}, {CallID: "b", Name: "view_image", Arguments: `{"path":"s.jpg"}`}}
	if msg.TurnID != messages[0].TurnID || msg.Model != cfg.Model || msg.Role != "assistant" ||
		msg.Text != "Checking" || !slices.Equal(msg.ToolCalls, wantCalls) || string(msg.Usage) != usage {
		t.Fatal("assistant message lost deployment identity, calls, text or usage")
	}
	if !strings.Contains(logs.String(), `"cache_write_tokens":512`) || !strings.Contains(logs.String(), `"reasoning_tokens":20`) ||
		!strings.Contains(logs.String(), `"cache_hit_percent":75`) || strings.Contains(logs.String(), "private") {
		t.Fatal("incorrect usage or unsafe logging")
	}

	messages = append(messages, *msg,
		store.Message{TurnID: msg.TurnID, Role: "tool", ToolResults: []store.ToolResult{{CallID: "b", Output: `{"path":"s.jpg"}`}}, MediaRefs: []string{frozen.Ref}},
		store.Message{TurnID: msg.TurnID, Role: "tool", ToolResults: []store.ToolResult{{CallID: "a", Output: "/workspace"}}},
	)
	for _, message := range messages {
		if _, err := s.Append(chatID, message); err != nil {
			t.Fatal(err)
		}
	}
	tools[1].Parameters = []byte(`{"properties":{"path":{"type":"string"}},"type":"object"}`)
	_, next := replay(s, completed)
	var prefix struct {
		Input jsontext.Value `json:"input"`
	}
	if json.Unmarshal(first, &prefix) != nil || !bytes.Contains(next, bytes.TrimSuffix(prefix.Input, []byte("]"))) {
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
		messages = nil
		if err := reopened.Replay(chatID, func(rec store.Record) error {
			messages = append(messages, rec.Message)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		cfg.Model = model
		_, wire := replay(reopened, completed)
		if model == "different-model" {
			if bytes.Contains(wire, []byte("encrypted_content\":\"private")) || bytes.Contains(wire, []byte("fc_1")) ||
				!bytes.Contains(wire, []byte(`"content":"Checking"`)) || !bytes.Contains(wire, []byte(`"name":"shell"`)) ||
				!bytes.Contains(wire, []byte(`"arguments":"{\"cmd\":\"pwd\"}"`)) {
				t.Fatal("model switch kept opaque items or lost normalized history")
			}
			continue
		}
		if !bytes.Equal(next, wire) {
			t.Fatal("request changed across restart")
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
		for i, want := range []string{reasoning, message, shell, view} {
			if string(got.Input[i+1]) != want {
				t.Fatalf("provider item %d changed", i)
			}
		}
		for i, want := range []store.ToolResult{{CallID: "b", Output: `{"path":"s.jpg"}`}, {CallID: "a", Output: "/workspace"}} {
			var output struct {
				Type string `json:"type"`
				store.ToolResult
			}
			if json.Unmarshal(got.Input[i+5], &output) != nil || output.Type != "function_call_output" || output.ToolResult != want {
				t.Fatal("lost matched tool result")
			}
		}
		for _, i := range []int{0, 7} {
			var user struct {
				Role    string              `json:"role"`
				Content []map[string]string `json:"content"`
			}
			if json.Unmarshal(got.Input[i], &user) != nil || user.Role != "user" || len(user.Content) == 0 {
				t.Fatal("missing image input")
			}
			image := user.Content[len(user.Content)-1]
			if image["type"] != "input_image" || image["detail"] != "auto" || image["image_url"] != "data:image/jpeg;base64,"+base64.StdEncoding.EncodeToString(photo.Bytes()) ||
				i == 0 && (len(user.Content) != 2 || user.Content[0]["text"] != "hello") || i == 7 && len(user.Content) != 1 {
				t.Fatal("wrong JPEG data or image placement")
			}
		}
	}
}

func TestInvalidHistoryStaysLocal(t *testing.T) {
	readMedia := func(string) ([]byte, error) { return nil, errors.New("private-path") }
	c, err := NewOpenAI(settings(), "", nil, readMedia, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	call := store.Message{Role: "assistant", TurnID: "turn", ToolCalls: []store.ToolCall{{CallID: "a", Name: "shell", Arguments: "{}"}}}
	output := store.Message{Role: "tool", TurnID: "turn", ToolResults: []store.ToolResult{{CallID: "a", Output: "ok"}}}
	for _, messages := range [][]store.Message{
		{call}, {output}, {call, output, output}, {call, {TurnID: "turn", Role: "user", Text: "hello"}},
		{{TurnID: "turn", Role: "user", MediaRefs: []string{"missing"}}},
	} {
		if _, err := c.Prepare("chat", messages); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("expected a safe local error")
		}
	}
}
