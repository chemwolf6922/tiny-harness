//go:build linux

package agent

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/tools"
)

type provider func(context.Context, []byte) (string, error)

func (p provider) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	body, err := p(r.Context(), data)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
}

type sandbox struct {
	tools.Sandbox
	exec  func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error)
	photo []byte
}

func (s sandbox) Exec(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
	return s.exec(ctx, req)
}

func (s sandbox) Download(_ context.Context, chat, path string, dst io.Writer) (int64, error) {
	if chat != "private-chat" || path != "chart.jpg" {
		return 0, errors.New("unexpected download")
	}
	return io.Copy(dst, bytes.NewReader(s.photo))
}

type outbox struct {
	sent         []string
	afterMessage func() error
}

func (o *outbox) SendMessage(_ context.Context, chatID, text string) error {
	o.sent = append(o.sent, chatID+":"+text)
	if o.afterMessage != nil {
		return o.afterMessage()
	}
	return nil
}

func (o *outbox) SendFile(_ context.Context, chatID, name string, data []byte) error {
	o.sent = append(o.sent, chatID+":"+name+":"+string(data))
	return nil
}

func openAgent(t *testing.T, dir string, sb sandbox, sender tools.Sender, p provider) *Agent {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
		if bytes.Contains(logs.Bytes(), []byte("private-")) {
			t.Error("agent logged private data")
		}
	})
	cfg := config.LLM{
		Endpoint: "https://api.openai.com/v1", APIKey: "private-key", Model: "model",
		ContextWindow: 4096, MaxOutputTokens: 1024,
	}
	// New captures the transport. Restore it before running any turns.
	old := http.DefaultTransport
	http.DefaultTransport = p
	defer func() { http.DefaultTransport = old }()
	a, err := New(config.Config{LLM: cfg}, s, sb, sender, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func history(t *testing.T, a *Agent, chatID string) []store.Message {
	t.Helper()
	var messages []store.Message
	err := a.sessions.Replay(chatID, func(rec store.Record) error {
		messages = append(messages, rec.Message)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return messages
}

func TestStatusAcrossRestartAndActiveToolRound(t *testing.T) {
	dir := t.TempDir()
	provider := func(context.Context, []byte) (string, error) {
		t.Fatal("status called model")
		return "", nil
	}
	a := openAgent(t, dir, sandbox{}, &outbox{}, provider)
	for _, msg := range []store.Message{
		{TurnID: "turn", Role: "user", Text: "private-user"},
		{TurnID: "turn", Role: "assistant", Model: "model", Text: "private-assistant",
			ToolCalls: []store.ToolCall{{CallID: "call", Name: "shell", Arguments: `{"cmd":"private-command"}`}},
			Usage:     []byte(`{"input_tokens":200,"output_tokens":10,"input_tokens_details":{"cached_tokens":100}}`)},
	} {
		if _, err := a.sessions.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	a.active.Store("chat", context.CancelFunc(func() { t.Fatal("status stopped agent") }))
	text, err := a.Status(t.Context(), "chat")
	if err != nil || !strings.Contains(text, "Agent turn active: true") ||
		!strings.Contains(text, "Cached / input tokens: 100 / 200") || strings.Contains(text, "private-") {
		t.Fatalf("active status: %s, %v", text, err)
	}
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Status(t.Context(), "chat"); !errors.Is(err, store.ErrPersistence) {
		t.Fatalf("status persistence failure: %v", err)
	}
	a = openAgent(t, dir, sandbox{}, &outbox{}, provider)
	text, err = a.Status(t.Context(), "chat")
	if err != nil || !strings.Contains(text, "Agent turn active: false") ||
		!strings.Contains(text, "Prompt cache hit rate: 50.00%") {
		t.Fatalf("restarted status: %s, %v", text, err)
	}
	text, err = a.Status(t.Context(), "other")
	if err != nil || !strings.Contains(text, "Cached / input tokens: 0 / 0") {
		t.Fatalf("other chat status: %s, %v", text, err)
	}
}

const (
	mixed = `{"status":"completed","usage":{"input_tokens":900,"output_tokens":100},"output":[
		{"type":"reasoning","encrypted_content":"private-reasoning\u002f+=="},
		{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking"}]},
		{"type":"function_call","call_id":"image","name":"view_image","arguments":"{\"path\":\"chart.jpg\"}"},
		{"type":"function_call","call_id":"one","name":"shell","arguments":"{\"cmd\":\"pwd\"}"}]}`
	command = `{"status":"completed","usage":{"input_tokens":2800,"output_tokens":32},"output":[
		{"type":"function_call","call_id":"two","name":"shell","arguments":"{\"cmd\":\"pwd\"}"}]}`
	finished = `{"status":"completed","usage":{"input_tokens":2900,"output_tokens":12},"output":[
		{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`
)

func TestDeveloperInstructions(t *testing.T) {
	const base = "See /workspace/AGENTS.md for workspace instructions."
	for _, test := range []struct{ name, setting, want string }{
		{"omitted", "", base},
		{"empty", `,"additional_instructions":""`, base},
		{"multiline", `,"additional_instructions":"Use metric units.\nBe concise."`, base + "\n\nUse metric units.\nBe concise."},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := config.Load(strings.NewReader(`{
				"feishu":{"app_id":"fixture","app_secret":"fixture"},
				"llm":{"endpoint":"https://api.openai.com/v1","api_key":"fixture","model":"test"` + test.setting + `}
			}`))
			if err != nil {
				t.Fatal(err)
			}
			sessions, err := store.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer sessions.Close()
			var request struct {
				Instructions string `json:"instructions"`
			}
			old := http.DefaultTransport
			http.DefaultTransport = provider(func(_ context.Context, wire []byte) (string, error) {
				return finished, json.Unmarshal(wire, &request)
			})
			a, err := New(*cfg, sessions, sandbox{}, new(outbox), slog.New(slog.DiscardHandler))
			http.DefaultTransport = old
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "turn", Text: "hello"}); err != nil {
				t.Fatal(err)
			}
			if request.Instructions != test.want {
				t.Fatalf("instructions = %q, want %q", request.Instructions, test.want)
			}
		})
	}
}

func TestManualCompactionAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	calls := 0
	send := func(_ context.Context, wire []byte) (string, error) {
		calls++
		if !bytes.Contains(wire, []byte(`"tool_choice":"none"`)) || !bytes.Contains(wire, []byte("old answer")) {
			t.Fatal("manual compaction did not summarize the completed prefix with tools disabled")
		}
		return strings.Replace(finished, `"done"`, `"remember report.csv"`, 1), nil
	}
	a := openAgent(t, dir, sandbox{}, new(outbox), send)
	if text, err := a.Compact(t.Context(), "chat"); err != nil || text != "No completed turns to compact." || calls != 0 {
		t.Fatalf("empty compaction: %q, %v, calls=%d", text, err, calls)
	}
	for _, msg := range []store.Message{
		{Role: "user", TurnID: "old", Text: "old input"},
		{Role: "assistant", TurnID: "old", Model: "model", Text: "old answer", Usage: []byte(`{"input_tokens":100,"output_tokens":10}`)},
	} {
		if _, err := a.sessions.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	saved, err := a.sessions.History(t.Context(), "chat")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.client.CheckBudget(saved.Active); err != nil {
		t.Fatalf("test history exceeds automatic threshold: %v", err)
	}
	if text, err := a.Compact(t.Context(), "chat"); err != nil || text != "Context compacted." || calls != 1 {
		t.Fatalf("manual compaction: %q, %v, calls=%d", text, err, calls)
	}
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	a = openAgent(t, dir, sandbox{}, new(outbox), send)
	if text, err := a.Compact(t.Context(), "chat"); err != nil || text != "No completed turns to compact." || calls != 1 {
		t.Fatalf("checkpoint-only compaction: %q, %v, calls=%d", text, err, calls)
	}
	saved, err = a.sessions.History(t.Context(), "chat")
	if err != nil || len(saved.Active) != 1 || saved.Active[0].Text != "Conversation checkpoint:\nremember report.csv" ||
		len(saved.Usage) != 2 || len(history(t, a, "chat")) != 2 {
		t.Fatalf("restart lost history or usage: %+v, %v", saved, err)
	}
}

func TestManualCompactionFailureAndBusyChat(t *testing.T) {
	for _, mode := range []string{"busy", "canceled", "refusal", "persistence"} {
		t.Run(mode, func(t *testing.T) {
			var a *Agent
			calls := 0
			a = openAgent(t, t.TempDir(), sandbox{}, new(outbox), func(ctx context.Context, _ []byte) (string, error) {
				calls++
				if mode == "canceled" {
					if !a.Stop("chat") {
						t.Fatal("manual compaction was not active")
					}
					return "", ctx.Err()
				}
				if mode == "persistence" {
					return finished, a.sessions.Close()
				}
				return strings.Replace(finished, `{"type":"output_text","text":"done"}`, `{"type":"refusal","refusal":"Cannot summarize"}`, 1), nil
			})
			for _, msg := range []store.Message{
				{Role: "user", TurnID: "old", Text: "old input"},
				{Role: "assistant", TurnID: "old", Model: "model", Text: "old answer", Usage: []byte(`{"input_tokens":100,"output_tokens":10}`)},
			} {
				if _, err := a.sessions.Append("chat", msg); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "busy" {
				a.active.Store("chat", context.CancelFunc(func() {}))
			}
			_, err := a.Compact(t.Context(), "chat")
			if err == nil || (mode == "busy" && calls != 0) ||
				(mode == "canceled" && !errors.Is(err, context.Canceled)) ||
				(mode == "persistence" && !errors.Is(err, store.ErrPersistence)) {
				t.Fatalf("manual compaction failure: %v, calls=%d", err, calls)
			}
			if mode != "persistence" {
				saved, err := a.sessions.History(t.Context(), "chat")
				if err != nil || len(saved.Active) != 2 {
					t.Fatalf("failed compaction changed active history: %+v, %v", saved, err)
				}
			}
		})
	}
}

func TestAutomaticCompactionAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	var requests [][]byte
	send := func(_ context.Context, wire []byte) (string, error) {
		requests = append(requests, bytes.Clone(wire))
		if bytes.Contains(wire, []byte(`"tool_choice":"none"`)) {
			return strings.Replace(finished, `"done"`, `"remember outbox/report.csv"`, 1), nil
		}
		if bytes.Contains(wire, []byte("old answer")) || !bytes.Contains(wire, []byte("remember outbox/report.csv")) {
			t.Fatal("normal call did not use checkpoint")
		}
		return finished, nil
	}
	a := openAgent(t, dir, sandbox{}, new(outbox), send)
	for _, msg := range []store.Message{
		{Role: "user", TurnID: "old", Text: "old input"},
		{Role: "assistant", TurnID: "old", Model: "model", Text: "old answer",
			Usage:       []byte(`{"input_tokens":2800,"output_tokens":100,"input_tokens_details":{"cached_tokens":1400}}`),
			OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"old answer"}]}`)}},
	} {
		if _, err := a.sessions.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []string{"next", "third"} {
		got, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: id, Text: strings.Repeat("x", 800)})
		if err != nil || got != "done" || len(requests) != (i+1)*2 {
			t.Fatalf("compaction turn %d: %q, %v, %d calls", i, got, err, len(requests))
		}
		if err := a.sessions.Close(); err != nil {
			t.Fatal(err)
		}
		a = openAgent(t, dir, sandbox{}, new(outbox), send)
	}
	if !bytes.Contains(requests[0], []byte("old answer")) || bytes.Contains(requests[0], []byte(strings.Repeat("x", 800))) ||
		!bytes.Contains(requests[2], []byte("remember outbox/report.csv")) {
		t.Fatal("summary did not use completed prefix")
	}
	if got := history(t, a, "chat"); len(got) != 6 || got[0].Text != "old input" {
		t.Fatalf("original history lost: %+v", got)
	}
	saved, err := a.sessions.History(t.Context(), "chat")
	if err != nil || len(saved.Active) != 3 {
		t.Fatalf("active history: %+v, %v", saved, err)
	}
	status, err := a.Status(t.Context(), "chat")
	if err != nil || !strings.Contains(status, "Cached / input tokens: 1400 / 14400") ||
		!strings.Contains(status, "Compaction: automatic") {
		t.Fatalf("cumulative compaction status: %s, %v", status, err)
	}
}

func TestCompactionDuringResumedToolRound(t *testing.T) {
	dir := t.TempDir()
	a := openAgent(t, dir, sandbox{exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
		t.Fatal("replayed a saved tool")
		return nil, nil
	}}, new(outbox), func(_ context.Context, wire []byte) (string, error) {
		if bytes.Contains(wire, []byte(`"tool_choice":"none"`)) {
			if bytes.Contains(wire, []byte(`"call_id":"a"`)) {
				t.Fatal("summary split unfinished turn")
			}
			return finished, nil
		}
		if !bytes.Contains(wire, []byte(`"call_id":"a"`)) || !bytes.Contains(wire, []byte(`"call_id":"b"`)) ||
			!bytes.Contains(wire, []byte("Conversation checkpoint")) {
			t.Fatal("checkpoint dropped parallel call results")
		}
		return finished, nil
	})
	for _, msg := range []store.Message{
		{Role: "user", TurnID: "old", Text: "old"},
		{Role: "assistant", TurnID: "old", Model: "model", Text: "done",
			Usage:       []byte(`{"input_tokens":2800,"output_tokens":100}`),
			OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`)}},
		{Role: "user", TurnID: "current", Text: strings.Repeat("x", 800)},
		{Role: "assistant", TurnID: "current", Model: "model",
			Usage: []byte(`{"input_tokens":2900,"output_tokens":100}`),
			OpaqueItems: []jsontext.Value{
				[]byte(`{"type":"function_call","call_id":"a","name":"shell","arguments":"{}"}`),
				[]byte(`{"type":"function_call","call_id":"b","name":"shell","arguments":"{}"}`),
			},
			ToolCalls: []store.ToolCall{{CallID: "a", Name: "shell", Arguments: `{}`}, {CallID: "b", Name: "shell", Arguments: `{}`}}},
		{Role: "tool", TurnID: "current", ToolResults: []store.ToolResult{{CallID: "a", Output: strings.Repeat("y", 800)}}},
		{Role: "tool", TurnID: "current", ToolResults: []store.ToolResult{{CallID: "b", Output: "two"}}},
	} {
		if _, err := a.sessions.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "current", Text: "ignored"}); err != nil || got != "done" {
		t.Fatalf("resumed compaction: %q, %v", got, err)
	}
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	a = openAgent(t, dir, sandbox{}, new(outbox), func(context.Context, []byte) (string, error) {
		t.Fatal("status called model")
		return "", nil
	})
	saved, err := a.sessions.History(t.Context(), "chat")
	if err != nil || !saved.Active[2].Unanchored || saved.Active[len(saved.Active)-1].Unanchored ||
		string(saved.Active[2].Usage) != `{"input_tokens":2900,"output_tokens":100}` {
		t.Fatalf("restart lost usage anchor boundary: %+v, %v", saved, err)
	}
}

func TestCompactionAfterLiveToolResult(t *testing.T) {
	calls := 0
	a := openAgent(t, t.TempDir(), sandbox{exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
		return &protocol.ExecResponse{Stdout: strings.Repeat("y", 1100), ExitCode: new(int)}, nil
	}}, new(outbox), func(_ context.Context, wire []byte) (string, error) {
		calls++
		switch calls {
		case 1:
			return command, nil
		case 2:
			if !bytes.Contains(wire, []byte(`"tool_choice":"none"`)) || bytes.Contains(wire, []byte(`"call_id":"two"`)) {
				t.Fatal("summary included current tool round")
			}
			return finished, nil
		default:
			if !bytes.Contains(wire, []byte("Conversation checkpoint")) ||
				!bytes.Contains(wire, []byte(`"call_id":"two"`)) || !bytes.Contains(wire, []byte(strings.Repeat("y", 1100))) {
				t.Fatal("lost current live tool round")
			}
			return finished, nil
		}
	})
	for _, msg := range []store.Message{
		{Role: "user", TurnID: "old", Text: "old"},
		{Role: "assistant", TurnID: "old", Model: "model", Text: "done",
			Usage:       []byte(`{"input_tokens":2800,"output_tokens":100}`),
			OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`)}},
	} {
		if _, err := a.sessions.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "current", Text: "continue"}); err != nil || got != "done" || calls != 3 {
		t.Fatalf("live compaction: %q, %v, %d calls", got, err, calls)
	}
}

func TestCompactionFailureDoesNotCommitNewTurn(t *testing.T) {
	for _, mode := range []string{"incomplete", "refusal", "too large", "persistence", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			var a *Agent
			a = openAgent(t, t.TempDir(), sandbox{}, new(outbox), func(ctx context.Context, wire []byte) (string, error) {
				if !bytes.Contains(wire, []byte(`"tool_choice":"none"`)) {
					t.Fatal("called model after compaction failure")
				}
				switch mode {
				case "incomplete":
					return strings.Replace(finished, `"completed"`, `"incomplete"`, 1), nil
				case "refusal":
					return strings.Replace(finished, `{"type":"output_text","text":"done"}`, `{"type":"refusal","refusal":"Cannot summarize"}`, 1), nil
				case "too large":
					return strings.Replace(finished, `"done"`, strings.Repeat("z", 14000), 1), nil
				case "persistence":
					return finished, a.sessions.Close()
				case "canceled":
					a.Stop("chat")
					return finished, ctx.Err()
				}
				return "", nil
			})
			for _, msg := range []store.Message{
				{Role: "user", TurnID: "old", Text: "old"},
				{Role: "assistant", TurnID: "old", Model: "model", Text: "done",
					Usage:       []byte(`{"input_tokens":2800,"output_tokens":100}`),
					OpaqueItems: []jsontext.Value{[]byte(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}`)}},
			} {
				if _, err := a.sessions.Append("chat", msg); err != nil {
					t.Fatal(err)
				}
			}
			_, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "new", Text: strings.Repeat("x", 800)})
			if err == nil {
				t.Fatal("accepted compaction failure")
			}
			if mode == "persistence" {
				if !errors.Is(err, store.ErrPersistence) {
					t.Fatalf("lost persistence failure: %v", err)
				}
			} else if len(history(t, a, "chat")) != 2 {
				t.Fatal("failed compaction changed conversation")
			}
		})
	}
}

func TestToolLoopAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	var photo bytes.Buffer
	if err := jpeg.Encode(&photo, image.NewGray(image.Rect(0, 0, 3, 2)), nil); err != nil {
		t.Fatal(err)
	}
	var executed []string
	sb := sandbox{photo: photo.Bytes(), exec: func(_ context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
		if req != (protocol.ExecRequest{ChatID: "private-chat", CallID: req.CallID, Cmd: "pwd"}) {
			t.Error("unexpected data in sandbox request")
		}
		executed = append(executed, req.CallID)
		return &protocol.ExecResponse{Stdout: "workspace", ExitCode: new(int)}, nil
	}}
	var requests [][]byte
	send := func(_ context.Context, data []byte) (string, error) {
		if bytes.Contains(data, []byte("private-key")) || bytes.Contains(data, []byte("private-chat")) ||
			bytes.Contains(data, []byte("private-turn")) {
			t.Fatal("leaked credentials or local identifiers into model input")
		}
		requests = append(requests, data)
		switch len(requests) {
		case 1:
			return mixed, nil
		case 2:
			return command, nil
		default:
			return finished, nil
		}
	}
	a := openAgent(t, dir, sb, new(outbox), send)
	got, err := a.Run(t.Context(), Turn{ChatID: "private-chat", ID: "private-turn", Text: "inspect"})
	if err != nil || got != "done" || len(executed) != 2 || executed[0] == executed[1] {
		t.Fatalf("tool loop: %q, %v, %v", got, executed, err)
	}
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	a = openAgent(t, dir, sandbox{}, new(outbox), send)
	got, err = a.Run(t.Context(), Turn{ChatID: "private-chat", ID: "next", Text: "follow up"})
	if err != nil || got != "done" || len(requests) != 4 {
		t.Fatalf("restart: %q, %v, %d requests", got, err, len(requests))
	}
	var previous map[string]jsontext.Value
	for i, wire := range requests {
		var current map[string]jsontext.Value
		if err := json.Unmarshal(wire, &current); err != nil {
			t.Fatal(err)
		}
		if i > 0 && (!bytes.HasPrefix(current["input"], bytes.TrimSuffix(previous["input"], []byte("]"))) ||
			!bytes.Equal(current["tools"], previous["tools"]) || !bytes.Equal(current["instructions"], previous["instructions"])) {
			t.Fatalf("request %d changed the previous prefix", i+1)
		}
		previous = current
	}
	var last struct {
		Input []jsontext.Value `json:"input"`
	}
	if err := json.Unmarshal(requests[3], &last); err != nil || len(last.Input) != 12 {
		t.Fatalf("unexpected replay: %v, %d items", err, len(last.Input))
	}
	for i, want := range map[int]string{
		1:  `"encrypted_content":"private-reasoning\u002f+=="`,
		5:  `"call_id":"image"`,
		6:  `"call_id":"one"`,
		7:  `"image_url":"data:image/jpeg;base64,` + base64.StdEncoding.EncodeToString(photo.Bytes()) + `"`,
		9:  `"call_id":"two"`,
		10: `"text":"done"`,
		11: `"text":"follow up"`,
	} {
		if !bytes.Contains(last.Input[i], []byte(want)) {
			t.Errorf("wrong replay item %d", i)
		}
	}
}

func TestChatDeliveryAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	var sender outbox
	requests := 0
	provider := func(_ context.Context, data []byte) (string, error) {
		requests++
		if bytes.Contains(data, []byte("private-chat")) || bytes.Contains(data, []byte("private-bytes")) {
			t.Error("sent the chat ID or file contents to the model")
		}
		if requests == 1 {
			for _, tool := range []string{"send_message", "send_file"} {
				if !bytes.Contains(data, []byte(`"name":"`+tool+`"`)) {
					t.Errorf("model cannot see %s", tool)
				}
			}
			return `{"status":"completed","usage":{"input_tokens":900,"output_tokens":100},"output":[
				{"type":"function_call","call_id":"progress","name":"send_message","arguments":"{\"text\":\"Checking\",\"is_progress\":true}"},
				{"type":"function_call","call_id":"file","name":"send_file","arguments":"{\"path\":\"chart.jpg\",\"caption\":\"**Chart**\"}"},
				{"type":"function_call","call_id":"final","name":"send_message","arguments":"{\"text\":\"All set\"}"}]}`, nil
		}
		return finished, nil
	}
	for _, id := range []string{"first", "after-restart"} {
		a := openAgent(t, dir, sandbox{photo: []byte("private-bytes")}, &sender, provider)
		if _, err := a.Run(t.Context(), Turn{ChatID: "private-chat", ID: id, Text: "report"}); err != nil {
			t.Fatal(err)
		}
		got := history(t, a, "private-chat")[2].ToolResults
		if len(got) != 3 || !strings.Contains(got[0].Output, `"is_progress":true`) ||
			got[1].Output != `{"sent":true}` || !strings.Contains(got[2].Output, `"is_progress":false`) {
			t.Fatalf("unexpected delivery results: %+v", got)
		}
		if err := a.sessions.Close(); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"private-chat:Checking", "private-chat:chart.jpg:private-bytes", "private-chat:**Chart**", "private-chat:All set"}
	if !slices.Equal(sender.sent, want) {
		t.Fatalf("delivery order or count changed: %v", sender.sent)
	}
}

type agentHTTP func(*http.Request) (*http.Response, error)

func (f agentHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestWebSearchToolLoop(t *testing.T) {
	sessions, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	modelCalls, searchCalls := 0, 0
	transport := agentHTTP(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		wire, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var body string
		switch req.URL.Host {
		case "api.tavily.com":
			searchCalls++
			if req.Header.Get("Authorization") != "Bearer private-search-key" || string(wire) != `{"query":"Go release"}` {
				t.Error("search received the wrong credentials or arguments")
			}
			body = `{"query":"Go release","results":[{"title":"Go","url":"https://go.dev/dl/","content":"Release notes","score":0.9}]}`
		case "api.openai.com":
			modelCalls++
			if req.Header.Get("Authorization") != "Bearer private-model-key" ||
				bytes.Contains(wire, []byte("private-search-key")) || bytes.Contains(wire, []byte("private-chat")) {
				t.Error("model credential isolation failed")
			}
			if !bytes.Contains(wire, []byte(`"name":"web_search"`)) {
				t.Error("configured search was not advertised")
			}
			if modelCalls == 1 {
				body = `{"status":"completed","usage":{"input_tokens":900,"output_tokens":30},"output":[
					{"type":"function_call","call_id":"lookup","name":"web_search","arguments":"{\"query\":\"Go release\"}"}]}`
			} else {
				if !bytes.Contains(wire, []byte("https://go.dev/dl/")) || !bytes.Contains(wire, []byte("Release notes")) {
					t.Error("search sources did not reach the model")
				}
				body = finished
			}
		default:
			t.Fatalf("unexpected external endpoint: %s", req.URL.Host)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	old := http.DefaultTransport
	http.DefaultTransport = transport
	a, err := New(config.Config{
		LLM: config.LLM{
			Endpoint: "https://api.openai.com/v1", APIKey: "private-model-key", Model: "model",
			ContextWindow: 4096, MaxOutputTokens: 1024,
		},
		Search: config.Search{TavilyAPIKey: "private-search-key"},
	}, sessions, sandbox{}, new(outbox), slog.New(slog.DiscardHandler))
	http.DefaultTransport = old
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.Run(t.Context(), Turn{ChatID: "private-chat", ID: "first", Text: "Find the Go release"})
	if err != nil || got != "done" || modelCalls != 2 || searchCalls != 1 {
		t.Fatalf("search loop: %q, %v, model=%d search=%d", got, err, modelCalls, searchCalls)
	}
	messages := history(t, a, "private-chat")
	if len(messages) != 4 || len(messages[2].ToolResults) != 1 ||
		!strings.Contains(messages[2].ToolResults[0].Output, "https://go.dev/dl/") {
		t.Fatal("search result was not journaled")
	}
}

type imageWorkspace struct{ sandbox }

func (s *imageWorkspace) Upload(_ context.Context, chat, path string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
	defer src.Close()
	if chat != "private-chat" || path != "chart.jpg" {
		return nil, errors.New("unexpected upload")
	}
	data, err := io.ReadAll(src)
	s.photo = data
	return &protocol.FileUploadResponse{Path: "chats/" + chat + "/" + path, Bytes: int64(len(data))}, err
}

func TestGenerateAndSendImage(t *testing.T) {
	sessions, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	var photo bytes.Buffer
	if err := jpeg.Encode(&photo, image.NewGray(image.Rect(0, 0, 3, 2)), nil); err != nil {
		t.Fatal(err)
	}
	encoded := base64.StdEncoding.EncodeToString(photo.Bytes())
	modelCalls, imageCalls := 0, 0
	transport := agentHTTP(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		wire, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var body string
		switch req.URL.Host {
		case "art.openai.azure.com":
			imageCalls++
			if req.Method != http.MethodPost || req.URL.RequestURI() != "/openai/v1/images/generations?api-version=preview" ||
				req.Header.Get("api-key") != "private-image-key" || req.Header.Get("Authorization") != "" {
				t.Error("wrong generation endpoint or credentials")
			}
			var args map[string]any
			if json.Unmarshal(wire, &args) != nil || len(args) != 6 || args["model"] != "illustrator" ||
				args["prompt"] != "draw a chart" || args["n"] != float64(1) || args["size"] != "1024x1024" ||
				args["quality"] != "high" || args["output_format"] != "jpeg" {
				t.Error("wrong generation parameters")
			}
			body = `{"data":[{"b64_json":"` + encoded + `"}]}`
		case "api.openai.com":
			modelCalls++
			if req.Header.Get("Authorization") != "Bearer private-model-key" || req.Header.Get("api-key") != "" ||
				bytes.Contains(wire, []byte("private-")) || bytes.Contains(wire, []byte(encoded)) ||
				!bytes.Contains(wire, []byte(`"name":"generate_image"`)) {
				t.Error("model tool definition or credential isolation failed")
			}
			switch modelCalls {
			case 1:
				body = `{"status":"completed","usage":{"input_tokens":900,"output_tokens":30},"output":[
					{"type":"function_call","call_id":"create","name":"generate_image","arguments":"{\"prompt\":\"draw a chart\",\"output_path\":\"chart.jpg\"}"}]}`
			case 2:
				if !bytes.Contains(wire, []byte(`\"path\":\"chart.jpg\"`)) {
					t.Error("workspace path did not reach the next model step")
				}
				body = `{"status":"completed","usage":{"input_tokens":1000,"output_tokens":30},"output":[
					{"type":"function_call","call_id":"send","name":"send_file","arguments":"{\"path\":\"chart.jpg\"}"}]}`
			default:
				body = finished
			}
		default:
			return nil, errors.New("unexpected endpoint")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	var sender outbox
	old := http.DefaultTransport
	http.DefaultTransport = transport
	a, err := New(config.Config{
		LLM: config.LLM{
			Endpoint: "https://api.openai.com/v1", APIKey: "private-model-key", Model: "model",
			ContextWindow: 4096, MaxOutputTokens: 1024,
		},
		ImageGen: &config.ImageGen{Endpoint: "https://art.openai.azure.com/openai/v1", APIKey: "private-image-key", Deployment: "illustrator"},
	}, sessions, &imageWorkspace{}, &sender, slog.New(slog.DiscardHandler))
	http.DefaultTransport = old
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.Run(t.Context(), Turn{ChatID: "private-chat", ID: "first", Text: "Draw and send a chart"})
	if err != nil || modelCalls != 3 || imageCalls != 1 || !slices.Equal(sender.sent, []string{"private-chat:chart.jpg:" + photo.String()}) {
		t.Fatalf("generation or delivery failed: %v, model=%d images=%d sends=%d", err, modelCalls, imageCalls, len(sender.sent))
	}
}

func TestDeliveryBeforeResultPersistence(t *testing.T) {
	dir := t.TempDir()
	var sender outbox
	a := openAgent(t, dir, sandbox{}, &sender, func(context.Context, []byte) (string, error) {
		return `{"status":"completed","usage":{"input_tokens":900,"output_tokens":20},"output":[
			{"type":"function_call","call_id":"reply","name":"send_message","arguments":"{\"text\":\"Hello\"}"}]}`, nil
	})
	sender.afterMessage = a.sessions.Close
	if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "first", Text: "hi"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected result write to fail: %v", err)
	}

	sender.afterMessage = nil
	a = openAgent(t, dir, sandbox{}, &sender, func(_ context.Context, wire []byte) (string, error) {
		if !bytes.Contains(wire, []byte(`"call_id":"reply"`)) || !bytes.Contains(wire, []byte("tool execution interrupted")) {
			t.Error("missing interrupted delivery in replay")
		}
		return finished, nil
	})
	if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "first", Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sender.sent, []string{"chat:Hello"}) {
		t.Fatalf("expected exactly one delivery: %v", sender.sent)
	}
	messages := history(t, a, "chat")
	if len(messages) != 4 || messages[0].Role != "user" || messages[2].Role != "tool" || messages[3].Text != "done" {
		t.Fatalf("duplicated resumed user or lost recovered results: %+v", messages)
	}
}

func TestResumeSavedTurn(t *testing.T) {
	for _, test := range []struct {
		name      string
		completed bool
		requests  int
	}{
		{name: "saved user", requests: 1},
		{name: "saved final response", completed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			requests := 0
			provider := func(_ context.Context, wire []byte) (string, error) {
				requests++
				if !bytes.Contains(wire, []byte("saved input")) || bytes.Contains(wire, []byte("replacement input")) {
					t.Error("changed saved input on resume")
				}
				return finished, nil
			}
			a := openAgent(t, dir, sandbox{}, new(outbox), provider)
			if _, err := a.sessions.Append("chat", store.Message{Role: "user", TurnID: "first", Text: "saved input"}); err != nil {
				t.Fatal(err)
			}
			if test.completed {
				if _, err := a.sessions.Append("chat", store.Message{Role: "assistant", Model: "model", TurnID: "first", Text: "done"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.sessions.Close(); err != nil {
				t.Fatal(err)
			}
			a = openAgent(t, dir, sandbox{}, new(outbox), provider)
			got, err := a.RunQueued(t.Context(), "chat", "first", func(context.Context) (Turn, error) {
				t.Fatal("prepared input again on resume")
				return Turn{}, nil
			})
			if err != nil || got != "done" || requests != test.requests || len(history(t, a, "chat")) != 2 {
				t.Fatalf("resume: %q, %v, requests=%d", got, err, requests)
			}
		})
	}
}

func TestResumeAfterSavedDeliveryResult(t *testing.T) {
	dir := t.TempDir()
	var sender outbox
	requests := 0
	provider := func(_ context.Context, wire []byte) (string, error) {
		requests++
		switch requests {
		case 1:
			return `{"status":"completed","usage":{"input_tokens":900,"output_tokens":20},"output":[
				{"type":"function_call","call_id":"reply","name":"send_message","arguments":"{\"text\":\"Hello\"}"}]}`, nil
		case 2:
			return "", errors.New("connection lost")
		}
		var request struct {
			Input []struct {
				Type   string `json:"type"`
				Output string `json:"output"`
			} `json:"input"`
		}
		if err := json.Unmarshal(wire, &request); err != nil {
			t.Fatal(err)
		}
		if len(request.Input) != 3 || request.Input[2].Type != "function_call_output" ||
			!strings.Contains(request.Input[2].Output, `"sent":true`) {
			t.Error("lost the saved delivery result")
		}
		return finished, nil
	}
	a := openAgent(t, dir, sandbox{}, &sender, provider)
	turn := Turn{ChatID: "chat", ID: "first", Text: "hi"}
	if _, err := a.Run(t.Context(), turn); err == nil {
		t.Fatal("expected interrupted model request")
	}
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	a = openAgent(t, dir, sandbox{}, &sender, provider)
	if got, err := a.Run(t.Context(), turn); err != nil || got != "done" {
		t.Fatalf("resume: %q, %v", got, err)
	}
	if requests != 3 || !slices.Equal(sender.sent, []string{"chat:Hello"}) || len(history(t, a, "chat")) != 4 {
		t.Fatalf("retried a delivery or duplicated user input: requests=%d sent=%v", requests, sender.sent)
	}
}

func TestChatFIFOAndStop(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		var starts []string
		a := openAgent(t, dir, sandbox{}, new(outbox), func(ctx context.Context, data []byte) (string, error) {
			var req struct {
				Input []struct {
					Content []struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"input"`
			}
			if err := json.Unmarshal(data, &req); err != nil {
				return "", err
			}
			text := req.Input[len(req.Input)-1].Content[0].Text
			starts = append(starts, text)
			if text == "hold" {
				<-ctx.Done()
				return "", ctx.Err()
			}
			return finished, nil
		})
		start := func(ctx context.Context, chat, text string) <-chan error {
			result := make(chan error, 1)
			go func() {
				_, err := a.Run(ctx, Turn{ChatID: chat, ID: text, Text: text})
				result <- err
			}()
			synctest.Wait()
			return result
		}
		ctx := t.Context()
		for _, text := range []string{"hold", "second", "last"} {
			work, err := a.sessions.Enqueue(store.Intake{
				ThreadRootID: "chat", MessageID: text, ChatID: "oc_chat", SenderOpenID: "user",
				MessageType: "text", RawContent: text,
			})
			if err != nil || (work != nil) != (text == "hold") {
				t.Fatalf("unexpected worker selection: %+v, %v", work, err)
			}
		}
		first := start(ctx, "chat", "hold")
		if err := <-start(ctx, "chat", "overlap"); err == nil {
			t.Fatal("ran two workers in one chat")
		}
		if err := <-start(ctx, "other", "other"); err != nil || !slices.Equal(starts, []string{"hold", "other"}) {
			t.Fatalf("independent chat: %v, %v", starts, err)
		}
		if a.Stop("other") || !a.Stop("chat") || !errors.Is(<-first, context.Canceled) {
			t.Fatal("stop did not cancel the active model call")
		}
		work, err := a.sessions.Finish("chat", "hold")
		for work != nil {
			if err := <-start(ctx, work.ThreadRootID, work.MessageID); err != nil {
				t.Fatal(err)
			}
			work, err = a.sessions.Finish(work.ThreadRootID, work.MessageID)
		}
		if err != nil || a.Stop("chat") || !slices.Equal(starts, []string{"hold", "other", "second", "last"}) {
			t.Fatalf("wrong queue order: %v, %v", starts, err)
		}
		if len(history(t, a, "chat")) != 5 || len(history(t, a, "other")) != 2 {
			t.Fatal("mixed chats or journaled an overlapping turn")
		}
	})
}

func TestRejectUnmatchableStepBeforeExecuting(t *testing.T) {
	for _, id := range []string{"one", ""} {
		a := openAgent(t, t.TempDir(), sandbox{
			exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
				t.Error("executed part of an invalid step")
				return nil, errors.New("unexpected exec")
			},
		}, new(outbox), func(context.Context, []byte) (string, error) {
			return strings.Replace(mixed, `"call_id":"image"`, `"call_id":"`+id+`"`, 1), nil
		})
		if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "run"}); err == nil || len(history(t, a, "chat")) != 1 {
			t.Fatal("accepted a step with duplicate or missing call IDs")
		}
	}
}

func TestStopDuringToolCommitsReply(t *testing.T) {
	var a *Agent
	sb := sandbox{exec: func(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
		if !a.Stop(req.ChatID) || ctx.Err() == nil {
			t.Error("stop did not reach the running command")
		}
		return nil, ctx.Err()
	}}
	a = openAgent(t, t.TempDir(), sb, new(outbox), func(context.Context, []byte) (string, error) {
		return mixed, nil
	})
	if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "run"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop: %v", err)
	}
	got := history(t, a, "chat")
	if len(got) != 3 || got[2].Role != "tool" || len(got[2].ToolResults) != 2 ||
		got[2].ToolResults[1].CallID != "one" || !strings.Contains(got[2].ToolResults[1].Output, "context canceled") {
		t.Fatalf("unclosed canceled round: %+v", got)
	}
}

func TestPartialAnswerAndProviderFailure(t *testing.T) {
	calls := 0
	a := openAgent(t, t.TempDir(), sandbox{}, new(outbox), func(_ context.Context, wire []byte) (string, error) {
		calls++
		if calls == 1 {
			return `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},
				"usage":{"input_tokens":960,"output_tokens":1024},"output":[
				{"type":"message","role":"assistant","content":[{"type":"output_text","text":"so far"}]},
				{"type":"function_call","call_id":"a","name":"shell","arguments":"private-truncated"}]}`, nil
		}
		if !bytes.Contains(wire, []byte(`"role":"assistant"`)) || !bytes.Contains(wire, []byte(`"content":"so far"`)) || bytes.Contains(wire, []byte("private-truncated")) {
			t.Error("lost partial text or replayed an incomplete call")
		}
		return `{"status":"failed","error":{"code":"context_length_exceeded","message":"private-body"}}`, nil
	})
	got, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "go"})
	if got != "so far" || !errors.Is(err, llm.ErrOutputLimit) {
		t.Fatalf("partial response: %q, %v", got, err)
	}
	got, err = a.Run(t.Context(), Turn{ChatID: "chat", ID: "t2", Text: "continue"})
	if got != "" || !errors.Is(err, llm.ErrContextLength) || calls != 2 || len(history(t, a, "chat")) != 3 {
		t.Fatalf("unexpected retry or error: %d, %q, %v", calls, got, err)
	}
}

func TestTurnPersistenceBarriers(t *testing.T) {
	var a *Agent
	a = openAgent(t, t.TempDir(), sandbox{}, new(outbox), func(context.Context, []byte) (string, error) {
		if got := history(t, a, "chat"); len(got) != 1 || got[0].Text != "run" {
			t.Fatal("user message not committed before request")
		}
		return command, a.sessions.Close()
	})
	for _, invalid := range []Turn{
		{ChatID: "chat", ID: "empty"},
		{ChatID: "chat", ID: "missing", MediaRefs: []string{"0000000000000000.jpeg"}},
		{ChatID: "chat", ID: "large", Text: strings.Repeat("x", 4*4096)},
	} {
		if _, err := a.Run(t.Context(), invalid); err == nil {
			t.Fatal("accepted unusable input")
		}
	}
	if _, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "run"}); !errors.Is(err, os.ErrClosed) || !errors.Is(err, store.ErrPersistence) {
		t.Fatalf("should not run a command without a durable assistant step: %v", err)
	}
}

func TestToolResultWriteFailure(t *testing.T) {
	var a *Agent
	sb := sandbox{exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
		return &protocol.ExecResponse{ExitCode: new(int)}, a.sessions.Close()
	}}
	a = openAgent(t, t.TempDir(), sb, new(outbox), func(context.Context, []byte) (string, error) {
		return command, nil
	})
	_, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "run"})
	if !errors.Is(err, os.ErrClosed) || !errors.Is(err, store.ErrPersistence) || !strings.Contains(err.Error(), "tools may have run") {
		t.Fatalf("missing warning about possible tool effects: %v", err)
	}
}

func TestReplayFailureIsPersistenceError(t *testing.T) {
	a := openAgent(t, t.TempDir(), sandbox{}, new(outbox), func(context.Context, []byte) (string, error) {
		t.Fatal("requested a model response without reading the journal")
		return "", nil
	})
	if err := a.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "hello"})
	if !errors.Is(err, store.ErrPersistence) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("lost journal replay failure: %v", err)
	}
}

func TestFrozenImageReadFailureIsPersistenceError(t *testing.T) {
	for _, test := range []struct {
		name       string
		afterTools bool
		requests   int
	}{{"before model", false, 0}, {"after tools", true, 1}} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			var source bytes.Buffer
			if err := jpeg.Encode(&source, image.NewGray(image.Rect(0, 0, 2, 2)), nil); err != nil {
				t.Fatal(err)
			}
			var path string
			sb := sandbox{exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
				return &protocol.ExecResponse{ExitCode: new(int)}, os.Remove(path)
			}}
			requests := 0
			a := openAgent(t, dir, sb, new(outbox), func(context.Context, []byte) (string, error) {
				requests++
				return command, nil
			})
			frozen, err := a.sessions.FreezeImage(t.Context(), source.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			path = filepath.Join(dir, "media", frozen.Ref)
			if !test.afterTools {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			_, err = a.Run(t.Context(), Turn{ChatID: "chat", ID: "t1", Text: "hello", MediaRefs: []string{frozen.Ref}})
			if !errors.Is(err, store.ErrPersistence) || requests != test.requests {
				t.Fatalf("media read failure: %d requests, %v", requests, err)
			}
		})
	}
}
