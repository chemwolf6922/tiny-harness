//go:build linux

package tools

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

var _ Sandbox = (*sandboxclient.Client)(nil)

type stubSandbox struct {
	exec     func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error)
	input    func(context.Context, protocol.ExecInputRequest) (*protocol.ExecResponse, error)
	kill     func(context.Context, protocol.ExecKillRequest) (*protocol.ExecResponse, error)
	download func(context.Context, string, string, io.Writer) (int64, error)
}

func (s stubSandbox) Exec(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
	return s.exec(ctx, req)
}

func (s stubSandbox) ExecInput(ctx context.Context, req protocol.ExecInputRequest) (*protocol.ExecResponse, error) {
	return s.input(ctx, req)
}

func (s stubSandbox) ExecKill(ctx context.Context, req protocol.ExecKillRequest) (*protocol.ExecResponse, error) {
	return s.kill(ctx, req)
}

func (s stubSandbox) Download(ctx context.Context, chat, path string, dst io.Writer) (int64, error) {
	return s.download(ctx, chat, path, dst)
}

type stubSender struct {
	file    func(string) error
	message func(string) error
	chat    func(string) (string, error)
}

func (s stubSender) ChatName(_ context.Context, chatID string) (string, error) {
	return s.chat(chatID)
}

func TestListChats(t *testing.T) {
	dir := t.TempDir()
	r := registry(t, dir, stubSandbox{})
	run := func() string {
		t.Helper()
		reply, err := r.Run(t.Context(), "current", step(store.ToolCall{CallID: "list", Name: "list_chats", Arguments: `{}`}))
		if err != nil || len(reply.ToolResults) != 1 || len(reply.MediaRefs) != 0 {
			t.Fatalf("list chats: %+v, %v", reply, err)
		}
		return reply.ToolResults[0].Output
	}
	if output := run(); output != `{"chats":[]}` {
		t.Fatalf("empty list: %s", output)
	}
	for _, id := range []string{"z_group", "a_direct"} {
		if _, err := r.media.Append(id, store.Message{Role: "user", TurnID: "turn", Text: "private-history"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.media.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	r.media, err = store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.media.Close()
	var lookups []string
	r.sender = stubSender{chat: func(id string) (string, error) {
		lookups = append(lookups, id)
		if id == "z_group" {
			return "", errors.New("feishu: HTTP 403 (code 999)")
		}
		return "Finance \"reports\"\nnext", nil
	}}
	var got struct {
		Chats []chat `json:"chats"`
	}
	output := run()
	if err := json.Unmarshal([]byte(output), &got, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if len(lookups) != 2 || strings.Join(lookups, ",") != "a_direct,z_group" || len(got.Chats) != 2 ||
		got.Chats[0] != (chat{ChatID: "a_direct", Name: "Finance \"reports\"\nnext", Workspace: "/workspace/chats/a_direct"}) ||
		got.Chats[1] != (chat{ChatID: "z_group", Workspace: "/workspace/chats/z_group", Error: "feishu: HTTP 403 (code 999)"}) ||
		strings.Contains(output, "private-") {
		t.Fatalf("wrong chat discovery: %s, lookups=%v", output, lookups)
	}
	r.sender = stubSender{chat: func(string) (string, error) { return "renamed", nil }}
	if output := run(); !strings.Contains(output, `"name":"renamed"`) || strings.Contains(output, "Finance") {
		t.Fatalf("cached a stale title: %s", output)
	}
	if err := r.media.Close(); err != nil {
		t.Fatal(err)
	}
	if output := run(); !strings.Contains(output, `"error"`) || strings.Contains(output, `"chats"`) {
		t.Fatalf("masked storage failure: %s", output)
	}
}

func TestListChatsCancellationStopsLookups(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{})
	for _, id := range []string{"a", "b"} {
		if _, err := r.media.MarkCommand(id, "status"); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	r.sender = stubSender{chat: func(string) (string, error) {
		calls++
		cancel()
		return "", ctx.Err()
	}}
	reply, err := r.Run(ctx, "current", step(store.ToolCall{CallID: "list", Name: "list_chats", Arguments: `{}`}))
	if !errors.Is(err, context.Canceled) || calls != 1 || len(reply.ToolResults) != 1 ||
		!strings.Contains(reply.ToolResults[0].Output, `"error"`) {
		t.Fatalf("continued canceled discovery: %+v, %v, calls=%d", reply, err, calls)
	}
}

func (s stubSender) SendMessage(_ context.Context, _, text string) error {
	return s.message(text)
}

func (s stubSender) SendFile(_ context.Context, _, path string, _ []byte) error {
	return s.file(path)
}

func registry(t *testing.T, dir string, sandbox Sandbox) *Registry {
	t.Helper()
	media, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { media.Close() })
	r, err := New(config.Search{}, sandbox, stubSender{}, media)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func step(calls ...store.ToolCall) store.Message {
	return store.Message{TurnID: "turn", Role: "assistant", Model: "test", ToolCalls: calls}
}

func photo(t *testing.T, width int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, image.NewGray(image.Rect(0, 0, width, 2)), nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestMixedToolStep(t *testing.T) {
	dir := t.TempDir()
	images := map[string][]byte{"inbox/a.jpg": photo(t, 3), "outbox/b.jpg": photo(t, 5)}
	want := protocol.ExecRequest{
		ChatID: "chat", Cmd: "run", Cwd: "outbox", TTY: true,
		Rows: 40, Cols: 100, YieldMs: 90000, TimeoutSec: 7200,
	}
	exit := 42
	r := registry(t, dir, stubSandbox{
		exec: func(_ context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
			want.CallID = req.CallID
			if req != want || req.CallID == "b" || protocol.ValidateCallID(req.CallID) != nil {
				t.Errorf("wrong exec request: %+v", req)
			}
			return &protocol.ExecResponse{ExitCode: &exit, Stdout: "preview", Stderr: "failed", Truncated: true, SpoolPath: ".tmp/tool_b.txt"}, nil
		},
		download: func(_ context.Context, chat, path string, dst io.Writer) (int64, error) {
			if chat != "chat" || images[path] == nil {
				t.Error("wrong download request")
			}
			return io.Copy(dst, bytes.NewReader(images[path]))
		},
	})
	assistant := step(
		store.ToolCall{CallID: "a", Name: "view_image", Arguments: `{"path":"inbox/a.jpg"}`},
		store.ToolCall{CallID: "b", Name: "shell", Arguments: `{"cmd":"run","cwd":"outbox","tty":true,"rows":40,"cols":100,"yield_ms":90000,"timeout_sec":7200}`},
		store.ToolCall{CallID: "c", Name: "view_image", Arguments: `{"path":"outbox/b.jpg"}`},
	)
	reply, err := r.Run(t.Context(), "chat", assistant)
	if err != nil || reply.Role != "tool" || reply.TurnID != assistant.TurnID || len(reply.ToolResults) != 3 || len(reply.MediaRefs) != 2 {
		t.Fatalf("incomplete reply: %+v, %v", reply, err)
	}
	for i, call := range assistant.ToolCalls {
		if reply.ToolResults[i].CallID != call.CallID {
			t.Fatal("tool results out of order")
		}
	}
	var shell protocol.ExecResponse
	if json.Unmarshal([]byte(reply.ToolResults[1].Output), &shell) != nil || shell.ExitCode == nil || *shell.ExitCode != 42 ||
		shell.Stdout != "preview" || shell.Stderr != "failed" || !shell.Truncated || shell.SpoolPath != ".tmp/tool_b.txt" {
		t.Fatalf("lost shell output: %+v", shell)
	}
	for _, msg := range []store.Message{assistant, reply} {
		if _, err := r.media.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.media.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var replay store.Message
	err = reopened.Replay("chat", func(rec store.Record) error {
		replay = rec.Message
		return nil
	})
	if err != nil || replay.Role != "tool" || len(replay.ToolResults) != 3 || len(replay.MediaRefs) != 2 {
		t.Fatalf("missing tool step on replay: %v", err)
	}
	for i, path := range []string{"inbox/a.jpg", "outbox/b.jpg"} {
		var meta struct {
			Path string `json:"path"`
			store.FrozenImage
		}
		err := json.Unmarshal([]byte(replay.ToolResults[i*2].Output), &meta, json.RejectUnknownMembers(true))
		if err != nil || meta.Path != path || meta.Width != 3+i*2 || meta.Height != 2 || meta.Bytes != len(images[path]) || meta.Ref != replay.MediaRefs[i] {
			t.Fatalf("wrong image metadata: %+v, %v", meta, err)
		}
		data, err := reopened.ReadMedia(meta.Ref)
		if err != nil || !bytes.Equal(data, images[path]) {
			t.Fatalf("missing or changed frozen image: %v", err)
		}
	}
}

func TestOpaqueShellCallID(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{
		exec: func(_ context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
			if err := protocol.ValidateCallID(req.CallID); err != nil {
				return nil, err
			}
			return &protocol.ExecResponse{ExitCode: new(int)}, nil
		},
	})
	call := store.ToolCall{CallID: strings.Repeat("a", 65), Name: "shell", Arguments: `{"cmd":"pwd"}`}
	reply, err := r.Run(t.Context(), "chat", step(call))
	if err != nil || len(reply.ToolResults) != 1 || reply.ToolResults[0].CallID != call.CallID ||
		!strings.Contains(reply.ToolResults[0].Output, `"exit_code":0`) {
		t.Fatalf("opaque call ID prevented execution or changed on replay: %+v, %v", reply, err)
	}
}

func TestViewImageAdmissionBeforeDownload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	data := photo(t, 3)
	r := registry(t, t.TempDir(), stubSandbox{
		download: func(ctx context.Context, chat, _ string, dst io.Writer) (int64, error) {
			if chat != "chat" {
				t.Error("started a third download while both slots were occupied")
				return 0, errors.New("unexpected download")
			}
			started <- struct{}{}
			select {
			case <-release:
				return io.Copy(dst, bytes.NewReader(data))
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		},
	})
	call := store.ToolCall{CallID: "a", Name: "view_image", Arguments: `{"path":"a.jpg"}`}
	done := make(chan store.Message, 1)
	go func() {
		reply, err := r.Run(ctx, "chat", step(call, store.ToolCall{CallID: "b", Name: "view_image", Arguments: `{"path":"b.jpg"}`}))
		if err != nil {
			t.Error(err)
		}
		done <- reply
	}()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("two image downloads did not start")
		}
	}
	wait, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	_, err := r.Run(wait, "other", step(call))
	close(release)
	reply := <-done
	if !errors.Is(err, context.DeadlineExceeded) || len(reply.MediaRefs) != 2 {
		t.Fatalf("admission failed to cancel the waiting call or complete the admitted calls: %v", err)
	}
}

func TestSessionOperations(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var wrote, polled, killed bool
		r := registry(t, dir, stubSandbox{
			input: func(_ context.Context, req protocol.ExecInputRequest) (*protocol.ExecResponse, error) {
				switch req {
				case protocol.ExecInputRequest{ChatID: "chat", SessionID: "one", Input: "line\n", CloseStdin: true, YieldMs: 500}:
					wrote = true
					<-release
				case protocol.ExecInputRequest{ChatID: "chat", SessionID: "two"}:
					polled = true
				default:
					t.Errorf("wrong input request: %+v", req)
				}
				return &protocol.ExecResponse{SessionID: req.SessionID, Running: true}, nil
			},
			kill: func(_ context.Context, req protocol.ExecKillRequest) (*protocol.ExecResponse, error) {
				if req.ChatID != "chat" || req.SessionID != "one" {
					t.Errorf("wrong kill request: %+v", req)
				}
				killed = true
				return &protocol.ExecResponse{ExitCode: new(int)}, nil
			},
		})
		assistant := step(
			store.ToolCall{CallID: "a", Name: "shell_input", Arguments: `{"session_id":"one","input":"line\n","close_stdin":true,"yield_ms":500}`},
			store.ToolCall{CallID: "b", Name: "shell_kill", Arguments: `{"session_id":"one"}`},
			store.ToolCall{CallID: "c", Name: "shell_input", Arguments: `{"session_id":"two"}`},
		)
		var reply store.Message
		var err error
		go func() { reply, err = r.Run(t.Context(), "chat", assistant) }()
		synctest.Wait()
		if !wrote || !polled || killed {
			t.Error("independent poll should finish while kill waits for input")
		}
		close(release)
		synctest.Wait()
		if err != nil || !killed || len(reply.ToolResults) != 3 ||
			!strings.Contains(reply.ToolResults[0].Output, `"session_id":"one"`) ||
			!strings.Contains(reply.ToolResults[1].Output, `"exit_code":0`) ||
			!strings.Contains(reply.ToolResults[2].Output, `"session_id":"two"`) {
			t.Fatalf("wrong session results: %+v, %v", reply, err)
		}
	})
}

func TestModelArgumentBoundary(t *testing.T) {
	cfg := config.LLM{Endpoint: "https://api.openai.com/v1", Model: "test", APIKey: "fixture", ContextWindow: 4096, MaxOutputTokens: 1024}
	definitions := Definitions(config.Search{TavilyAPIKey: "fixture"})
	if _, err := llm.NewOpenAI(cfg, "", definitions, nil, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	for i, def := range definitions {
		if def.Name == "" || i > 0 && def.Name <= definitions[i-1].Name {
			t.Fatal("function definitions must have distinct names in stable order")
		}
		var schema struct {
			Properties map[string]jsontext.Value `json:"properties"`
			Additional *bool                     `json:"additionalProperties"`
		}
		if json.Unmarshal(def.Parameters, &schema) != nil || schema.Additional == nil || *schema.Additional {
			t.Fatalf("open argument schema for %s", def.Name)
		}
		for _, key := range []string{"chat_id", "call_id", "max_inline_chars", "max_spool_bytes"} {
			if schema.Properties[key] != nil {
				t.Errorf("%s exposes %s", def.Name, key)
			}
		}
	}
	r := registry(t, t.TempDir(), stubSandbox{})
	calls := []store.ToolCall{
		{Name: "list_chats", Arguments: `{"chat_id":"other"}`},
		{Name: "list_chats", Arguments: `null`},
		{Name: "list_chats", Arguments: `[]`},
		{Name: "list_chats", Arguments: `{}{}`},
		{Name: "send_message", Arguments: `{"text":"hello","chat_id":"other"}`},
		{Name: "send_message", Arguments: `{"is_progress":true}`},
		{Name: "send_message", Arguments: `{"text":"hello","is_progress":null}`},
		{Name: "send_file", Arguments: `{"path":"report","chat_id":"other"}`},
		{Name: "send_file", Arguments: `{"caption":"no path"}`},
		{Name: "send_file", Arguments: `{"path":"report","caption":42}`},
		{Name: "shell", Arguments: `{"cmd":"run","chat_id":"other"}`},
		{Name: "shell", Arguments: `{"cmd":"run","call_id":"other"}`},
		{Name: "shell", Arguments: `{"cmd":"run","max_spool_bytes":123}`},
		{Name: "shell", Arguments: `{"cmd":"run","cmd":"private"}`},
		{Name: "shell", Arguments: `{"cmd":"run","timeout_sec":null}`},
		{Name: "shell", Arguments: `{"cmd":"run","yield_ms":-1}`},
		{Name: "shell", Arguments: `{"cmd":" "}`},
		{Name: "shell_input", Arguments: `{"session_id":"sess","input":42}`},
		{Name: "shell_input", Arguments: `{"session_id":"sess","max_inline_chars":1}`},
		{Name: "shell_kill", Arguments: `{"session_id":"!"}`},
		{Name: "view_image", Arguments: `{"path":"private"}{}`},
		{Name: "view_image", Arguments: `{}`},
		{Name: "private", Arguments: `{}`},
	}
	for i := range calls {
		calls[i].CallID = strconv.Itoa(i)
	}
	reply, err := r.Run(t.Context(), "chat", step(calls...))
	if err != nil || len(reply.ToolResults) != len(calls) || len(reply.MediaRefs) != 0 {
		t.Fatalf("invalid arguments lost sibling results: %v", err)
	}
	for _, result := range reply.ToolResults {
		checkFailure(t, result)
	}
}

func checkFailure(t *testing.T, result store.ToolResult) {
	t.Helper()
	var msg struct {
		Error string `json:"error"`
	}
	if json.Unmarshal([]byte(result.Output), &msg, json.RejectUnknownMembers(true)) != nil || msg.Error == "" || strings.Contains(result.Output, "private") {
		t.Fatalf("missing or unsafe failure for %s", result.CallID)
	}
}

func TestFailedTools(t *testing.T) {
	dir := t.TempDir()
	data := photo(t, 3)
	r := registry(t, dir, stubSandbox{
		exec: func(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error) {
			return nil, fmt.Errorf("private: %w", &sandboxclient.HTTPError{StatusCode: 403})
		},
		download: func(_ context.Context, _, path string, dst io.Writer) (int64, error) {
			if path == "broken" {
				return io.Copy(dst, strings.NewReader("private: not an image"))
			}
			n, _ := dst.Write(data)
			return int64(n), errors.New("private: interrupted download")
		},
	})
	reply, err := r.Run(t.Context(), "chat", step(
		store.ToolCall{CallID: "a", Name: "shell", Arguments: `{"cmd":"run"}`},
		store.ToolCall{CallID: "b", Name: "view_image", Arguments: `{"path":"broken"}`},
		store.ToolCall{CallID: "c", Name: "view_image", Arguments: `{"path":"private"}`},
		store.ToolCall{CallID: "d", Name: "send_file", Arguments: `{"path":"private","caption":"not sent"}`},
	))
	if err != nil || len(reply.ToolResults) != 4 || len(reply.MediaRefs) != 0 || !strings.Contains(reply.ToolResults[0].Output, "403") {
		t.Fatalf("expected per-call errors and a sanitized HTTP status: %v", err)
	}
	for _, result := range reply.ToolResults {
		checkFailure(t, result)
	}
	if files, err := os.ReadDir(filepath.Join(dir, "media")); err != nil || len(files) != 0 {
		t.Fatalf("failed download published media: %v", err)
	}
}

func TestFileAndCaptionFailures(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{
		download: func(_ context.Context, _, _ string, dst io.Writer) (int64, error) {
			return io.Copy(dst, strings.NewReader("data"))
		},
	})
	var files, captions int
	r.sender = stubSender{
		file: func(path string) error {
			files++
			if path == "rejected" {
				return errors.New("file rejected")
			}
			return nil
		},
		message: func(text string) error {
			captions++
			if text != "second" {
				t.Errorf("sent caption for a failed file: %s", text)
			}
			return errors.New("message delivery unconfirmed")
		},
	}
	reply, err := r.Run(t.Context(), "chat", step(
		store.ToolCall{CallID: "a", Name: "send_file", Arguments: `{"path":"rejected","caption":"first"}`},
		store.ToolCall{CallID: "b", Name: "send_file", Arguments: `{"path":"accepted","caption":"second"}`},
	))
	if err != nil || files != 2 || captions != 1 || len(reply.ToolResults) != 2 ||
		!strings.Contains(reply.ToolResults[0].Output, "file rejected") ||
		!strings.Contains(reply.ToolResults[1].Output, "file sent; caption: message delivery unconfirmed") {
		t.Fatalf("ambiguous file delivery: %+v, %v, files=%d captions=%d", reply, err, files, captions)
	}
}

func TestCancelClosesOutstandingCalls(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	r := registry(t, t.TempDir(), stubSandbox{
		input: func(ctx context.Context, _ protocol.ExecInputRequest) (*protocol.ExecResponse, error) {
			cancel(errors.New("private cause"))
			return nil, ctx.Err()
		},
	})
	reply, err := r.Run(ctx, "chat", step(
		store.ToolCall{CallID: "a", Name: "shell_input", Arguments: `{"session_id":"one"}`},
		store.ToolCall{CallID: "b", Name: "shell_kill", Arguments: `{"session_id":"one"}`},
	))
	if !errors.Is(err, context.Canceled) || len(reply.ToolResults) != 2 {
		t.Fatalf("cancellation left orphaned calls: %v", err)
	}
	for _, result := range reply.ToolResults {
		checkFailure(t, result)
	}
}
