//go:build linux

package feishu

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type runTurn func(context.Context, agent.Turn) (string, error)

func (f runTurn) RunQueued(ctx context.Context, chatID, turnID string, prepare func(context.Context) (agent.Turn, error)) (string, error) {
	turn, err := prepare(ctx)
	if err != nil {
		return "", err
	}
	if turn.ChatID != chatID || turn.ID != turnID {
		panic("wrong queued turn")
	}
	return f(ctx, turn)
}

func (runTurn) Status(context.Context, string) (string, error) {
	panic("unexpected status command")
}

func (runTurn) Compact(context.Context, string) (string, error) {
	panic("unexpected compact command")
}

type compactingRunner struct {
	Runner
	compact func(context.Context, string) (string, error)
}

func (r compactingRunner) Compact(ctx context.Context, chatID string) (string, error) {
	return r.compact(ctx, chatID)
}

func TestCompactCommandMatchingAndGroupAdmission(t *testing.T) {
	for _, test := range []struct {
		text                  string
		group, mention        bool
		wantWork, wantCompact bool
	}{
		{text: "/compact", wantWork: true, wantCompact: true},
		{text: "@_user_1 /compact", group: true, mention: true},
		{text: "/compact", group: true},
		{text: "/compact now", wantWork: true},
		{text: "please /compact", wantWork: true},
	} {
		t.Run(test.text, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			event := strings.Replace(string(textEvent("command")), "hello", test.text, 1)
			if test.group {
				event = strings.Replace(event, `"p2p"`, `"group"`, 1)
			}
			if test.mention {
				event = strings.Replace(event, `"message_type":"text"`,
					`"mentions":[{"key":"@_user_1","id":{"open_id":"ou_bot"},"name":"bot"}],"message_type":"text"`, 1)
			}
			work, err := receive(r, t.Context(), event)
			if err != nil || (work != nil) != test.wantWork {
				t.Fatalf("admission: %+v, %v", work, err)
			}
			if work == nil {
				return
			}
			ran, compacted := false, false
			// Cancel after matching to avoid sending a command response.
			runner := compactingRunner{
				Runner: runTurn(func(context.Context, agent.Turn) (string, error) {
					ran = true
					return "", nil
				}),
				compact: func(_ context.Context, chatID string) (string, error) {
					compacted = true
					r.stopTarget(chatID)()
					return "", context.Canceled
				},
			}
			if err := r.Work(t.Context(), *work, runner); err != nil || compacted != test.wantCompact || ran == test.wantCompact {
				t.Fatalf("matching: ran=%t compacted=%t, %v", ran, compacted, err)
			}
		})
	}
}

func TestCompactCommandFIFORecoveryAndDeduplication(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	enqueueText(t, r, "chat", "first", `{"text":"one"}`)
	event := strings.Replace(string(threadEvent("compact", "chat")), "hello", " /compact ", 1)
	for range 2 {
		if work, err := receive(r, t.Context(), event); err != nil || work != nil {
			t.Fatalf("compact bypassed busy FIFO: %+v, %v", work, err)
		}
	}
	enqueueText(t, r, "chat", "last", `{"text":"two"}`)
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	var events []string
	original := r.api.transport
	r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Path, "/messages/compact/reactions") {
			t.Fatal("added a reaction to a slash command")
		}
		if req.URL.Path != "/open-apis/im/v1/messages/chat/reply" {
			return original.RoundTrip(req)
		}
		body, err := io.ReadAll(req.Body)
		if err != nil || cardText(t, body) != "Context compacted." {
			t.Fatalf("wrong command response: %s, %v", body, err)
		}
		deadline, ok := req.Context().Deadline()
		if !ok || time.Until(deadline) > 10*time.Second {
			t.Fatal("unbounded command response")
		}
		events = append(events, "send")
		return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"sent"}}`)), nil
	})
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 {
		t.Fatalf("lost FIFO on restart: %+v, %v", ready, err)
	}
	runner := compactingRunner{
		Runner: runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
			if turn.ID == "compact" || strings.Contains(turn.Text, "/compact") {
				t.Fatal("command entered model history")
			}
			events = append(events, turn.ID)
			return "", nil
		}),
		compact: func(ctx context.Context, chatID string) (string, error) {
			if chatID != "chat" || ctx.Err() != nil {
				t.Fatal("wrong compaction context")
			}
			events = append(events, "compact")
			return "Context compacted.", nil
		},
	}
	if err := r.Work(t.Context(), ready[0], runner); err != nil ||
		!reflect.DeepEqual(events, []string{"first", "compact", "send", "last"}) {
		t.Fatalf("compact FIFO: %v, %v", events, err)
	}
	if work, err := receive(r, t.Context(), event); err != nil || work != nil {
		t.Fatalf("completed command not deduplicated: %+v, %v", work, err)
	}
}

func TestCompactCommandFailures(t *testing.T) {
	for _, mode := range []string{"provider", "send", "persistence", "stop"} {
		t.Run(mode, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			first := enqueueText(t, r, "chat", "compact", `{"text":"/compact"}`)
			enqueueText(t, r, "chat", "last", `{"text":"later"}`)
			sends, later := 0, 0
			original := r.api.transport
			r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/open-apis/im/v1/messages/chat/reply" {
					return original.RoundTrip(req)
				}
				sends++
				var body struct {
					Content string `json:"content"`
				}
				if err := json.UnmarshalRead(req.Body, &body); err != nil || strings.Contains(body.Content, "upstream detail") {
					t.Fatalf("unsafe response: %+v, %v", body, err)
				}
				if mode == "provider" && !strings.Contains(body.Content, "Context compaction failed.") {
					t.Fatal("missing user-visible failure")
				}
				if mode == "send" {
					return response(503, strings.NewReader(`{"code":503,"msg":"upstream detail"}`)), nil
				}
				return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"sent"}}`)), nil
			})
			runner := compactingRunner{
				Runner: runTurn(func(context.Context, agent.Turn) (string, error) {
					later++
					return "", nil
				}),
				compact: func(ctx context.Context, chatID string) (string, error) {
					switch mode {
					case "provider":
						return "", errors.New("provider failed")
					case "persistence":
						return "", errors.Join(store.ErrPersistence, errors.New("write failed"))
					case "stop":
						r.stopTarget(chatID)()
						return "", ctx.Err()
					}
					return "Context compacted.", nil
				},
			}
			err := r.Work(t.Context(), *first, runner)
			ready, readyErr := r.sessions.ReadyIntakes()
			if readyErr != nil {
				t.Fatal(readyErr)
			}
			if mode == "persistence" {
				if !errors.Is(err, store.ErrPersistence) || sends != 0 || later != 0 || len(ready) != 1 {
					t.Fatalf("lost persistence barrier: %v, sends=%d later=%d ready=%v", err, sends, later, ready)
				}
			} else {
				wantSends := 1
				if mode == "stop" {
					wantSends = 0
				}
				if err != nil || sends != wantSends || later != 1 || len(ready) != 0 {
					t.Fatalf("failure blocked FIFO or retried: %v, sends=%d later=%d ready=%v", err, sends, later, ready)
				}
			}
		})
	}
}

func enqueueText(t *testing.T, r *Receiver, rootID, id, content string) *store.Intake {
	t.Helper()
	work, err := r.sessions.Enqueue(store.Intake{
		ThreadRootID: rootID, MessageID: id, ChatID: "oc_chat", SenderOpenID: "user",
		MessageType: "text", RawContent: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	return work
}

func TestWorkerFIFOAfterFailures(t *testing.T) {
	r := receiver(t, t.TempDir())
	var logs bytes.Buffer
	r.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	first := enqueueText(t, r, "chat", "bad-content", `{`)
	for _, id := range []string{"bad-turn", "stopped", "last"} {
		if work := enqueueText(t, r, "chat", id, `{"text":"hello"}`); work != nil {
			t.Fatal("started a second worker")
		}
	}
	var ran []string
	err := r.Work(t.Context(), *first, runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
		ran = append(ran, turn.ID)
		if turn.Text != "hello" || turn.ChatID != "chat" {
			t.Fatalf("wrong prepared turn: %+v", turn)
		}
		switch turn.ID {
		case "bad-turn":
			return "", errors.New("llm: provider failed")
		case "stopped":
			return "", context.Canceled
		}
		return "private assistant text", nil
	}))
	if err != nil || !reflect.DeepEqual(ran, []string{"bad-turn", "stopped", "last"}) {
		t.Fatalf("FIFO: %v, %v", ran, err)
	}
	if strings.Count(logs.String(), `"msg":"feishu: turn failed"`) != 3 {
		t.Fatalf("missing failure diagnostics: %s", &logs)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 0 {
		t.Fatalf("failed turn blocked FIFO: %+v, %v", ready, err)
	}
	if work := enqueueText(t, r, "chat", "last", `{"text":"hello"}`); work != nil {
		t.Fatal("completed intake was not deduplicated")
	}
	if work := enqueueText(t, r, "chat", "new", `{"text":"hello"}`); work == nil {
		t.Fatal("lost the next worker wakeup")
	}
}

func TestWorkerShutdownAndIndependentThreads(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	first, err := receive(r, t.Context(), string(textEvent("first")))
	if err != nil || first == nil {
		t.Fatalf("start first thread: %+v, %v", first, err)
	}
	if next, err := receive(r, t.Context(), string(threadEvent("second", "first"))); err != nil || next != nil {
		t.Fatalf("follow-up bypassed first thread's queue: %+v, %v", next, err)
	}
	other, err := receive(r, t.Context(), string(textEvent("third")))
	if err != nil || other == nil {
		t.Fatalf("another topic blocked by first thread: %+v, %v", other, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.Work(ctx, *first, runTurn(func(ctx context.Context, _ agent.Turn) (string, error) {
			close(started)
			<-ctx.Done()
			return "", ctx.Err()
		}))
	}()
	<-started
	if err := r.Work(t.Context(), *other, runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
		if turn.ChatID != "third" {
			t.Fatal("mixed threads")
		}
		return "", nil
	})); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
		t.Fatalf("lost unfinished intake: %+v, %v", ready, err)
	}
	var ran []string
	if err := r.Work(t.Context(), ready[0], runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
		ran = append(ran, turn.ID)
		return "", nil
	})); err != nil || !reflect.DeepEqual(ran, []string{"first", "second"}) {
		t.Fatalf("recovered FIFO: %v, %v", ran, err)
	}
}

func workerAgent(t *testing.T, receiver *Receiver, transport roundTrip) *agent.Agent {
	t.Helper()
	original := http.DefaultTransport
	http.DefaultTransport = transport
	defer func() { http.DefaultTransport = original }()
	cfg := config.Config{LLM: config.LLM{
		Endpoint: "https://api.openai.com/v1", APIKey: "fixture", Model: "test",
		ContextWindow: 4096, MaxOutputTokens: 1024,
	}}
	runner, err := agent.New(cfg, receiver.sessions, sandboxclient.New(), receiver.api, receiver.logger)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestThreadHistoryAndRepliesAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	for _, step := range []struct {
		event         []byte
		text, replyTo string
		users         []string
	}{
		{textEvent("om_first"), "first topic", "om_first", []string{"first topic"}},
		{textEvent("om_other"), "other topic", "om_other", []string{"other topic"}},
		{threadEvent("om_more", "om_first"), "continue", "om_first", []string{"first topic", "continue"}},
		{replyEvent("om_quote", "omt_om_first", "om_first", "om_sent_om_first"), "why?", "om_first",
			[]string{"first topic", "continue", "[Replying to: OK]\nwhy?"}},
		{replyEvent("om_new", "", "om_first", "om_sent_om_first"), "new topic", "om_new",
			[]string{"[Replying to: OK]\nnew topic"}},
		{threadEvent("om_next", "om_new"), "follow up", "om_new",
			[]string{"[Replying to: OK]\nnew topic", "follow up"}},
	} {
		r := receiver(t, dir)
		event := strings.Replace(string(step.event), "hello", step.text, 1)
		work, err := receive(r, t.Context(), event)
		if err != nil || work == nil {
			t.Fatalf("receive %s: %+v, %v", step.text, work, err)
		}
		reactions := r.api.transport
		sends := 0
		r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
			if strings.Contains(req.URL.Path, "/reactions") {
				return reactions.RoundTrip(req)
			}
			if req.Method == http.MethodGet && req.URL.Path == "/open-apis/im/v1/messages/om_sent_om_first" {
				return response(200, strings.NewReader(`{"code":0,"data":{"items":[{
					"message_id":"om_sent_om_first","chat_id":"oc_chat","msg_type":"interactive",
					"body":{"content":"{\"elements\":[[{\"tag\":\"text\",\"text\":\"OK\"}]]}"}
				}]}}`)), nil
			}
			sends++
			if req.Method != http.MethodPost || req.URL.RequestURI() != "/open-apis/im/v1/messages/"+step.replyTo+"/reply" {
				t.Errorf("unexpected request for %s: %s %s", work.MessageID, req.Method, req.URL.RequestURI())
			}
			return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent_`+work.MessageID+`","thread_id":"omt_`+step.replyTo+`"}}`)), nil
		})
		calls := 0
		runner := workerAgent(t, r, func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			calls++
			if calls > 1 {
				return response(200, strings.NewReader(`{"status":"completed","usage":{"input_tokens":20,"output_tokens":1},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`)), nil
			}
			var request struct {
				Input []struct {
					Role    string `json:"role"`
					Content []struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"input"`
			}
			if err := json.UnmarshalRead(req.Body, &request); err != nil {
				t.Fatal(err)
			}
			var users []string
			for _, item := range request.Input {
				if item.Role == "user" {
					users = append(users, item.Content[0].Text)
				}
			}
			if !reflect.DeepEqual(users, step.users) {
				t.Fatalf("%s history: %q, want %q", work.MessageID, users, step.users)
			}
			return response(200, strings.NewReader(`{"status":"completed","usage":{"input_tokens":10,"output_tokens":5},"output":[
				{"type":"function_call","call_id":"reply_`+work.MessageID+`","name":"send_message","arguments":"{\"text\":\"OK\"}"}]}`)), nil
		})
		if err := r.Work(t.Context(), *work, runner); err != nil || calls != 2 || sends != 1 {
			t.Fatalf("%s: model calls=%d sends=%d err=%v", work.MessageID, calls, sends, err)
		}
		if err := r.sessions.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkerUsesFrozenTurnAndReportsFinishFailure(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	first := enqueueText(t, r, "chat", "first", `{`)
	if _, err := r.sessions.Append("chat", store.Message{Role: "user", TurnID: "first", Text: "saved input"}); err != nil {
		t.Fatal(err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	requests := 0
	runner := workerAgent(t, r, func(req *http.Request) (*http.Response, error) {
		requests++
		data, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil || !bytes.Contains(data, []byte("saved input")) {
			t.Fatalf("missing saved input: %s, %v", data, err)
		}
		return response(200, strings.NewReader(`{"status":"completed","usage":{"input_tokens":10,"output_tokens":1},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`)), nil
	})
	original := r.api.transport
	r.api.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodDelete {
			if err := r.sessions.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return original.RoundTrip(req)
	})
	err := r.Work(t.Context(), *first, runner)
	if requests != 1 || !errors.Is(err, os.ErrClosed) || !strings.Contains(err.Error(), "cannot finish intake") {
		t.Fatalf("finish failure: %v, model requests: %d", err, requests)
	}
	r = receiver(t, dir)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 {
		t.Fatalf("finish failure discarded intake: %+v, %v", ready, err)
	}
}

func TestWorkerLeavesFailedSaveUnfinished(t *testing.T) {
	r := receiver(t, t.TempDir())
	first := enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
	enqueueText(t, r, "chat", "second", `{"text":"later"}`)
	saveErr := errors.New("journal open failed")
	calls := 0
	err := r.Work(t.Context(), *first, runTurn(func(context.Context, agent.Turn) (string, error) {
		calls++
		return "", errors.Join(store.ErrPersistence, saveErr)
	}))
	if !errors.Is(err, saveErr) || calls != 1 {
		t.Fatalf("did not stop at the save failure: %d calls, %v", calls, err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
		t.Fatalf("completed intake despite failed save: %+v, %v", ready, err)
	}
}

func TestWorkerReplayFailureIsPersistenceError(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	first := enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
	path := filepath.Join(dir, "sessions", "chat.jsonl")
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	runner := workerAgent(t, r, func(*http.Request) (*http.Response, error) {
		t.Fatal("called model without reading journal")
		return nil, nil
	})
	replayErr := r.Work(t.Context(), *first, runner)
	if !errors.Is(replayErr, store.ErrPersistence) || !errors.Is(replayErr, os.ErrNotExist) {
		t.Fatalf("lost journal replay failure: %v", replayErr)
	}
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
		t.Fatalf("lost unfinished intake: %+v, %v", ready, err)
	}
}

func TestWorkerActivityLifecycle(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "preparation", "stop", "shutdown", "persistence"} {
		t.Run(outcome, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			content := `{"text":"hello"}`
			if outcome == "preparation" {
				content = `{`
			}
			first := enqueueText(t, r, "chat", "first", content)
			enqueueText(t, r, "chat", "second", `{"text":"later"}`)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var events []string
			r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				if req.Context().Err() != nil {
					t.Fatal("reaction used a canceled context")
				}
				deadline, ok := req.Context().Deadline()
				if !ok || time.Until(deadline) > 10*time.Second {
					t.Fatal("unbounded reaction request")
				}
				if req.Method == http.MethodPost {
					id := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/open-apis/im/v1/messages/"), "/reactions")
					var body struct {
						Reaction struct {
							Emoji string `json:"emoji_type"`
						} `json:"reaction_type"`
					}
					if err := json.UnmarshalRead(req.Body, &body, json.RejectUnknownMembers(true)); err != nil || body.Reaction.Emoji != "THINKING" {
						t.Fatalf("wrong reaction: %+v, %v", body, err)
					}
					events = append(events, "add "+id)
					return response(200, strings.NewReader(`{"code":0,"data":{"reaction_id":"returned-id"}}`)), nil
				}
				if req.Method != http.MethodDelete || !strings.HasSuffix(req.URL.Path, "/reactions/returned-id") {
					t.Fatal("did not remove the returned reaction ID")
				}
				id := strings.TrimSuffix(strings.TrimPrefix(req.URL.Path, "/open-apis/im/v1/messages/"), "/reactions/returned-id")
				events = append(events, "remove "+id)
				return response(200, strings.NewReader(`{"code":0}`)), nil
			})
			err := r.Work(ctx, *first, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
				events = append(events, "run "+turn.ID)
				if turn.ID != "first" {
					return "", nil
				}
				switch outcome {
				case "failure":
					return "", errors.New("llm: failed")
				case "stop":
					r.stopTarget("chat")()
					return "", ctx.Err()
				case "shutdown":
					cancel()
					return "", ctx.Err()
				case "persistence":
					return "", store.ErrPersistence
				}
				return "", nil
			}))
			want := []string{"add first", "run first", "remove first"}
			if outcome == "preparation" {
				want = []string{"add first", "remove first"}
			}
			if outcome != "shutdown" && outcome != "persistence" {
				want = append(want, "add second", "run second", "remove second")
				if err != nil {
					t.Fatal(err)
				}
			} else {
				expected := store.ErrPersistence
				if outcome == "shutdown" {
					expected = context.Canceled
				}
				if !errors.Is(err, expected) {
					t.Fatalf("lost turn error: %v", err)
				}
			}
			if !reflect.DeepEqual(events, want) {
				t.Fatalf("activity lifecycle: %v, want %v", events, want)
			}
		})
	}
}

func TestWorkerActivityFailuresAreNonfatal(t *testing.T) {
	for _, stage := range []string{"add", "missing ID", "remove"} {
		t.Run(stage, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			var logs bytes.Buffer
			r.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			first := enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
			calls, ran := 0, false
			r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				calls++
				if stage == "missing ID" {
					return response(200, strings.NewReader(`{"code":0,"data":{}}`)), nil
				}
				if stage == "add" || req.Method == http.MethodDelete {
					return response(200, strings.NewReader(`{"code":230001,"msg":"private-upstream-body"}`)), nil
				}
				return response(200, strings.NewReader(`{"code":0,"data":{"reaction_id":"id"}}`)), nil
			})
			err := r.Work(t.Context(), *first, runTurn(func(context.Context, agent.Turn) (string, error) {
				ran = true
				return "", nil
			}))
			wantCalls := 1
			if stage == "remove" {
				wantCalls = 2
			}
			if err != nil || !ran || calls != wantCalls || !strings.Contains(logs.String(), "activity reaction") ||
				strings.Contains(logs.String(), "private-") {
				t.Fatalf("reaction failure: %v, ran=%v, calls=%d, logs=%s", err, ran, calls, &logs)
			}
			ready, err := r.sessions.ReadyIntakes()
			if err != nil || len(ready) != 0 {
				t.Fatalf("reaction failure blocked completion: %+v, %v", ready, err)
			}
		})
	}
}

func TestWorkerActivityCleanupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := receiver(t, t.TempDir())
		first := enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
		started := time.Now()
		calls := 0
		r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.Method == http.MethodPost {
				return response(200, strings.NewReader(`{"code":0,"data":{"reaction_id":"id"}}`)), nil
			}
			return response(200, reactionReader(func([]byte) (int, error) {
				<-req.Context().Done()
				return 0, req.Context().Err()
			})), nil
		})
		if err := r.Work(t.Context(), *first, runTurn(func(context.Context, agent.Turn) (string, error) {
			r.stopTarget("chat")()
			return "", context.Canceled
		})); err != nil {
			t.Fatal(err)
		}
		if calls != 2 || time.Since(started) != 10*time.Second {
			t.Fatalf("cleanup budget: calls=%d, elapsed=%s", calls, time.Since(started))
		}
	})
}

type reactionReader func([]byte) (int, error)

func (f reactionReader) Read(p []byte) (int, error) {
	return f(p)
}
