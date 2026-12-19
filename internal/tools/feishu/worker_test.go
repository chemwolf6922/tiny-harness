//go:build linux

package feishu

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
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
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type runTurn func(context.Context, agent.Turn) (string, error)

func (f runTurn) Run(ctx context.Context, turn agent.Turn) (string, error) {
	return f(ctx, turn)
}

func enqueueText(t *testing.T, r *Receiver, chat, id, content string) *store.Intake {
	t.Helper()
	work, err := r.sessions.Enqueue(store.Intake{
		ChatID: chat, MessageID: id, ChatType: "p2p", SenderOpenID: "user",
		MessageType: "text", RawContent: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	return work
}

func TestWorkerFIFOAfterFailures(t *testing.T) {
	r := receiver(t, t.TempDir(), noLookup)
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

func TestWorkerShutdownAndIndependentChats(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir, noLookup)
	first := enqueueText(t, r, "chat", "first", `{"text":"one"}`)
	enqueueText(t, r, "chat", "second", `{"text":"two"}`)
	other := enqueueText(t, r, "other", "third", `{"text":"three"}`)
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
		if turn.ChatID != "other" {
			t.Fatal("mixed chats")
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
	r = receiver(t, dir, noLookup)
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

func TestWorkerUsesFrozenTurnAndReportsFinishFailure(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir, noLookup)
	first := enqueueText(t, r, "chat", "first", `{`)
	if _, err := r.sessions.Append("chat", store.Message{Role: "user", TurnID: "first", Text: "saved input"}); err != nil {
		t.Fatal(err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir, noLookup)
	err := r.Work(t.Context(), *first, runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
		if turn.Text != "saved input" {
			t.Fatalf("reprepared a saved turn: %+v", turn)
		}
		return "", r.sessions.Close()
	}))
	if !errors.Is(err, os.ErrClosed) || !strings.Contains(err.Error(), "cannot finish intake") {
		t.Fatalf("finish failure: %v", err)
	}
	r = receiver(t, dir, noLookup)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 {
		t.Fatalf("finish failure discarded intake: %+v, %v", ready, err)
	}
}

func TestWorkerLeavesFailedSaveUnfinished(t *testing.T) {
	r := receiver(t, t.TempDir(), noLookup)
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
	r := receiver(t, dir, noLookup)
	first := enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
	path := filepath.Join(dir, "sessions", "chat.jsonl")
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	_, replayErr := r.workerTurn(t.Context(), *first)
	if !errors.Is(replayErr, store.ErrPersistence) || !errors.Is(replayErr, os.ErrNotExist) {
		t.Fatalf("lost journal replay failure: %v", replayErr)
	}
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	if err := r.Work(t.Context(), *first, runTurn(func(context.Context, agent.Turn) (string, error) {
		return "", replayErr
	})); !errors.Is(err, store.ErrPersistence) {
		t.Fatalf("completed intake after transient replay failure: %v", err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
		t.Fatalf("lost unfinished intake: %+v, %v", ready, err)
	}
}

func TestWorkerActivityLifecycle(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "preparation", "stop", "shutdown", "persistence"} {
		t.Run(outcome, func(t *testing.T) {
			r := receiver(t, t.TempDir(), noLookup)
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
			r := receiver(t, t.TempDir(), noLookup)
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
		r := receiver(t, t.TempDir(), noLookup)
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
