//go:build linux

package feishu

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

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
