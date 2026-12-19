//go:build linux

package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestChatIDsSurviveRestartWithoutReadingHistory(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	if ids, err := s.ChatIDs(t.Context()); err != nil || ids == nil || len(ids) != 0 {
		t.Fatalf("empty store: %v, %v", ids, err)
	}
	if err := s.Replay("empty", func(Record) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(incoming("z_group", "first")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Finish("z_group", "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MarkCommand("command", "status"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append("a_legacy", Message{Role: "user", TurnID: "turn", Text: "private-history"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a_legacy", "command", "z_group"}
	check := func() {
		t.Helper()
		ids, err := s.ChatIDs(t.Context())
		if err != nil || !reflect.DeepEqual(ids, want) {
			t.Fatalf("saved chats: %v, %v", ids, err)
		}
		ids[0] = "changed"
	}
	check()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if ids, err := s.ChatIDs(t.Context()); !errors.Is(err, os.ErrClosed) || ids != nil {
		t.Fatalf("closed store: %v, %v", ids, err)
	}
	s = openStore(t, dir)
	check()
	// Enumeration must not read the journal or expose message contents.
	if err := os.Rename(filepath.Join(dir, "sessions", "a_legacy.jsonl"), filepath.Join(dir, "saved.jsonl")); err != nil {
		t.Fatal(err)
	}
	check()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ids, err := s.ChatIDs(ctx); !errors.Is(err, context.Canceled) || ids != nil {
		t.Fatalf("canceled enumeration: %v, %v", ids, err)
	}
}

func TestChatIDsConcurrentIntake(t *testing.T) {
	s := openStore(t, t.TempDir())
	var wg sync.WaitGroup
	for _, id := range []string{"a", "b", "c"} {
		wg.Go(func() {
			if _, err := s.Enqueue(incoming(id, "first")); err != nil {
				t.Error(err)
			}
			if _, err := s.ChatIDs(t.Context()); err != nil {
				t.Error(err)
			}
			if _, err := s.Finish(id, "first"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if ids, err := s.ChatIDs(t.Context()); err != nil || !slices.Equal(ids, []string{"a", "b", "c"}) {
		t.Fatalf("lost concurrent chats: %v, %v", ids, err)
	}
}

func incoming(chatID, messageID string) Intake {
	return Intake{
		ChatID: chatID, MessageID: messageID, ChatType: "group", SenderOpenID: "ou_sender",
		MessageType: "post", RawContent: `{"content":[[{"tag":"text","text":"private\npost"}]]}`,
		Mentions: []Mention{{Key: "@_user_1", OpenID: "ou_bot", Name: "bot"}},
		ParentID: "om_parent", RootID: "om_root",
	}
}

func TestCommandDeduplicationPreservesFIFO(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	first, second := incoming("chat", "first"), incoming("chat", "second")
	if _, err := s.Enqueue(first); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(second); err != nil {
		t.Fatal(err)
	}
	if fresh, err := s.MarkCommand("chat", "stop"); err != nil || !fresh {
		t.Fatalf("command: %v, %v", fresh, err)
	}
	if fresh, err := s.MarkCommand("chat", "first"); err != nil || fresh {
		t.Fatalf("command reused queued message ID: %v, %v", fresh, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	if fresh, err := s.MarkCommand("chat", "stop"); err != nil || fresh {
		t.Fatalf("redelivered command after restart: %v, %v", fresh, err)
	}
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{first}) {
		t.Fatalf("command changed active intake: %+v, %v", ready, err)
	}
	if next, err := s.Finish("chat", "first"); err != nil || !reflect.DeepEqual(next, &second) {
		t.Fatalf("command changed queued intake: %+v, %v", next, err)
	}
	if next, err := s.Finish("chat", "second"); err != nil || next != nil {
		t.Fatalf("command became queued work: %+v, %v", next, err)
	}
	if err := s.Replay("chat", func(Record) error {
		t.Error("intake or command leaked into model history")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if fresh, err := s.MarkCommand("chat", "later"); err == nil || fresh {
		t.Fatalf("accepted command without persistence: %v, %v", fresh, err)
	}
}

func TestIntakeRecoveryAndRedelivery(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	first := incoming("oc_chat", "om_first")
	second := incoming("oc_chat", "om_second")
	second.MessageType, second.RawContent = "file", `{"file_key":"private-file","file_name":"report.xlsx"}`
	start, err := s.Enqueue(first)
	if err != nil || !reflect.DeepEqual(start, &first) {
		t.Fatalf("first worker: %+v, %v", start, err)
	}
	if next, err := s.Enqueue(second); err != nil || next != nil {
		t.Fatalf("started a second worker: %+v, %v", next, err)
	}
	start.Mentions[0].Name = "changed by worker"
	first.Mentions[0].Name = "changed by caller"
	first = incoming("oc_chat", "om_first")
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{first}) {
		t.Fatalf("worker input aliased stored event: %+v, %v", ready, err)
	}
	if _, err := s.Finish(second.ChatID, second.MessageID); err == nil {
		t.Fatal("completed a turn out of order")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart after acknowledgement, before processing either message.
	s = openStore(t, dir)
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{first}) {
		t.Fatalf("lost queued event on restart: %+v, %v", ready, err)
	}
	redelivery := incoming(first.ChatID, first.MessageID)
	redelivery.RawContent = `{"changed":true}`
	if start, err := s.Enqueue(redelivery); err != nil || start != nil {
		t.Fatalf("redelivered active message: %+v, %v", start, err)
	}
	if next, err := s.Finish(first.ChatID, first.MessageID); err != nil || !reflect.DeepEqual(next, &second) {
		t.Fatalf("lost next file: %+v, %v", next, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{second}) {
		t.Fatalf("resumed a finished turn: %+v, %v", ready, err)
	}
	if next, err := s.Finish(second.ChatID, second.MessageID); err != nil || next != nil {
		t.Fatalf("worker did not drain: %+v, %v", next, err)
	}
	if start, err := s.Enqueue(redelivery); err != nil || start != nil {
		t.Fatalf("redelivered completed message: %+v, %v", start, err)
	}
	if seq, err := s.Append(first.ChatID, Message{Role: "user", TurnID: "later"}); err != nil || seq != 5 {
		t.Fatalf("duplicate or rejected transition used a sequence number: %d, %v", seq, err)
	}
}

func TestIntakeBetweenToolCallAndRecovery(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	call := Message{TurnID: "running", Role: "assistant", Model: "m", ToolCalls: []ToolCall{{CallID: "a", Name: "shell"}}}
	if _, err := s.Append("chat", call); err != nil {
		t.Fatal(err)
	}
	msg := incoming("chat", "om_new")
	if _, err := s.Enqueue(msg); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	var seqs []uint64
	err := s.Replay("chat", func(rec Record) error {
		if rec.TurnID != "running" || rec.Type != "message" {
			t.Fatal("private intake leaked into model history")
		}
		seqs = append(seqs, rec.Seq)
		return nil
	})
	if err != nil || !slices.Equal(seqs, []uint64{1, 3}) {
		t.Fatalf("intake interrupted tool recovery: %v, %v", seqs, err)
	}
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{msg}) {
		t.Fatalf("lost intake during tool recovery: %+v, %v", ready, err)
	}
}

func TestConcurrentIntakeAndWorkerExit(t *testing.T) {
	s := openStore(t, t.TempDir())
	var wg sync.WaitGroup
	starts := make(chan *Intake, 4)
	for _, chat := range []string{"a", "b"} {
		for range 2 {
			wg.Go(func() {
				start, err := s.Enqueue(incoming(chat, "same-id"))
				if err != nil {
					t.Error(err)
				}
				if start != nil {
					starts <- start
				}
			})
		}
	}
	wg.Wait()
	if len(starts) != 2 || (<-starts).ChatID == (<-starts).ChatID {
		t.Fatal("expected a single independent worker in each chat")
	}

	// Whether the old worker exits first or a new message arrives first,
	// exactly one caller must receive the next turn.
	wg.Go(func() {
		next, err := s.Finish("a", "same-id")
		if err != nil {
			t.Error(err)
		}
		if next != nil {
			starts <- next
		}
	})
	wg.Go(func() {
		next, err := s.Enqueue(incoming("a", "new"))
		if err != nil {
			t.Error(err)
		}
		if next != nil {
			starts <- next
		}
	})
	wg.Wait()
	if len(starts) != 1 || (<-starts).MessageID != "new" {
		t.Fatal("lost or duplicated the next turn at worker exit")
	}
}

func TestIntakeRetryWindow(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t, dir)
		finished, pending := incoming("a", "done"), incoming("b", "waiting")
		for _, msg := range []Intake{finished, pending} {
			if _, err := s.Enqueue(msg); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Finish("a", "done"); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(retryWindow - time.Second)
		s = openStore(t, dir)
		if start, err := s.Enqueue(finished); err != nil || start != nil {
			t.Fatalf("forgot completion during retry window: %+v, %v", start, err)
		}
		time.Sleep(time.Second)
		if start, err := s.Enqueue(finished); err != nil || start == nil {
			t.Fatalf("completed ID did not expire: %+v, %v", start, err)
		}
		if _, err := s.Enqueue(pending); err != nil {
			t.Fatal(err)
		}
		if next, err := s.Finish("b", "waiting"); err != nil || next != nil {
			t.Fatalf("unfinished ID expired: %+v, %v", next, err)
		}
	})
}

func TestIntakeClockCorrectionAfterOpen(t *testing.T) {
	dir := t.TempDir()
	msg := incoming("chat", "om_first")
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t, dir)
		if _, err := s.Enqueue(msg); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Finish(msg.ChatID, msg.MessageID); err != nil {
			t.Fatal(err)
		}
	})

	// Open on the real clock (far ahead of the synctest clock), then
	// correct the clock back into the original retry window.
	s := openStore(t, dir)
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(retryWindow - time.Minute)
		if start, err := s.Enqueue(msg); err != nil || start != nil {
			t.Fatalf("startup time changed deduplication: %+v, %v", start, err)
		}
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	openStore(t, dir)
}

func TestIntakeWriteFailureAndTornCompletion(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	msg := incoming("chat", "first")
	if _, err := s.Enqueue(msg); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sessions", "chat.jsonl")
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(incoming("chat", "second")); err == nil {
		t.Fatal("acknowledged an uncommitted message")
	}
	if _, err := s.Finish("chat", "first"); err == nil {
		t.Fatal("advanced a worker without persisting completion")
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if next, err := s.Finish("chat", "first"); err != nil || next != nil {
		t.Fatalf("failed write affected queue: %+v, %v", next, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadyIntakes(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("read after close: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte(`"type":"turn_intake"`)) != 2 || bytes.Count(data, []byte("private")) != 1 {
		t.Fatal("expected a full intake followed by a compact completion")
	}
	if err := os.Truncate(path, int64(len(data)-1)); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	if ready, err := s.ReadyIntakes(); err != nil || !reflect.DeepEqual(ready, []Intake{msg}) {
		t.Fatalf("torn completion lost work: %+v, %v", ready, err)
	}
}

func TestInvalidCommittedIntake(t *testing.T) {
	for _, fields := range []string{
		`"chat_id":"other","status":"queued","chat_type":"p2p","sender_open_id":"ou","message_type":"text","raw_content":"{}"`,
		`"chat_id":"chat","status":"queued"`,
		`"chat_id":"chat","status":"done"`,
		`"chat_id":"chat","status":"unknown"`,
	} {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "sessions", "chat.jsonl")
		line := `{"type":"turn_intake","seq":1,"ts":1,"turn_id":"private","message_id":"private",` + fields + "}\n"
		if err := os.WriteFile(path, []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
		if s, err := Open(dir); s != nil || err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("expected sanitized recovery failure, got %v", err)
		}
	}
}
