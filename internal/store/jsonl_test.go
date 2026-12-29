//go:build linux

package store

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
)

func openStore(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

type cancelAfterCheck struct {
	context.Context
	cancel context.CancelFunc
}

func (ctx cancelAfterCheck) Err() error {
	err := ctx.Context.Err()
	ctx.cancel()
	return err
}

func TestHistoryCancellationDoesNotMaskReplayFailure(t *testing.T) {
	sessions := openStore(t, t.TempDir())
	if err := sessions.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := sessions.History(cancelAfterCheck{ctx, cancel}, "chat")
	if !errors.Is(err, ErrPersistence) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("lost replay failure on cancellation: %v", err)
	}
	if _, err := sessions.History(ctx, "chat"); !errors.Is(err, context.Canceled) || errors.Is(err, ErrPersistence) {
		t.Fatalf("already canceled replay: %v", err)
	}
}

func TestCheckpointsPreserveJournalAndIntakeAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	for _, msg := range []Message{
		{TurnID: "old", Role: "user", Text: "original"},
		{TurnID: "old", Role: "assistant", Model: "model", Text: "finished"},
	} {
		if _, err := s.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	cp := Checkpoint{ThroughSeq: 2, Summary: "first summary", Model: "model",
		Usage: []byte(`{"input_tokens":100,"output_tokens":10}`)}
	if err := s.Compact("chat", cp); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact("chat", cp); err == nil {
		t.Fatal("accepted duplicate checkpoint")
	}
	work := Intake{ThreadRootID: "chat", MessageID: "next", ChatID: "oc_chat", SenderOpenID: "sender",
		MessageType: "text", RawContent: `{"text":"continue"}`}
	if _, err := s.Enqueue(work); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []Message{
		{TurnID: "next", Role: "user", Text: "continue"},
		{TurnID: "next", Role: "assistant", Model: "model",
			Usage:     []byte(`{"input_tokens":1000,"output_tokens":100}`),
			ToolCalls: []ToolCall{{CallID: "a", Name: "shell"}, {CallID: "b", Name: "shell"}}},
		{TurnID: "next", Role: "tool", ToolResults: []ToolResult{{CallID: "a", Output: "one"}}},
	} {
		if _, err := s.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	active, err := s.History(t.Context(), "chat")
	if err != nil || len(active.Active) != 5 || active.Active[0].Text != "Conversation checkpoint:\nfirst summary" ||
		active.Active[4].ToolResults[0].CallID != "b" || active.Active[2].Unanchored ||
		string(active.Active[2].Usage) != `{"input_tokens":1000,"output_tokens":100}` {
		t.Fatalf("checkpoint or interrupted round lost: %+v, %v", active, err)
	}
	ready, err := s.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "next" {
		t.Fatalf("intake lost: %+v, %v", ready, err)
	}
	finalSeq, err := s.Append("chat", Message{TurnID: "next", Role: "assistant", Model: "model", Text: "done"})
	if err != nil {
		t.Fatal(err)
	}
	cp.ThroughSeq, cp.Summary = finalSeq, "second summary"
	if err := s.Compact("chat", cp); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	active, err = s.History(t.Context(), "chat")
	if err != nil || len(active.Active) != 1 || active.Active[0].Text != "Conversation checkpoint:\nsecond summary" ||
		len(active.Usage) != 3 {
		t.Fatalf("latest checkpoint: %+v, %v", active, err)
	}
	var original []string
	if err := s.Replay("chat", func(rec Record) error {
		original = append(original, rec.Text)
		return nil
	}); err != nil || len(original) != 7 || original[0] != "original" {
		t.Fatalf("audit replay changed: %v, %v", original, err)
	}
	other, err := s.History(t.Context(), "other")
	if err != nil || len(other.Active) != 0 {
		t.Fatalf("cross-chat checkpoint: %+v, %v", other, err)
	}
}

func TestCheckpointRecoveryRejectsInvalidBoundaryAndTrimsTornTail(t *testing.T) {
	for _, torn := range []bool{false, true} {
		dir := t.TempDir()
		s := openStore(t, dir)
		for _, msg := range []Message{
			{Role: "user", TurnID: "turn", Text: "original"},
			{Role: "assistant", TurnID: "turn", Model: "model", Text: "done"},
		} {
			if _, err := s.Append("chat", msg); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "sessions", "chat.jsonl")
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		line := `{"type":"compaction","seq":3,"ts":1,"through_seq":1,"summary_text":"invalid","model":"model","usage":{}}`
		if !torn {
			line += "\n"
		}
		if _, err := file.WriteString(line); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		recovered, err := Open(dir)
		if !torn {
			if err == nil {
				recovered.Close()
				t.Fatal("accepted checkpoint that covered a user message")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		got, err := recovered.History(t.Context(), "chat")
		if err != nil || len(got.Active) != 2 || got.Active[0].Text != "original" {
			t.Fatalf("torn checkpoint changed history: %+v, %v", got, err)
		}
		if err := recovered.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRejectInvalidCheckpointBoundaries(t *testing.T) {
	s := openStore(t, t.TempDir())
	cp := Checkpoint{ThroughSeq: 1, Summary: "summary", Model: "model", Usage: []byte(`{}`)}
	if err := s.Compact("chat", cp); err == nil {
		t.Fatal("accepted checkpoint without completed history")
	}
	for _, msg := range []Message{
		{Role: "user", TurnID: "t1", Text: "input"},
		{Role: "assistant", TurnID: "t1", Model: "model", Text: "done"},
		{Role: "user", TurnID: "t2", Text: "next"},
		{Role: "assistant", TurnID: "t2", Model: "model", ToolCalls: []ToolCall{{CallID: "call", Name: "shell"}}},
	} {
		if _, err := s.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	cp.ThroughSeq = 2
	if err := s.Compact("chat", cp); err == nil {
		t.Fatal("checkpoint split an open tool round")
	}
	if _, err := s.Append("chat", Message{Role: "tool", TurnID: "t2", ToolResults: []ToolResult{{CallID: "call", Output: "ok"}}}); err != nil {
		t.Fatal(err)
	}
	cp.ThroughSeq = 3
	if err := s.Compact("chat", cp); err == nil {
		t.Fatal("checkpoint covered unfinished turn")
	}
	cp.ThroughSeq = 2
	if err := s.Compact("chat", cp); err != nil {
		t.Fatal(err)
	}
}
func TestOpenRequiresWritableDirectories(t *testing.T) {
	dir := t.TempDir()
	if _, err := Open(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("accepted missing data directory")
	}
	if err := openStore(t, dir).Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, filepath.Join(dir, "sessions"), filepath.Join(dir, "media")} {
		entries, err := os.ReadDir(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".startup-") {
				t.Fatal("write probe was not removed")
			}
		}
		if os.Geteuid() == 0 {
			continue // Root bypasses directory write permissions.
		}
		if err := os.Chmod(path, 0o500); err != nil {
			t.Fatal(err)
		}
		s, err := Open(dir)
		if restoreErr := os.Chmod(path, 0o700); restoreErr != nil {
			t.Fatal(restoreErr)
		}
		if err == nil {
			s.Close()
			t.Fatalf("accepted unwritable directory: %s", path)
		}
	}
	openStore(t, dir)
}

func TestReplayAfterRestart(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	messages := []Message{
		{TurnID: "t1", Role: "user", Text: "first line\nsecond line"},
		{
			TurnID: "t1", Role: "assistant", Model: "model-a", Text: "checking",
			ToolCalls: []ToolCall{
				{CallID: "a", Name: "view_image", Arguments: `{"path":"photo.png"}`},
				{CallID: "b", Name: "shell", Arguments: `{"cmd":"pwd"}`},
			},
			OpaqueItems: []jsontext.Value{
				[]byte(`{"type":"reasoning","encrypted_content":"a\u002fb+==","extra":1.2300e+4}`),
				[]byte(`{"type":"message","content":[{"type":"output_text","text":"checking"}]}`),
				[]byte(`{"type":"function_call","call_id":"a","id":"fc_1"}`),
				[]byte(`{"type":"function_call","call_id":"b","id":"fc_2"}`),
			},
			Usage: []byte(`{"input_tokens":123,"input_tokens_details":{"cached_tokens":64}}`),
		},
		{TurnID: "t1", Role: "tool", ToolResults: []ToolResult{
			{CallID: "a", Output: `{"media_ref":"image.png"}`},
			{CallID: "b", Output: "/workspace/chats/oc_one"},
		}},
		{TurnID: "t1", Role: "user", MediaRefs: []string{"image.png"}},
	}
	for i, msg := range messages {
		if seq, err := s.Append("oc_one", msg); err != nil || seq != uint64(i+1) {
			t.Fatalf("append %d: seq=%d, err=%v", i, seq, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openStore(t, dir)
	count := 0
	err := s.Replay("oc_one", func(rec Record) error {
		want := messages[count]
		count++
		if rec.Seq != uint64(count) || rec.TS <= 0 || !reflect.DeepEqual(rec.Message, want) {
			t.Fatalf("record %d changed on replay: %+v", count, rec)
		}
		return nil
	})
	if err != nil || count != len(messages) {
		t.Fatalf("replay: count=%d, err=%v", count, err)
	}
}

func TestConcurrentAppendAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	const writers = 16
	chats := []string{"oc_one", "oc_two"}
	var wg sync.WaitGroup
	for _, chat := range chats {
		for n := range writers {
			wg.Go(func() {
				msg := Message{Role: "user", TurnID: fmt.Sprintf("%s_%d", chat, n)}
				if _, err := s.Append(chat, msg); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	for _, chat := range chats {
		seen := make(map[string]bool)
		err := s.Replay(chat, func(rec Record) error {
			if rec.Seq != uint64(len(seen)+1) || seen[rec.TurnID] || !strings.HasPrefix(rec.TurnID, chat+"_") {
				t.Fatalf("wrong sequence, duplicate or cross-chat record: %+v", rec)
			}
			seen[rec.TurnID] = true
			if len(seen) == 1 {
				seq, err := s.Append(chat, Message{Role: "user", TurnID: "next"})
				if err != nil || seq != writers+1 {
					t.Fatalf("append during replay: seq=%d, err=%v", seq, err)
				}
			}
			return nil
		})
		if err != nil || len(seen) != writers {
			t.Fatalf("snapshot: count=%d, err=%v", len(seen), err)
		}
	}
}

const firstLine = `{"type":"message","seq":1,"ts":123,"turn_id":"a","role":"user","text":"hello"}` + "\n"

func TestRecoverOnlyUnterminatedTail(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sessions", "oc_one.jsonl")
	partial := `{"type":"message","seq":2,"text":"` + strings.Repeat("x", 128<<10)
	if err := os.WriteFile(path, []byte(firstLine+partial), 0o600); err != nil {
		t.Fatal(err)
	}
	s := openStore(t, dir)
	if got, err := os.ReadFile(path); err != nil || string(got) != firstLine {
		t.Fatalf("recovered prefix changed: %d bytes, err=%v", len(got), err)
	}
	if seq, err := s.Append("oc_one", Message{Role: "user", TurnID: "b"}); err != nil || seq != 2 {
		t.Fatalf("append after repair: seq=%d, err=%v", seq, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append("oc_one", Message{Role: "user", TurnID: "c"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
	openStore(t, dir)
}

func TestRecoverInterruptedToolRound(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	step := Message{Role: "assistant", TurnID: "t1", Model: "m", ToolCalls: []ToolCall{
		{CallID: "a", Name: "shell"}, {CallID: "b", Name: "view_image"}, {CallID: "c", Name: "shell"},
	}}
	partial := Message{Role: "tool", TurnID: "t1", ToolResults: []ToolResult{{CallID: "b", Output: "done"}}}
	for _, msg := range []Message{step, partial} {
		if _, err := s.Append("chat", msg); err != nil {
			t.Fatal(err)
		}
	}
	for _, invalid := range []Message{
		{Role: "user", TurnID: "t2", Text: "too early"},
		{Role: "tool", TurnID: "t2", ToolResults: []ToolResult{{CallID: "a"}}},
		{Role: "tool", TurnID: "t1", ToolResults: []ToolResult{{CallID: "a"}, {CallID: "b"}}},
	} {
		if _, err := s.Append("chat", invalid); err == nil {
			t.Fatal("committed an inconsistent round")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "sessions", "chat.jsonl"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(`{"type":"message","seq":3,"role":"tool"`)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}

	const interrupted = "[tool execution interrupted by harness restart]"
	want := []Message{step, partial, {Role: "tool", TurnID: "t1", ToolResults: []ToolResult{
		{CallID: "a", Output: interrupted}, {CallID: "c", Output: interrupted},
	}}}
	for range 2 {
		s = openStore(t, dir)
		var got []Message
		err := s.Replay("chat", func(rec Record) error {
			got = append(got, rec.Message)
			return nil
		})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("wrong recovered round: %+v, %v", got, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCorruptCommittedRecordIsNotTrimmed(t *testing.T) {
	for name, line := range map[string]string{
		"malformed": `{"secret-fixture":`,
		"duplicate": `{"type":"message","seq":2,"seq":3,"ts":123,"turn_id":"b","role":"user"}`,
		"gap":       `{"type":"message","seq":3,"ts":123,"turn_id":"b","role":"user"}`,
		"role":      `{"type":"message","seq":2,"ts":123,"turn_id":"b","role":"secret-fixture"}`,
		"repeated":  strings.TrimSuffix(firstLine, "\n"),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "sessions"), 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "sessions", "oc_one.jsonl")
			data := []byte(firstLine + line + "\npartial")
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			if s, err := Open(dir); s != nil || err == nil || strings.Contains(err.Error(), "secret-fixture") {
				t.Fatalf("expected sanitized startup failure, got %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, data) {
				t.Fatal("corrupt journal was modified")
			}
			if err := os.Truncate(path, int64(len(firstLine))); err != nil {
				t.Fatal(err)
			}
			openStore(t, dir)
		})
	}
}

func TestLargeRecordAndTornTail(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	msg := Message{Role: "user", TurnID: "a", Text: strings.Repeat("x", 16<<20)}
	if _, err := s.Append("oc_one", msg); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "sessions", "oc_one.jsonl"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(msg.Text)
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir)
	if seq, err := s.Append("oc_one", Message{Role: "user", TurnID: "b"}); err != nil || seq != 2 {
		t.Fatalf("append after recovery: seq=%d, err=%v", seq, err)
	}
	var replayed int
	err = s.Replay("oc_one", func(rec Record) error {
		replayed++
		if rec.Seq == 1 && rec.Text != msg.Text {
			t.Error("large message changed on replay")
		}
		return nil
	})
	if err != nil || replayed != 2 {
		t.Fatalf("replay: count=%d, err=%v", replayed, err)
	}
}

func TestJournalRequiresPrivatePermissions(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	msg := Message{TurnID: "a", Role: "user", Text: "private"}
	if _, err := s.Append("oc_one", msg); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sessions", "oc_one.jsonl")
	first, err := os.Stat(path)
	if err != nil || first.Mode().Perm() != 0o600 {
		t.Fatalf("unexpected journal permissions: %v, %v", first, err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append("oc_one", msg); err == nil {
		t.Error("appended to a group-readable journal")
	}
	if err := s.Replay("oc_one", func(Record) error { return nil }); err == nil {
		t.Error("replayed a group-readable journal")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o602); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(dir); err == nil {
		reopened.Close()
		t.Error("recovered a world-writable journal")
	}
	if got, err := os.Stat(path); err != nil || got.Size() != first.Size() || got.Mode().Perm() != 0o602 {
		t.Error("modified the journal or its permissions")
	}
}

func TestRejectUnsafeFilesAndInvalidInput(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	for path, mode := range map[string]os.FileMode{".harness.lock": 0o600, "sessions": 0o700, "media": 0o700} {
		if info, err := os.Stat(filepath.Join(dir, path)); err != nil || info.Mode().Perm() != mode {
			t.Fatalf("unexpected permissions: %v, %v", info, err)
		}
	}
	if _, err := s.Append("../outside", Message{TurnID: "a", Role: "user"}); err == nil {
		t.Fatal("accepted invalid chat ID")
	}
	msg := Message{TurnID: "a", Role: "assistant", Model: "m", OpaqueItems: []jsontext.Value{[]byte(`{"secret-fixture":`)}}
	if _, err := s.Append("oc_one", msg); err == nil || strings.Contains(err.Error(), "secret-fixture") {
		t.Fatalf("expected sanitized encoding failure, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sessions", "oc_one.jsonl")
	for _, create := range []func() error{
		func() error { return os.Symlink(target, path) },
		func() error { return os.Link(target, path) },
		func() error { return syscall.Mkfifo(path, 0o600) },
	} {
		if err := create(); err != nil {
			t.Fatal(err)
		}
		if s, err := Open(dir); err == nil || s != nil {
			t.Fatal("accepted unsafe journal")
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "private" {
		t.Fatal("modified link target")
	}
}
