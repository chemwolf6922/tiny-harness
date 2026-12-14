package sandbox

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

func openOutputTestWorkspace(t *testing.T) *Workspace {
	t.Helper()
	ws, err := OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatalf("OpenWorkspace: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	return ws
}

func TestOutputCollectorSmallNoSpool(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_out", "call_small", 300, 4096)
	defer c.Close()

	c.WriteStdout([]byte("hello stdout\n"))
	c.WriteStderr([]byte("hello stderr\n"))

	stdout, stderr, truncated, spoolPath := c.Snapshot(300)
	if stdout != "hello stdout\n" || stderr != "hello stderr\n" {
		t.Fatalf("unexpected output: stdout=%q stderr=%q", stdout, stderr)
	}
	if truncated || spoolPath != "" {
		t.Fatalf("expected no truncation or spool, got truncated=%v spoolPath=%q", truncated, spoolPath)
	}

	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_out", ".tmp", "tool_call_small.txt")
	if _, err := os.Stat(spoolDisk); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no spool file, stat err=%v", err)
	}
}

func TestOutputCollectorHeadTailPreviewAndSpool(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_out", "call_big", 300, 1024*1024)

	head := "HEAD-MARKER-"
	mid := strings.Repeat("A", 4000)
	tail := "-TAIL-MARKER"
	full := head + mid + tail

	c.WriteStdout([]byte(head))
	c.WriteStdout([]byte(mid))
	c.WriteStdout([]byte(tail))
	c.Close()

	stdout, stderr, truncated, spoolPath := c.Snapshot(300)
	if !truncated {
		t.Fatalf("expected truncated=true")
	}
	if stderr != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	wantSpool := ".tmp/tool_call_big.txt"
	if spoolPath != wantSpool {
		t.Fatalf("spoolPath=%q, want %q", spoolPath, wantSpool)
	}
	if got := utf8.RuneCountInString(stdout); got > 300 {
		t.Fatalf("preview rune count %d exceeds 300", got)
	}
	if !strings.HasPrefix(stdout, head) || !strings.HasSuffix(stdout, tail) {
		t.Fatalf("preview missing head or tail: %q", stdout)
	}
	if !strings.Contains(stdout, wantSpool) {
		t.Fatalf("preview missing spool notice: %q", stdout)
	}

	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_out", ".tmp", "tool_call_big.txt")
	gotDisk, err := os.ReadFile(spoolDisk)
	if err != nil {
		t.Fatalf("ReadFile spool: %v", err)
	}
	if string(gotDisk) != full {
		t.Fatalf("spool content len=%d, want %d", len(gotDisk), len(full))
	}
}

func TestOutputCollectorMultibyteUTF8AndChunkBoundaries(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_utf8", "call_utf8", 250, 1024*1024)

	payload := []byte("开始" + strings.Repeat("你好世界🚀", 600) + "结束")
	// Feed in 1-byte and 7-byte chunks so multi-byte runes split across writes
	// and across the raw -> head+tail ring boundary.
	for i := 0; i < len(payload); {
		step := 7
		if i < 64 {
			step = 1
		}
		end := min(i+step, len(payload))
		c.WriteStdout(payload[i:end])
		i = end
	}
	c.Close()

	stdout, _, truncated, spoolPath := c.Snapshot(250)
	if !truncated || spoolPath != ".tmp/tool_call_utf8.txt" {
		t.Fatalf("unexpected truncation: truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if !utf8.ValidString(stdout) {
		t.Fatalf("preview is not valid UTF-8: %q", stdout)
	}
	if got := utf8.RuneCountInString(stdout); got > 250 {
		t.Fatalf("preview rune count %d exceeds 250", got)
	}
	if !strings.HasPrefix(stdout, "开始") || !strings.HasSuffix(stdout, "结束") {
		t.Fatalf("preview missing UTF-8 head/tail: %q", stdout)
	}
}

func TestOutputCollectorCombinedStdoutStderrBudget(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_both", "call_both", 400, 1024*1024)

	c.WriteStdout(bytes.Repeat([]byte("O"), 500))
	c.WriteStderr(bytes.Repeat([]byte("E"), 500))
	c.Close()

	stdout, stderr, truncated, spoolPath := c.Snapshot(400)
	if !truncated || spoolPath != ".tmp/tool_call_both.txt" {
		t.Fatalf("expected truncated + spool, got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	total := utf8.RuneCountInString(stdout) + utf8.RuneCountInString(stderr)
	if total > 400 {
		t.Fatalf("combined rune count %d exceeds 400", total)
	}
}

func TestOutputCollectorSpoolCapClampsWithoutStoppingCapture(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	const spoolCap = 1024
	c := newOutputCollector(ws, "oc_cap", "call_cap", 250, spoolCap)

	c.WriteStdout([]byte("START-"))
	c.WriteStdout(bytes.Repeat([]byte("X"), 64*1024))
	c.WriteStdout([]byte("-END-OK"))
	c.Close()

	stdout, _, truncated, spoolPath := c.Snapshot(250)
	if !truncated || spoolPath != ".tmp/tool_call_cap.txt" {
		t.Fatalf("unexpected truncation: truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if !strings.HasPrefix(stdout, "START-") || !strings.HasSuffix(stdout, "-END-OK") {
		t.Fatalf("head/tail not preserved past spool cap: %q", stdout)
	}

	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_cap", ".tmp", "tool_call_cap.txt")
	fi, err := os.Stat(spoolDisk)
	if err != nil {
		t.Fatalf("Stat spool: %v", err)
	}
	if fi.Size() != spoolCap {
		t.Fatalf("spool file size=%d, want %d", fi.Size(), spoolCap)
	}
}

func TestOutputCollectorTighterSnapshotLimitAfterClose(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_lazy", "call_lazy", 1000, 4096)

	c.WriteStdout([]byte("HEAD-" + strings.Repeat("Z", 500) + "-TAIL"))
	c.Close()

	// Output fit inside initial 1000-rune limit, but Snapshot asks for 200 runes.
	stdout, _, truncated, spoolPath := c.Snapshot(200)
	if !truncated || spoolPath != ".tmp/tool_call_lazy.txt" {
		t.Fatalf("expected lazy spool on tighter snapshot, got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if got := utf8.RuneCountInString(stdout); got > 200 {
		t.Fatalf("preview rune count %d exceeds 200", got)
	}
	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_lazy", ".tmp", "tool_call_lazy.txt")
	gotDisk, err := os.ReadFile(spoolDisk)
	if err != nil {
		t.Fatalf("ReadFile lazy spool: %v", err)
	}
	if len(gotDisk) != len("HEAD-")+500+len("-TAIL") {
		t.Fatalf("lazy spool size=%d, want %d", len(gotDisk), len("HEAD-")+500+len("-TAIL"))
	}
}

func TestOutputCollectorInteractiveMultiSnapshotAndConcurrency(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_poll", "call_poll", 200, 64*1024)
	defer c.Close()

	// Poll 1: small unread chunk, no spool.
	c.WriteStdout([]byte("step1\n"))
	out1, _, trunc1, sp1 := c.Snapshot(200)
	if out1 != "step1\n" || trunc1 || sp1 != "" {
		t.Fatalf("poll 1 unexpected: out=%q trunc=%v sp=%q", out1, trunc1, sp1)
	}

	// Poll 2: concurrent stdout + stderr bursts exceeding inline limit.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 20 {
			c.WriteStdout(bytes.Repeat([]byte("o"), 100))
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			c.WriteStderr(bytes.Repeat([]byte("e"), 100))
		}
	}()
	wg.Wait()

	out2, err2, trunc2, sp2 := c.Snapshot(200)
	if !trunc2 || sp2 != ".tmp/tool_call_poll.txt" {
		t.Fatalf("poll 2 expected truncation+spool, got trunc=%v sp=%q", trunc2, sp2)
	}
	if utf8.RuneCountInString(out2)+utf8.RuneCountInString(err2) > 200 {
		t.Fatalf("poll 2 exceeded budget: out=%d err=%d", utf8.RuneCountInString(out2), utf8.RuneCountInString(err2))
	}

	// Poll 3: small trailing chunk resets cleanly after prior overflow.
	c.WriteStdout([]byte("done\n"))
	out3, err3, trunc3, sp3 := c.Snapshot(200)
	if out3 != "done\n" || err3 != "" || trunc3 || sp3 != "" {
		t.Fatalf("poll 3 unexpected: out=%q err=%q trunc=%v sp=%q", out3, err3, trunc3, sp3)
	}
}

func TestOutputCollectorTinyInlineLimit(t *testing.T) {
	c := newOutputCollector(nil, "oc_tiny", "call_tiny", 20, 4096)
	c.WriteStdout([]byte("abcdefghijklmnopqrstuvwxyz0123456789"))
	stdout, _, truncated, spoolPath := c.Snapshot(10)
	if !truncated || spoolPath != "" {
		t.Fatalf("expected truncated without spool (nil ws), got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if stdout != "abcdefghij" {
		t.Fatalf("tiny limit preview=%q, want %q", stdout, "abcdefghij")
	}
}
