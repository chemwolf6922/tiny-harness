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

	stdout, stderr, truncated, spoolPath := c.Snapshot(300, true)
	if stdout != "hello stdout\n" || stderr != "hello stderr\n" {
		t.Fatalf("unexpected output: stdout=%q stderr=%q", stdout, stderr)
	}
	if truncated || spoolPath != "" {
		t.Fatalf("expected no truncation or spool, got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if c.SpoolErr() != nil {
		t.Fatalf("unexpected SpoolErr: %v", c.SpoolErr())
	}

	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_out", ".tmp", "tool_call_small.txt")
	if _, err := os.Stat(spoolDisk); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no spool file, stat err=%v", err)
	}
}

func TestOutputCollectorHeadTailPreviewAndSpoolOrder(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_out", "call_big", 300, 1024*1024)

	// Interleave stderr and stdout before lazy spool triggers to verify exact
	// arrival order is preserved in the spool file.
	c.WriteStderr([]byte("ERR1-"))
	c.WriteStdout([]byte("HEAD-MARKER-"))
	c.WriteStderr([]byte("ERR2-"))
	c.WriteStdout([]byte(strings.Repeat("A", 4000)))
	c.WriteStdout([]byte("-TAIL-MARKER"))
	c.Close()

	stdout, stderr, truncated, spoolPath := c.Snapshot(300, true)
	if !truncated {
		t.Fatalf("expected truncated=true")
	}
	if stderr != "ERR1-ERR2-" {
		t.Fatalf("unexpected stderr: %q", stderr)
	}
	wantSpool := ".tmp/tool_call_big.txt"
	if spoolPath != wantSpool {
		t.Fatalf("spoolPath=%q, want %q", spoolPath, wantSpool)
	}
	if got := utf8.RuneCountInString(stdout) + utf8.RuneCountInString(stderr); got > 300 {
		t.Fatalf("preview rune count %d exceeds 300", got)
	}
	if !strings.HasPrefix(stdout, "HEAD-MARKER-") || !strings.HasSuffix(stdout, "-TAIL-MARKER") {
		t.Fatalf("preview missing head or tail: %q", stdout)
	}
	if !strings.Contains(stdout, "full output saved at "+wantSpool) {
		t.Fatalf("preview missing full spool notice: %q", stdout)
	}

	spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_out", ".tmp", "tool_call_big.txt")
	gotDisk, err := os.ReadFile(spoolDisk)
	if err != nil {
		t.Fatalf("ReadFile spool: %v", err)
	}
	wantFull := "ERR1-HEAD-MARKER-ERR2-" + strings.Repeat("A", 4000) + "-TAIL-MARKER"
	if string(gotDisk) != wantFull {
		t.Fatalf("spool order/content mismatch: got len=%d prefix=%q, want len=%d prefix=%q",
			len(gotDisk), string(gotDisk[:min(32, len(gotDisk))]), len(wantFull), wantFull[:32])
	}
}

func TestOutputCollectorMultibyteUTF8RingWrapAndLivePolls(t *testing.T) {
	t.Run("ring buffer wrap past 64 KiB stays valid UTF-8", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_utf8", "call_utf8", 250, 1024*1024)

		// >64 KiB so streamCapture transitions from raw mode into its ring buffer.
		payload := []byte("开始" + strings.Repeat("你好世界🚀", 5000) + "结束")
		for i := 0; i < len(payload); {
			step := 17
			if i < 64 {
				step = 1
			}
			end := min(i+step, len(payload))
			c.WriteStdout(payload[i:end])
			i = end
		}
		c.Close()

		stdout, _, truncated, spoolPath := c.Snapshot(250, true)
		if !truncated || spoolPath != ".tmp/tool_call_utf8.txt" {
			t.Fatalf("unexpected truncation: truncated=%v spoolPath=%q", truncated, spoolPath)
		}
		if !utf8.ValidString(stdout) {
			t.Fatalf("preview is not valid UTF-8")
		}
		if got := utf8.RuneCountInString(stdout); got > 250 {
			t.Fatalf("preview rune count %d exceeds 250", got)
		}
		if !strings.HasPrefix(stdout, "开始") || !strings.HasSuffix(stdout, "结束") {
			t.Fatalf("preview missing UTF-8 head/tail: %q", stdout)
		}
	})

	t.Run("incomplete UTF-8 carried across non-final polls and finalized at EOF", func(t *testing.T) {
		c := newOutputCollector(nil, "oc_utf8", "call_split", 200, 4096)

		// Split '€' (E2 82 AC) across two live polls.
		c.WriteStdout([]byte("price: \xe2\x82"))
		out1, _, trunc1, _ := c.Snapshot(200, false)
		if out1 != "price: " || trunc1 {
			t.Fatalf("poll 1=%q trunc=%v, want %q", out1, trunc1, "price: ")
		}

		c.WriteStdout([]byte("\xac10\xe2"))
		out2, _, trunc2, _ := c.Snapshot(200, false)
		if out2 != "€10" || trunc2 {
			t.Fatalf("poll 2=%q trunc=%v, want %q", out2, trunc2, "€10")
		}

		// Process exits with dangling incomplete byte: final snapshot flushes it.
		c.Close()
		out3, _, trunc3, _ := c.Snapshot(200, true)
		if out3 != "\xe2" || trunc3 {
			t.Fatalf("final poll=%x trunc=%v, want e2", []byte(out3), trunc3)
		}
	})
}

func TestOutputCollectorCombinedStdoutStderrBudget(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_both", "call_both", 400, 1024*1024)

	c.WriteStdout(bytes.Repeat([]byte("O"), 500))
	c.WriteStderr(bytes.Repeat([]byte("E"), 500))
	c.Close()

	stdout, stderr, truncated, spoolPath := c.Snapshot(400, true)
	if !truncated || spoolPath != ".tmp/tool_call_both.txt" {
		t.Fatalf("expected truncated + spool, got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	total := utf8.RuneCountInString(stdout) + utf8.RuneCountInString(stderr)
	if total > 400 {
		t.Fatalf("combined rune count %d exceeds 400", total)
	}
}

func TestOutputCollectorSpoolCapAcrossPolls(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	const spoolCap = 1024
	c := newOutputCollector(ws, "oc_cap", "call_cap", 250, spoolCap)
	defer c.Close()

	// Poll 1 fills and exceeds the spool cap.
	c.WriteStdout([]byte("START-"))
	c.WriteStdout(bytes.Repeat([]byte("X"), 64*1024))
	c.WriteStdout([]byte("-END-OK"))

	stdout, _, truncated, spoolPath := c.Snapshot(250, false)
	if !truncated || spoolPath != ".tmp/tool_call_cap.txt" {
		t.Fatalf("poll 1 unexpected: truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if !strings.HasPrefix(stdout, "START-") || !strings.HasSuffix(stdout, "-END-OK") {
		t.Fatalf("head/tail not preserved past spool cap: %q", stdout)
	}
	if !strings.Contains(stdout, "partial output saved") || strings.Contains(stdout, "full output saved") {
		t.Fatalf("capped spool must be described as partial, got %q", stdout)
	}

	// Poll 2 overflows AFTER spool cap was already exhausted: none of poll 2's
	// bytes reached disk, so spoolPath must be empty and notice honest.
	c.WriteStdout(bytes.Repeat([]byte("Y"), 1000))
	out2, _, trunc2, sp2 := c.Snapshot(250, true)
	if !trunc2 || sp2 != "" {
		t.Fatalf("poll 2 expected truncated with empty spoolPath, got trunc=%v sp=%q", trunc2, sp2)
	}
	if !strings.Contains(out2, "spool cap reached") {
		t.Fatalf("poll 2 missing cap notice: %q", out2)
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

func TestOutputCollectorExactSpoolCapAndRepeatedWrap(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	collector := newOutputCollector(ws, "chat", "wrap", 200, int64(streamKeepBytes))
	defer collector.Close()
	chunk := bytes.Repeat([]byte("x"), streamKeepBytes)
	copy(chunk, "first")
	collector.WriteStdout(chunk)
	if collector.spoolFile != nil || collector.spoolCapped || collector.SpoolErr() != nil {
		t.Fatal("exactly full spool should be closed without reporting lost bytes")
	}
	collector.WriteStdout([]byte("y"))
	collector.WriteStdout(chunk)
	collector.WriteStdout(chunk[:len(chunk)-2])
	collector.WriteStdout([]byte("last"))
	stdout, _, truncated, path := collector.Snapshot(200, false)
	if !truncated || path == "" || !strings.Contains(stdout, "partial output") || !strings.HasPrefix(stdout, "first") || !strings.HasSuffix(stdout, "last") {
		t.Fatalf("preview after repeated ring wraps = %q, truncated=%v path=%q", stdout, truncated, path)
	}
}

func TestOutputCollectorSpoolCapAcrossSplitRune(t *testing.T) {
	for _, test := range []struct {
		limit int64
		path  string
	}{
		{3, ""},
		{4, ".tmp/tool_split.txt"},
	} {
		ws := openOutputTestWorkspace(t)
		collector := newOutputCollector(ws, "chat", "split", 2, test.limit)
		collector.WriteStdout([]byte("abc\xe2"))
		collector.WriteStderr([]byte("\xf0\x9f"))
		collector.Snapshot(3, false)
		collector.WriteStderr([]byte("\x9a\x80xyz"))
		if _, _, truncated, path := collector.Snapshot(2, false); !truncated || path != "" {
			t.Errorf("limit %d: unrelated stderr poll truncated=%v path=%q, want truncated without spool", test.limit, truncated, path)
		}
		collector.WriteStdout([]byte("\x82\xac"))
		collector.WriteStderr([]byte("z"))
		collector.Close()
		stdout, _, truncated, path := collector.Snapshot(1, true)
		if !truncated || stdout != "\u20ac" || path != test.path {
			t.Errorf("limit %d: stdout=%q truncated=%v path=%q, want first rune and path %q", test.limit, stdout, truncated, path, test.path)
		}
	}
}

func TestOutputCollectorSnapshotLimitsAndCloseSemantics(t *testing.T) {
	t.Run("tighter snapshot limit after close lazily spools", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_lazy", "call_lazy", 1000, 4096)

		c.WriteStdout([]byte("HEAD-" + strings.Repeat("Z", 500) + "-TAIL"))
		c.Close()
		// Late write after Close must be ignored so preview and spool stay consistent.
		c.WriteStdout([]byte("LATE-IGNORED"))

		stdout, _, truncated, spoolPath := c.Snapshot(200, true)
		if !truncated || spoolPath != ".tmp/tool_call_lazy.txt" {
			t.Fatalf("expected lazy spool, got truncated=%v spoolPath=%q", truncated, spoolPath)
		}
		if strings.Contains(stdout, "LATE-IGNORED") {
			t.Fatalf("late write after Close leaked into snapshot: %q", stdout)
		}
		spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_lazy", ".tmp", "tool_call_lazy.txt")
		gotDisk, err := os.ReadFile(spoolDisk)
		if err != nil {
			t.Fatalf("ReadFile lazy spool: %v", err)
		}
		if len(gotDisk) != len("HEAD-")+500+len("-TAIL") {
			t.Fatalf("lazy spool size=%d, want %d", len(gotDisk), len("HEAD-")+500+len("-TAIL"))
		}
	})

	t.Run("wider snapshot limit returns full recoverable output", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_wide", "call_wide", 200, 64*1024)
		payload := strings.Repeat("W", 3000)
		c.WriteStdout([]byte(payload))
		c.Close()

		stdout, _, truncated, spoolPath := c.Snapshot(4000, true)
		if truncated || spoolPath != "" || stdout != payload {
			t.Fatalf("wider snapshot lost recoverable output: len=%d trunc=%v sp=%q", len(stdout), truncated, spoolPath)
		}
	})

	t.Run("spool creation error is recorded and not misrepresented as saved", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		// Pre-create spool path so CreateSpoolFile fails with O_EXCL.
		f, _, err := ws.CreateSpoolFile("oc_err", "call_exists")
		if err != nil {
			t.Fatalf("pre-create spool: %v", err)
		}
		_ = f.Close()

		c := newOutputCollector(ws, "oc_err", "call_exists", 100, 4096)
		c.WriteStdout(bytes.Repeat([]byte("Q"), 500))
		c.Close()

		if c.SpoolErr() == nil {
			t.Fatalf("expected non-nil SpoolErr on existing spool file")
		}
		stdout, _, truncated, spoolPath := c.Snapshot(100, true)
		if !truncated || spoolPath != "" {
			t.Fatalf("expected truncated with empty spoolPath on spool error, got trunc=%v sp=%q", truncated, spoolPath)
		}
		if !strings.Contains(stdout, "spool unavailable") {
			t.Fatalf("expected honest unavailable notice, got %q", stdout)
		}
	})

	t.Run("split multibyte rune at inline limit does not prematurely spool", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_split1", "call_split1", 1, 4096)

		c.WriteStdout([]byte{0xe2, 0x82})
		c.WriteStdout([]byte{0xac})
		c.Close()

		stdout, _, truncated, spoolPath := c.Snapshot(1, true)
		if stdout != "€" || truncated || spoolPath != "" {
			t.Fatalf("got stdout=%q trunc=%v sp=%q, want single rune without spool", stdout, truncated, spoolPath)
		}
		spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_split1", ".tmp", "tool_call_split1.txt")
		if _, err := os.Stat(spoolDisk); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected no spool file for 1-rune completed UTF-8 output, stat err=%v", err)
		}
	})

	t.Run("carried pending UTF-8 across live poll preserves cross-stream arrival order", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_ord", "call_ord", 10, 4096)

		// stderr E2 arrives before stdout F0, followed by a live poll that carries both.
		c.WriteStderr([]byte{0xe2})
		c.WriteStdout([]byte{0xf0})
		out1, err1, trunc1, _ := c.Snapshot(10, false)
		if out1 != "" || err1 != "" || trunc1 {
			t.Fatalf("poll 1 unexpected: out=%q err=%q trunc=%v", out1, err1, trunc1)
		}

		// Complete both runes and overflow inline limit to trigger lazy spooling.
		c.WriteStderr([]byte{0x82, 0xac})
		c.WriteStdout([]byte{0x9f, 0x9a, 0x80})
		c.WriteStdout([]byte("0123456789ABCDEF"))
		c.Close()

		_, _, truncated, spoolPath := c.Snapshot(10, true)
		if !truncated || spoolPath != ".tmp/tool_call_ord.txt" {
			t.Fatalf("expected spool after overflow, got trunc=%v sp=%q", truncated, spoolPath)
		}
		spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_ord", ".tmp", "tool_call_ord.txt")
		gotDisk, err := os.ReadFile(spoolDisk)
		if err != nil {
			t.Fatalf("ReadFile spool: %v", err)
		}
		want := append([]byte{0xe2, 0xf0, 0x82, 0xac, 0x9f, 0x9a, 0x80}, []byte("0123456789ABCDEF")...)
		if !bytes.Equal(gotDisk, want) {
			t.Fatalf("spool bytes=%x, want %x", gotDisk, want)
		}
	})

	t.Run("oversized first spool write failure reports spool unavailable instead of cap reached", func(t *testing.T) {
		c := newOutputCollector(nil, "oc_ioerr", "call_ioerr", 100, 10)
		// Attach a read-only file descriptor so Write fails immediately with EBADF (0 bytes written).
		roPath := filepath.Join(t.TempDir(), "ro.txt")
		if err := os.WriteFile(roPath, nil, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		roFile, err := os.Open(roPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		c.spoolAttempt = true
		c.spoolFile = roFile
		c.spoolPath = ".tmp/tool_call_ioerr.txt"

		// Write exceeds maxSpoolBytes=10, and the underlying Write fails with 0 bytes written.
		c.WriteStdout(bytes.Repeat([]byte("X"), 300))
		c.Close()

		if c.SpoolErr() == nil {
			t.Fatalf("expected non-nil SpoolErr")
		}
		stdout, _, truncated, spoolPath := c.Snapshot(100, true)
		if !truncated || spoolPath != "" {
			t.Fatalf("expected truncated with empty spoolPath on 0-byte write error, got trunc=%v sp=%q", truncated, spoolPath)
		}
		if !strings.Contains(stdout, "spool unavailable") || strings.Contains(stdout, "spool cap reached") {
			t.Fatalf("expected spool unavailable (not cap reached), got %q", stdout)
		}
	})

	t.Run("max inline 4-byte runes plus incomplete trailing byte fits live poll without spooling", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_max4", "call_max4", 0, 1024*1024)
		defer c.Close()

		full := strings.Repeat("🚀", 16000)
		c.WriteStdout([]byte(full))
		c.WriteStdout([]byte{0xf0})

		stdout, _, truncated, spoolPath := c.Snapshot(16000, false)
		if truncated || spoolPath != "" || stdout != full {
			t.Fatalf("live poll at 16000 4-byte runes + trailing byte failed: len=%d trunc=%v sp=%q", len(stdout), truncated, spoolPath)
		}
		spoolDisk := filepath.Join(ws.RootDir(), "chats", "oc_max4", ".tmp", "tool_call_max4.txt")
		if _, err := os.Stat(spoolDisk); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected no spool file at exact inline boundary, stat err=%v", err)
		}
	})

	t.Run("carried already-spooled pending UTF-8 bytes keep spoolPath on later truncated poll", func(t *testing.T) {
		ws := openOutputTestWorkspace(t)
		c := newOutputCollector(ws, "oc_carrysp", "call_carrysp", 100, 4096)

		c.WriteStdout(append(bytes.Repeat([]byte("A"), 101), 0xe2, 0x82))
		out1, _, trunc1, sp1 := c.Snapshot(200, false)
		if trunc1 || sp1 != "" || len(out1) != 101 {
			t.Fatalf("poll 1 unexpected: len=%d trunc=%v sp=%q", len(out1), trunc1, sp1)
		}

		c.Close()
		_, _, trunc2, sp2 := c.Snapshot(1, true)
		if !trunc2 || sp2 != ".tmp/tool_call_carrysp.txt" {
			t.Fatalf("poll 2 expected truncated with spoolPath, got trunc=%v sp=%q", trunc2, sp2)
		}
	})
}

func TestOutputCollectorConcurrentWriteSnapshotClose(t *testing.T) {
	ws := openOutputTestWorkspace(t)
	c := newOutputCollector(ws, "oc_race", "call_race", 200, 64*1024)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 50 {
			c.WriteStdout(bytes.Repeat([]byte("o"), 120))
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			c.WriteStderr(bytes.Repeat([]byte("e"), 120))
		}
	}()
	go func() {
		defer wg.Done()
		for range 15 {
			out, errOut, _, _ := c.Snapshot(200, false)
			if utf8.RuneCountInString(out)+utf8.RuneCountInString(errOut) > 200 {
				t.Errorf("live snapshot exceeded budget")
			}
		}
	}()

	wg.Wait()
	c.Close()

	// Final drain after Close must succeed cleanly.
	out, errOut, _, _ := c.Snapshot(200, true)
	if utf8.RuneCountInString(out)+utf8.RuneCountInString(errOut) > 200 {
		t.Fatalf("final snapshot exceeded budget")
	}
}

func TestOutputCollectorTinyInlineLimit(t *testing.T) {
	c := newOutputCollector(nil, "oc_tiny", "call_tiny", 20, 4096)
	c.WriteStdout([]byte("abcdefghijklmnopqrstuvwxyz0123456789"))
	stdout, _, truncated, spoolPath := c.Snapshot(10, true)
	if !truncated || spoolPath != "" {
		t.Fatalf("expected truncated without spool (nil ws), got truncated=%v spoolPath=%q", truncated, spoolPath)
	}
	if stdout != "abcdefghij" {
		t.Fatalf("tiny limit preview=%q, want %q", stdout, "abcdefghij")
	}
}
