package sandbox

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func testCollector(t *testing.T) (*outputCollector, string) {
	t.Helper()
	ws, err := OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	c := newOutputCollector(ws, "chat", "call")
	t.Cleanup(c.Close)
	return c, filepath.Join(ws.RootDir(), "chats", "chat", ".tmp", "tool_call.txt")
}

func TestOutputCollectorSmallNoSpool(t *testing.T) {
	c, path := testCollector(t)
	c.WriteStdout([]byte("hello"))
	c.WriteStderr([]byte("world"))
	c.Close()
	c.WriteStdout([]byte("late"))
	out, stderr, truncated, spool := c.Snapshot(true)
	if out != "hello" || stderr != "world" || truncated || spool != "" || c.spoolErr != nil {
		t.Fatalf("unexpected output: %q %q %t %q %v", out, stderr, truncated, spool, c.spoolErr)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected spool: %v", err)
	}
}

func TestOutputCollectorHeadTailPreviewAndSpoolOrder(t *testing.T) {
	c, path := testCollector(t)
	c.WriteStdout([]byte("already displayed"))
	c.Snapshot(false)
	c.WriteStderr([]byte("err1"))
	c.WriteStdout([]byte("head"))
	c.WriteStderr([]byte("err2"))
	middle := strings.Repeat("A", protocol.MaxInlineChars)
	c.WriteStdout([]byte(middle))
	c.WriteStdout([]byte("tail"))
	c.Close()
	out, stderr, truncated, spool := c.Snapshot(true)
	if !truncated || stderr != "err1err2" || spool != ".tmp/tool_call.txt" ||
		!strings.HasPrefix(out, "head") || !strings.HasSuffix(out, "tail") ||
		!strings.Contains(out, "full output saved at "+spool) || len(out)+len(stderr) > protocol.MaxInlineChars {
		t.Fatalf("wrong preview: %d bytes, stderr=%q, truncated=%t spool=%q", len(out), stderr, truncated, spool)
	}
	head, marker, ok := strings.Cut(out, "\n... [omitted ")
	_, tail, _ := strings.Cut(marker, "] ...\n")
	var omitted int
	if _, err := fmt.Sscanf(marker, "%d chars", &omitted); !ok || err != nil || len(head)+omitted+len(tail) != len("head"+middle+"tail") {
		t.Fatal("inaccurate omission count")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "err1headerr2"+middle+"tail" {
		t.Fatalf("spool lost arrival order or included an earlier poll: %v", err)
	}
}

func TestOutputCollectorMultibyteUTF8AcrossWindows(t *testing.T) {
	c, path := testCollector(t)
	data := []byte("开始" + strings.Repeat("你好世界🚀", 50000) + "结束")
	for pos := 0; pos < len(data); {
		end := min(pos+17, len(data))
		c.WriteStdout(data[pos:end])
		pos = end
	}
	c.Close()
	out, _, truncated, spool := c.Snapshot(true)
	if !truncated || spool == "" || !utf8.ValidString(out) || strings.ContainsRune(out, utf8.RuneError) ||
		!strings.HasPrefix(out, "开始") || !strings.HasSuffix(out, "结束") || utf8.RuneCountInString(out) > protocol.MaxInlineChars {
		t.Fatal("invalid multibyte preview")
	}
	if disk, err := os.ReadFile(path); err != nil || !bytes.Equal(disk, data) {
		t.Fatalf("multi-window spool differs: %v", err)
	}
}

func TestOutputCollectorSplitRunes(t *testing.T) {
	c, path := testCollector(t)
	full := strings.Repeat("🚀", protocol.MaxInlineChars)
	c.WriteStdout([]byte(full))
	c.WriteStderr([]byte("\xe2"))
	c.WriteStdout([]byte("\xf0"))
	out, stderr, truncated, spool := c.Snapshot(false)
	if out != full || stderr != "" || truncated || spool != "" || c.HasUnread() {
		t.Fatal("incomplete runes triggered early truncation")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("spooled before overflow: %v", err)
	}
	c.WriteStderr([]byte("\x82\xac"))
	c.WriteStdout([]byte("\x9f\x9a\x80"))
	padding := strings.Repeat("x", protocol.MaxInlineChars)
	c.WriteStdout([]byte(padding))
	out, stderr, truncated, spool = c.Snapshot(false)
	if !truncated || spool == "" || !strings.HasPrefix(out, "🚀") || stderr != "€" {
		t.Fatal("lost split characters")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "\xe2\xf0\x82\xac\x9f\x9a\x80"+padding {
		t.Fatalf("wrong arrival order for split runes: %v", err)
	}
	c.WriteStdout([]byte("price: \xe2\x82"))
	if out, _, _, _ := c.Snapshot(false); out != "price: " {
		t.Fatal("flushed a partial rune on live poll")
	}
	c.WriteStdout([]byte("\xac10\xe2"))
	if out, _, _, _ := c.Snapshot(false); out != "€10" {
		t.Fatal("lost carried character")
	}
	c.Close()
	if out, _, _, _ := c.Snapshot(true); out != "\xe2" {
		t.Fatalf("lost dangling EOF byte: %x", out)
	}
}

func TestOutputCollectorOverflowAtEOF(t *testing.T) {
	c, path := testCollector(t)
	data := []byte(strings.Repeat("x", protocol.MaxInlineChars) + "\xe2")
	c.WriteStdout(data)
	c.Close()
	_, _, truncated, spool := c.Snapshot(true)
	disk, err := os.ReadFile(path)
	if !truncated || spool == "" || err != nil || !bytes.Equal(data, disk) || c.spoolFile != nil {
		t.Fatalf("dangling EOF byte failed to finalize spool: %v", err)
	}
}

func TestOutputCollectorCombinedStdoutStderrBudget(t *testing.T) {
	c, _ := testCollector(t)
	c.WriteStdout(bytes.Repeat([]byte("O"), protocol.MaxInlineChars))
	c.WriteStderr(bytes.Repeat([]byte("E"), protocol.MaxInlineChars))
	c.Close()
	out, stderr, truncated, spool := c.Snapshot(true)
	if !truncated || spool == "" || len(out) != len(stderr) || len(out)+len(stderr) > protocol.MaxInlineChars ||
		!strings.HasSuffix(out, "O") || !strings.HasSuffix(stderr, "E") {
		t.Fatal("did not share the preview across streams")
	}
}

func fillSpool(c *outputCollector, n int64) {
	chunk := bytes.Repeat([]byte("x"), 32<<10)
	for n > 0 {
		size := min(int64(len(chunk)), n)
		c.WriteStdout(chunk[:size])
		n -= size
	}
}

func TestOutputCollectorSpoolCapAcrossPolls(t *testing.T) {
	c, path := testCollector(t)
	c.WriteStdout([]byte("first"))
	fillSpool(c, protocol.MaxSpoolBytes-int64(len("first")))
	if c.spoolFile != nil || c.spoolCapped || c.spoolErr != nil {
		t.Fatal("full spool should close without reporting lost bytes")
	}
	c.WriteStdout([]byte("last"))
	out, _, truncated, spool := c.Snapshot(false)
	if !truncated || spool == "" || !strings.HasPrefix(out, "first") || !strings.HasSuffix(out, "last") ||
		!strings.Contains(out, "partial output saved") || strings.Contains(out, "full output saved") {
		t.Fatal("inaccurate partial preview")
	}
	fillSpool(c, protocol.MaxInlineChars+1)
	c.Close()
	out, _, truncated, spool = c.Snapshot(true)
	if !truncated || spool != "" || !strings.Contains(out, "spool cap reached") {
		t.Fatal("advertised saved data for a poll beyond the cap")
	}
	if fi, err := os.Stat(path); err != nil || fi.Size() != protocol.MaxSpoolBytes {
		t.Fatalf("incorrect spool size: %v, %v", fi, err)
	}
}

func TestOutputCollectorSpoolCapAcrossSplitRune(t *testing.T) {
	for _, saved := range []int64{0, 1} {
		c, _ := testCollector(t)
		fillSpool(c, protocol.MaxSpoolBytes-saved)
		c.WriteStdout([]byte("\xe2"))
		c.WriteStderr([]byte("\xf0\x9f"))
		c.Snapshot(false)
		c.WriteStderr([]byte("\x9a\x80" + strings.Repeat("z", protocol.MaxInlineChars)))
		if _, _, truncated, path := c.Snapshot(false); !truncated || path != "" {
			t.Fatal("unrelated stderr poll claimed the saved stdout bytes")
		}
		c.WriteStdout([]byte("\x82\xac"))
		c.WriteStderr(bytes.Repeat([]byte("z"), protocol.MaxInlineChars))
		c.Close()
		out, _, truncated, path := c.Snapshot(true)
		if !truncated || out != "€" || (path != "") != (saved != 0) {
			t.Fatalf("saved=%d, out=%q, truncated=%t, path=%q", saved, out, truncated, path)
		}
	}
}

func TestOutputCollectorSpoolFailures(t *testing.T) {
	for _, failWrite := range []bool{false, true} {
		c, _ := testCollector(t)
		file, path, err := c.ws.CreateSpoolFile(c.chatID, c.callID)
		if err != nil {
			t.Fatal(err)
		}
		file.Close()
		if failWrite {
			c.spoolFile, c.spoolPath = file, path
		}
		fillSpool(c, protocol.MaxInlineChars+1)
		c.Close()
		out, _, truncated, spool := c.Snapshot(true)
		if !truncated || spool != "" || c.spoolErr == nil || !strings.Contains(out, "spool unavailable") {
			t.Fatalf("failed write=%t, misreported unusable spool", failWrite)
		}
	}
}

func TestOutputCollectorConcurrentWriteSnapshotClose(t *testing.T) {
	c, _ := testCollector(t)
	var wg sync.WaitGroup
	for _, write := range []func([]byte){c.WriteStdout, c.WriteStderr} {
		wg.Go(func() {
			for range 50 {
				write(bytes.Repeat([]byte("x"), 1024))
			}
		})
	}
	for range 15 {
		out, stderr, _, _ := c.Snapshot(false)
		if len(out)+len(stderr) > protocol.MaxInlineChars {
			t.Fatal("live snapshot exceeded budget")
		}
	}
	wg.Wait()
	c.Close()
	out, stderr, _, _ := c.Snapshot(true)
	if len(out)+len(stderr) > protocol.MaxInlineChars {
		t.Fatal("final snapshot exceeded budget")
	}
}
