package sandbox

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

// Keep enough bytes at either end for an entire preview, including a
// possibly incomplete final rune. Compaction only drops the omitted middle.
const streamKeepBytes = protocol.MaxInlineChars*utf8.UTFMax + utf8.UTFMax - 1

type streamCapture struct {
	data    []byte
	runes   int64
	pending int
}

func (s *streamCapture) append(p []byte) {
	start := len(s.data) - s.pending
	s.data = append(s.data, p...)
	end := len(s.data)
	for i := end - 1; i >= max(start, end-utf8.UTFMax+1); i-- {
		if utf8.RuneStart(s.data[i]) {
			if !utf8.FullRune(s.data[i:]) {
				end = i
			}
			break
		}
	}
	s.runes += int64(utf8.RuneCount(s.data[start:end]))
	s.pending = len(s.data) - end

	// Leave room for one window of new writes between suffix copies.
	if len(s.data) > 3*streamKeepBytes {
		s.data = append(s.data[:streamKeepBytes], s.data[len(s.data)-streamKeepBytes:]...)
	}
}

func (s *streamCapture) count(final bool) int64 {
	if final {
		// At EOF each incomplete byte decodes as one replacement rune.
		return s.runes + int64(s.pending)
	}
	return s.runes
}

func (s *streamCapture) take(limit int64, detail string, final bool) string {
	total, data, pending := s.count(final), s.data, s.pending
	*s = streamCapture{}
	if !final && pending != 0 {
		end := len(data) - pending
		s.data = slices.Clone(data[end:])
		s.pending = pending
		data = data[:end]
	}
	if total <= limit {
		return string(data)
	}

	// Reserve the widest possible omission count once. The two streams
	// share the preview, each keeping 60% head and 40% tail after the marker.
	marker := func(n int64) string {
		return fmt.Sprintf("\n... [omitted %d chars%s] ...\n", n, detail)
	}
	keep := limit - int64(utf8.RuneCountInString(marker(total)))
	head := keep * 6 / 10
	tail := keep - head
	runes := []rune(string(data))
	return string(runes[:head]) + marker(total-keep) + string(runes[int64(len(runes))-tail:])
}

// Only the incomplete bytes at the ends of the two streams can cross a
// poll boundary. Preserve their arrival order and coverage in the raw spool.
type pendingByte struct {
	stream *streamCapture
	value  byte
	offset int64
}

type outputCollector struct {
	ws             *Workspace
	chatID, callID string

	mu             sync.Mutex
	closed         bool
	stdout, stderr streamCapture
	pending        []pendingByte
	buffered       []byte
	spoolFile      *os.File
	spoolPath      string
	spoolErr       error
	spoolWritten   int64
	spoolCapped    bool
	pollSaved      int64
}

func newOutputCollector(ws *Workspace, chatID, callID string) *outputCollector {
	return &outputCollector{ws: ws, chatID: chatID, callID: callID}
}

func (c *outputCollector) WriteStdout(p []byte) { c.write(&c.stdout, p) }
func (c *outputCollector) WriteStderr(p []byte) { c.write(&c.stderr, p) }

func (c *outputCollector) HasUnread() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stdout.runes+c.stderr.runes > 0
}

func (c *outputCollector) spooling() bool {
	return c.spoolPath != "" || c.spoolErr != nil
}

func (c *outputCollector) write(s *streamCapture, p []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(p) == 0 {
		return
	}

	s.append(p)
	if !c.spooling() && c.stdout.runes+c.stderr.runes > protocol.MaxInlineChars {
		c.openSpool()
	}
	offset := int64(len(c.buffered))
	if c.spooling() {
		offset = c.spoolWritten
		c.writeSpool(p)
	} else {
		c.buffered = append(c.buffered, p...)
	}

	if s.pending <= len(p) {
		c.pending = slices.DeleteFunc(c.pending, func(b pendingByte) bool { return b.stream == s })
	}
	for i := max(0, len(p)-s.pending); i < len(p); i++ {
		c.pending = append(c.pending, pendingByte{s, p[i], offset + int64(i)})
	}
}

func (c *outputCollector) Snapshot(final bool) (stdout, stderr string, truncated bool, spoolPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out, errOut := c.stdout.count(final), c.stderr.count(final)
	truncated = out+errOut > protocol.MaxInlineChars
	if truncated && !c.spooling() {
		// A dangling rune at EOF can push the last preview over the limit.
		c.openSpool()
		if c.closed {
			c.closeSpool()
		}
	}

	saved := c.pollSaved
	c.buffered, c.pollSaved = nil, 0
	if final {
		c.pending = nil
	} else {
		for i, b := range c.pending {
			if !c.spooling() {
				c.pending[i].offset = int64(len(c.buffered))
				c.buffered = append(c.buffered, b.value)
			} else if b.offset < c.spoolWritten {
				c.pollSaved++
				saved--
			}
		}
	}
	var detail string
	if truncated {
		spoolPath, detail = c.spoolNotice(saved)
	}
	// Reserve half for stderr when both are large. A short stream gives
	// the rest of its share to the other.
	outLimit := min(out, protocol.MaxInlineChars-min(errOut, protocol.MaxInlineChars/2))
	return c.stdout.take(outLimit, detail, final),
		c.stderr.take(protocol.MaxInlineChars-outLimit, detail, final), truncated, spoolPath
}

func (c *outputCollector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.closeSpool()
}

func (c *outputCollector) openSpool() {
	c.spoolFile, c.spoolPath, c.spoolErr = c.ws.CreateSpoolFile(c.chatID, c.callID)
	c.writeSpool(c.buffered)
	c.buffered = nil
}

func (c *outputCollector) closeSpool() {
	if c.spoolFile != nil {
		if err := c.spoolFile.Close(); c.spoolErr == nil {
			c.spoolErr = err
		}
		c.spoolFile = nil
	}
}

func (c *outputCollector) writeSpool(p []byte) {
	remaining := protocol.MaxSpoolBytes - c.spoolWritten
	if remaining == 0 {
		c.spoolCapped = true
		return
	}
	if c.spoolFile == nil || len(p) == 0 {
		return
	}
	n, err := c.spoolFile.Write(p[:min(int64(len(p)), remaining)])
	c.spoolWritten += int64(n)
	c.pollSaved += int64(n)
	if err != nil {
		c.spoolErr = err
	} else if n < len(p) {
		c.spoolCapped = true
	}
	if err != nil || c.spoolWritten == protocol.MaxSpoolBytes {
		c.closeSpool()
	}
}

func (c *outputCollector) spoolNotice(saved int64) (path, detail string) {
	switch {
	case saved == 0 && c.spoolErr != nil:
		return "", "; spool unavailable"
	case saved == 0:
		return "", "; spool cap reached"
	case c.spoolErr != nil:
		return c.spoolPath, fmt.Sprintf("; partial output saved at %s (spool write error)", c.spoolPath)
	case c.spoolCapped:
		return c.spoolPath, fmt.Sprintf("; partial output saved at %s (capped at %d bytes)", c.spoolPath, protocol.MaxSpoolBytes)
	default:
		return c.spoolPath, "; full output saved at " + c.spoolPath
	}
}
