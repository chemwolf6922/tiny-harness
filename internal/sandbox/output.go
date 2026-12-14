package sandbox

import (
	"fmt"
	"os"
	"sync"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

// outputCollector captures stdout and stderr for a single command/session with
// strictly bounded memory, lazy B-side spooling to .tmp/tool_<call_id>.txt
// clamped to maxSpoolBytes, and UTF-8-safe head+tail preview rendering.
type outputCollector struct {
	ws               *Workspace
	chatID           string
	callID           string
	inlineLimitRunes int
	maxSpoolBytes    int64

	mu           sync.Mutex
	stdout       streamCapture
	stderr       streamCapture
	spoolAttempt bool
	spoolFile    *os.File
	spoolPath    string
	spoolWritten int64
	spoolClosed  bool
}

func newOutputCollector(ws *Workspace, chatID, callID string, inlineLimitRunes int, maxSpoolBytes int64) *outputCollector {
	keepRunes := inlineLimitRunes
	if keepRunes <= 0 || keepRunes > protocol.MaxInlineChars {
		keepRunes = protocol.MaxInlineChars
	}
	if maxSpoolBytes <= 0 || maxSpoolBytes > protocol.MaxSpoolBytes {
		maxSpoolBytes = protocol.MaxSpoolBytes
	}
	return &outputCollector{
		ws:               ws,
		chatID:           chatID,
		callID:           callID,
		inlineLimitRunes: keepRunes,
		maxSpoolBytes:    maxSpoolBytes,
		stdout:           newStreamCapture(keepRunes),
		stderr:           newStreamCapture(keepRunes),
	}
}

// WriteStdout records a chunk of stdout bytes. It never blocks on spool failure
// or spool-cap exhaustion so pipe/PTY readers always continue draining.
func (c *outputCollector) WriteStdout(p []byte) {
	c.writeStream(true, p)
}

// WriteStderr records a chunk of stderr bytes. It never blocks on spool failure
// or spool-cap exhaustion so pipe readers always continue draining.
func (c *outputCollector) WriteStderr(p []byte) {
	c.writeStream(false, p)
}

func (c *outputCollector) writeStream(isStdout bool, p []byte) {
	if len(p) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	s := &c.stderr
	if isStdout {
		s = &c.stdout
	}

	// If this write will push s out of raw mode, open the spool file and flush
	// existing raw bytes from both streams before s discards its raw slice.
	if !c.spoolAttempt && !c.spoolClosed && len(s.raw)+len(p) > s.keepBytes {
		c.openSpoolLocked()
	}

	s.append(p)

	if c.spoolAttempt {
		c.writeSpoolLocked(p)
		return
	}
	if !c.spoolClosed && c.stdout.finalTotalRunes()+c.stderr.finalTotalRunes() > c.inlineLimitRunes {
		c.openSpoolLocked()
	}
}

// Snapshot returns unread stdout and stderr bounded to maxInlineChars runes,
// lazily spooling if truncation is required, and resets the unread buffers for
// subsequent interactive polls.
func (c *outputCollector) Snapshot(maxInlineChars int) (stdout, stderr string, truncated bool, spoolPath string) {
	if maxInlineChars <= 0 || maxInlineChars > protocol.MaxInlineChars {
		maxInlineChars = protocol.MaxInlineChars
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	outRunes := c.stdout.finalTotalRunes()
	errRunes := c.stderr.finalTotalRunes()

	if outRunes+errRunes <= maxInlineChars && c.stdout.isRaw() && c.stderr.isRaw() {
		stdout = string(c.stdout.raw)
		stderr = string(c.stderr.raw)
		c.stdout.reset()
		c.stderr.reset()
		return stdout, stderr, false, ""
	}

	if !c.spoolAttempt {
		c.openSpoolLocked()
	}

	sp := c.spoolPath
	outBudget, errBudget := allocateRuneBudgets(outRunes, errRunes, maxInlineChars)

	var outTrunc, errTrunc bool
	stdout, outTrunc = c.stdout.render(outBudget, sp)
	stderr, errTrunc = c.stderr.render(errBudget, sp)
	truncated = outTrunc || errTrunc
	if truncated {
		spoolPath = sp
	}

	c.stdout.reset()
	c.stderr.reset()
	return stdout, stderr, truncated, spoolPath
}

// Close closes the spool file if one was opened.
func (c *outputCollector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.spoolClosed {
		return
	}
	c.spoolClosed = true
	if c.spoolFile != nil {
		_ = c.spoolFile.Close()
		c.spoolFile = nil
	}
}

// openSpoolLocked creates .tmp/tool_<call_id>.txt once and flushes any raw
// bytes buffered so far across stdout and stderr.
func (c *outputCollector) openSpoolLocked() {
	c.spoolAttempt = true
	if c.ws == nil {
		return
	}
	f, rel, err := c.ws.CreateSpoolFile(c.chatID, c.callID)
	if err != nil {
		return
	}
	c.spoolFile = f
	c.spoolPath = rel

	c.writeSpoolLocked(c.stdout.raw)
	c.writeSpoolLocked(c.stderr.raw)

	// If Close() already ran (e.g., Snapshot requested a tighter limit after
	// process exit), close the newly created spool FD immediately.
	if c.spoolClosed && c.spoolFile != nil {
		_ = c.spoolFile.Close()
		c.spoolFile = nil
	}
}

func (c *outputCollector) writeSpoolLocked(p []byte) {
	if c.spoolFile == nil || len(p) == 0 || c.spoolWritten >= c.maxSpoolBytes {
		return
	}
	remaining := c.maxSpoolBytes - c.spoolWritten
	toWrite := p
	if int64(len(toWrite)) > remaining {
		toWrite = toWrite[:remaining]
	}
	n, err := c.spoolFile.Write(toWrite)
	c.spoolWritten += int64(n)
	if err != nil {
		// Stop further writes on I/O error (e.g., ENOSPC) while continuing to drain pipes.
		_ = c.spoolFile.Close()
		c.spoolFile = nil
	}
}

func allocateRuneBudgets(outRunes, errRunes, total int) (int, int) {
	if errRunes == 0 {
		return total, 0
	}
	if outRunes == 0 {
		return 0, total
	}
	half := total / 2
	if outRunes <= half {
		return outRunes, total - outRunes
	}
	if errRunes <= half {
		return total - errRunes, errRunes
	}
	return total - half, half
}

// streamCapture stores exact bytes while within its bounded raw budget, and
// switches to a fixed-size head + tail ring buffer once exceeded.
type streamCapture struct {
	keepBytes  int
	raw        []byte
	overflowed bool

	head       []byte
	tail       []byte
	tailPos    int
	tailFull   bool
	totalRunes int
	pendingLen int
	pending    [utf8.UTFMax]byte
}

func newStreamCapture(keepRunes int) streamCapture {
	keepBytes := keepRunes * utf8.UTFMax
	if keepBytes < 1024 {
		keepBytes = 1024
	}
	return streamCapture{
		keepBytes: keepBytes,
	}
}

func (s *streamCapture) isRaw() bool {
	return !s.overflowed
}

func (s *streamCapture) reset() {
	s.raw = nil
	s.overflowed = false
	s.head = nil
	s.tail = nil
	s.tailPos = 0
	s.tailFull = false
	s.totalRunes = 0
	s.pendingLen = 0
}

func (s *streamCapture) append(p []byte) {
	s.countRunes(p)

	if !s.overflowed {
		if len(s.raw)+len(p) <= s.keepBytes {
			s.raw = append(s.raw, p...)
			return
		}
		// Transition from raw mode to bounded head+tail mode.
		s.overflowed = true
		s.head = make([]byte, 0, s.keepBytes)
		s.tail = make([]byte, s.keepBytes)
		s.appendHeadTail(s.raw)
		s.raw = nil
	}

	s.appendHeadTail(p)
}

func (s *streamCapture) appendHeadTail(p []byte) {
	if len(s.head) < s.keepBytes {
		take := s.keepBytes - len(s.head)
		if take > len(p) {
			take = len(p)
		}
		s.head = append(s.head, p[:take]...)
	}

	if len(p) >= s.keepBytes {
		copy(s.tail, p[len(p)-s.keepBytes:])
		s.tailPos = 0
		s.tailFull = true
		return
	}

	first := s.keepBytes - s.tailPos
	if first >= len(p) {
		copy(s.tail[s.tailPos:], p)
		s.tailPos += len(p)
		if s.tailPos == s.keepBytes {
			s.tailPos = 0
			s.tailFull = true
		}
		return
	}

	copy(s.tail[s.tailPos:], p[:first])
	rest := p[first:]
	copy(s.tail, rest)
	s.tailPos = len(rest)
	s.tailFull = true
}

func (s *streamCapture) countRunes(p []byte) {
	data := p
	if s.pendingLen > 0 {
		// Combine up to UTFMax-1 carried bytes with the start of p.
		var comb [utf8.UTFMax * 2]byte
		n := copy(comb[:], s.pending[:s.pendingLen])
		take := min(len(data), utf8.UTFMax)
		n += copy(comb[n:], data[:take])
		consumed := 0
		for consumed < s.pendingLen {
			if !utf8.FullRune(comb[consumed:n]) {
				// Still not enough bytes for a full rune (very small chunk).
				s.pendingLen = copy(s.pending[:], comb[consumed:n])
				return
			}
			_, size := utf8.DecodeRune(comb[consumed:n])
			s.totalRunes++
			consumed += size
		}
		data = data[consumed-s.pendingLen:]
		s.pendingLen = 0
	}

	for len(data) > 0 {
		if len(data) < utf8.UTFMax && !utf8.FullRune(data) {
			s.pendingLen = copy(s.pending[:], data)
			return
		}
		_, size := utf8.DecodeRune(data)
		s.totalRunes++
		data = data[size:]
	}
}

func (s *streamCapture) finalTotalRunes() int {
	// Any incomplete trailing bytes at snapshot time count as replacement runes
	// (matching utf8.RuneCount / string iteration semantics).
	return s.totalRunes + s.pendingLen
}

func (s *streamCapture) tailBytes() []byte {
	if !s.overflowed {
		return s.raw
	}
	if !s.tailFull {
		return s.tail[:s.tailPos]
	}
	out := make([]byte, s.keepBytes)
	n := copy(out, s.tail[s.tailPos:])
	copy(out[n:], s.tail[:s.tailPos])
	return out
}

func (s *streamCapture) headBytes() []byte {
	if !s.overflowed {
		return s.raw
	}
	return s.head
}

func (s *streamCapture) render(limitRunes int, spoolPath string) (string, bool) {
	total := s.finalTotalRunes()
	if total == 0 || limitRunes <= 0 {
		return "", total > 0
	}
	if !s.overflowed && total <= limitRunes {
		return string(s.raw), false
	}

	headSrc := trimTrailingIncompleteUTF8(s.headBytes())
	tailSrc := trimLeadingIncompleteUTF8(s.tailBytes())

	// Estimate marker with a conservative omitted count, then refine once exact
	// head+tail rune counts are chosen.
	marker := formatOmitMarker(max(total-limitRunes, 1), spoolPath)
	markerRunes := utf8.RuneCountInString(marker)
	if markerRunes >= limitRunes {
		// Tiny caller-specified limit: return a clean prefix within limitRunes.
		return takeFirstRunes(headSrc, limitRunes), true
	}

	avail := limitRunes - markerRunes
	if avail >= total {
		// Prevent head+tail overlap if a caller requests a larger Snapshot limit
		// than the initial inline limit after streamCapture already overflowed.
		avail = total - 1
	}
	headBudget := (avail * 6) / 10
	tailBudget := avail - headBudget

	headStr := takeFirstRunes(headSrc, headBudget)
	tailStr := takeLastRunes(tailSrc, tailBudget)

	kept := utf8.RuneCountInString(headStr) + utf8.RuneCountInString(tailStr)
	omitted := max(total-kept, 0)
	marker = formatOmitMarker(omitted, spoolPath)

	// Re-trim tail by a few runes if the refined omitted-count string grew longer.
	for excess := utf8.RuneCountInString(headStr) + utf8.RuneCountInString(marker) + utf8.RuneCountInString(tailStr) - limitRunes; excess > 0; {
		if tailBudget > 0 {
			drop := min(excess, tailBudget)
			tailBudget -= drop
			tailStr = takeLastRunes(tailSrc, tailBudget)
		} else if headBudget > 0 {
			drop := min(excess, headBudget)
			headBudget -= drop
			headStr = takeFirstRunes(headSrc, headBudget)
		} else {
			return takeFirstRunes(headSrc, limitRunes), true
		}
		kept = utf8.RuneCountInString(headStr) + utf8.RuneCountInString(tailStr)
		omitted = max(total-kept, 0)
		marker = formatOmitMarker(omitted, spoolPath)
		excess = utf8.RuneCountInString(headStr) + utf8.RuneCountInString(marker) + utf8.RuneCountInString(tailStr) - limitRunes
	}

	return headStr + marker + tailStr, true
}

func formatOmitMarker(omitted int, spoolPath string) string {
	if spoolPath != "" {
		return fmt.Sprintf("\n... [omitted %d chars; full output saved at %s] ...\n", omitted, spoolPath)
	}
	return fmt.Sprintf("\n... [omitted %d chars] ...\n", omitted)
}

func trimTrailingIncompleteUTF8(b []byte) []byte {
	// Walk back at most UTFMax-1 bytes to drop a trailing cut multi-byte sequence.
	for trim := 1; trim < utf8.UTFMax && trim <= len(b); trim++ {
		tail := b[len(b)-trim:]
		if utf8.RuneStart(tail[0]) {
			if !utf8.FullRune(tail) {
				return b[:len(b)-trim]
			}
			return b
		}
	}
	return b
}

func trimLeadingIncompleteUTF8(b []byte) []byte {
	// Drop at most UTFMax-1 leading UTF-8 continuation bytes left over after a ring wrap.
	dropped := 0
	for len(b) > 0 && dropped < utf8.UTFMax-1 && !utf8.RuneStart(b[0]) {
		b = b[1:]
		dropped++
	}
	return b
}

func takeFirstRunes(b []byte, n int) string {
	if n <= 0 || len(b) == 0 {
		return ""
	}
	idx := 0
	for count := 0; count < n && idx < len(b); count++ {
		_, size := utf8.DecodeRune(b[idx:])
		idx += size
	}
	return string(b[:idx])
}

func takeLastRunes(b []byte, n int) string {
	if n <= 0 || len(b) == 0 {
		return ""
	}
	idx := len(b)
	for count := 0; count < n && idx > 0; count++ {
		_, size := utf8.DecodeLastRune(b[:idx])
		idx -= size
	}
	return string(b[idx:])
}
