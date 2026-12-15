package sandbox

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

// streamKeepBytes holds a full MaxInlineChars stream of 4-byte UTF-8 runes plus
// up to utf8.UTFMax-1 trailing incomplete bytes so a live poll at the exact
// inline boundary never prematurely overflows into head+tail/spool mode.
const streamKeepBytes = protocol.MaxInlineChars*utf8.UTFMax + (utf8.UTFMax - 1)

type pendingByte struct {
	isStdout bool
	value    byte
	offset   int64
}

// outputCollector captures stdout and stderr for a single command/session with
// strictly bounded memory, lazy B-side spooling to .tmp/tool_<call_id>.txt
// clamped to maxSpoolBytes, and UTF-8-safe head+tail preview rendering.
//
// Interactive polling policy:
//   - While unread output fits within inline limits, no spool file is created
//     and small polls are returned verbatim inline.
//   - Once any unread interval overflows, output from that interval onward is
//     spooled in exact write arrival order up to maxSpoolBytes.
//   - Non-final snapshots hold back incomplete trailing UTF-8 byte sequences
//     so multi-byte characters split across live polls are never corrupted.
type outputCollector struct {
	ws               *Workspace
	chatID           string
	callID           string
	inlineLimitRunes int
	maxSpoolBytes    int64

	mu           sync.Mutex
	closed       bool
	stdout       streamCapture
	stderr       streamCapture
	preSpool     []byte        // arrival-ordered raw bytes for current unread interval before spool opens
	pendingOrder []pendingByte // arrival-ordered incomplete trailing UTF-8 bytes across both streams
	spoolAttempt bool
	spoolFile    *os.File
	spoolPath    string
	spoolWritten int64
	spoolCapped  bool
	spoolErr     error
	pollSaved    int64
}

func inlineLimit(chars int) int {
	if chars <= 0 || chars > protocol.MaxInlineChars {
		return protocol.MaxInlineChars
	}
	return chars
}

func newOutputCollector(ws *Workspace, chatID, callID string, inlineLimitRunes int, maxSpoolBytes int64) *outputCollector {
	if maxSpoolBytes <= 0 || maxSpoolBytes > protocol.MaxSpoolBytes {
		maxSpoolBytes = protocol.MaxSpoolBytes
	}
	return &outputCollector{
		ws:               ws,
		chatID:           chatID,
		callID:           callID,
		inlineLimitRunes: inlineLimit(inlineLimitRunes),
		maxSpoolBytes:    maxSpoolBytes,
	}
}

// WriteStdout records a chunk of stdout bytes. Late writes after Close are
// ignored. Spool errors or cap exhaustion never block draining.
func (c *outputCollector) WriteStdout(p []byte) {
	c.writeStream(true, p)
}

// WriteStderr records a chunk of stderr bytes. Late writes after Close are
// ignored. Spool errors or cap exhaustion never block draining.
func (c *outputCollector) WriteStderr(p []byte) {
	c.writeStream(false, p)
}

// SpoolErr returns the first filesystem error encountered while creating or
// writing the spool file, if any.
func (c *outputCollector) SpoolErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.spoolErr
}

// HasUnread reports whether at least one complete rune of unread stdout or
// stderr is ready for a live (non-final) Snapshot.
func (c *outputCollector) HasUnread() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stdout.snapshotRunes(false)+c.stderr.snapshotRunes(false) > 0
}

func (c *outputCollector) writeStream(isStdout bool, p []byte) {
	if len(p) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	s := &c.stderr
	if isStdout {
		s = &c.stdout
	}

	s.append(p)
	// Count only completed runes during streaming so a split multibyte UTF-8
	// sequence does not prematurely open a spool file; final Snapshot still
	// accounts for any genuinely dangling EOF bytes.
	if !c.spoolAttempt && c.stdout.totalRunes+c.stderr.totalRunes > int64(c.inlineLimitRunes) {
		c.openSpoolLocked()
	}
	offset := int64(len(c.preSpool))
	if c.spoolAttempt {
		offset = c.spoolWritten
		c.writeSpoolLocked(p)
	} else {
		c.preSpool = append(c.preSpool, p...)
	}
	c.updatePendingOrderLocked(isStdout, p, s.pendingLen, offset)
}

// Snapshot returns unread stdout and stderr bounded to maxInlineChars runes,
// lazily spooling if truncation is required, and resets the unread buffers for
// subsequent interactive polls. When final is false (live poll), incomplete
// trailing UTF-8 sequences are held back for the next poll.
func (c *outputCollector) Snapshot(maxInlineChars int, final bool) (stdout, stderr string, truncated bool, spoolPath string) {
	maxInlineChars = inlineLimit(maxInlineChars)

	c.mu.Lock()
	defer c.mu.Unlock()

	outRunes := c.stdout.snapshotRunes(final)
	errRunes := c.stderr.snapshotRunes(final)

	if outRunes+errRunes <= int64(maxInlineChars) && c.stdout.isRaw() && c.stderr.isRaw() {
		stdout = c.stdout.rawSnapshot(final)
		stderr = c.stderr.rawSnapshot(final)
		c.resetPollLocked(final)
		return stdout, stderr, false, ""
	}

	if !c.spoolAttempt {
		c.openSpoolLocked()
	}

	sp, spNote := c.spoolNoticeLocked(final)
	outBudget, errBudget := allocateRuneBudgets(outRunes, errRunes, maxInlineChars)

	var outTrunc, errTrunc bool
	stdout, outTrunc = c.stdout.render(outBudget, spNote, final)
	stderr, errTrunc = c.stderr.render(errBudget, spNote, final)
	truncated = outTrunc || errTrunc
	if truncated {
		spoolPath = sp
	}

	c.resetPollLocked(final)
	return stdout, stderr, truncated, spoolPath
}

func (c *outputCollector) updatePendingOrderLocked(isStdout bool, p []byte, pending int, offset int64) {
	if pending <= len(p) {
		c.pendingOrder = slices.DeleteFunc(c.pendingOrder, func(prev pendingByte) bool {
			return prev.isStdout == isStdout
		})
	}
	for index := max(0, len(p)-pending); index < len(p); index++ {
		c.pendingOrder = append(c.pendingOrder, pendingByte{isStdout, p[index], offset + int64(index)})
	}
}

func (c *outputCollector) pendingSavedLocked() int64 {
	var saved int64
	for _, pending := range c.pendingOrder {
		if pending.offset < c.spoolWritten {
			saved++
		}
	}
	return saved
}

func (c *outputCollector) resetPollLocked(final bool) {
	c.stdout.resetAfterSnapshot(final)
	c.stderr.resetAfterSnapshot(final)
	c.pollSaved = 0
	c.preSpool = nil
	if final {
		c.pendingOrder = nil
		return
	}

	// Preserve spool coverage for already-spooled incomplete UTF-8 bytes carried
	// into the next poll so later truncation still exposes the saved spool path.
	if c.spoolAttempt {
		c.pollSaved = c.pendingSavedLocked()
		return
	}
	for index := range c.pendingOrder {
		pending := &c.pendingOrder[index]
		pending.offset = int64(index)
		c.preSpool = append(c.preSpool, pending.value)
	}
}

// Close marks the collector terminal (ignoring subsequent writes) and closes
// any open spool file.
func (c *outputCollector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closed = true
	c.closeSpoolLocked()
}

func (c *outputCollector) closeSpoolLocked() {
	if c.spoolFile != nil {
		if err := c.spoolFile.Close(); err != nil && c.spoolErr == nil {
			c.spoolErr = err
		}
		c.spoolFile = nil
	}
}

func (c *outputCollector) openSpoolLocked() {
	c.spoolAttempt = true
	buffered := c.preSpool
	c.preSpool = nil
	if c.ws == nil {
		return
	}
	c.spoolFile, c.spoolPath, c.spoolErr = c.ws.CreateSpoolFile(c.chatID, c.callID)
	c.writeSpoolLocked(buffered)

	// If Close() already ran (e.g., final Snapshot requested a tighter limit),
	// close the newly created spool FD immediately after flushing.
	if c.closed {
		c.closeSpoolLocked()
	}
}

func (c *outputCollector) writeSpoolLocked(p []byte) {
	if len(p) == 0 {
		return
	}
	remaining := c.maxSpoolBytes - c.spoolWritten
	if remaining == 0 {
		c.spoolCapped = true
		return
	}
	if c.spoolFile == nil {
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
	if err != nil || c.spoolWritten == c.maxSpoolBytes {
		c.closeSpoolLocked()
	}
}

// spoolNoticeLocked returns the honest spoolPath (empty if none of this poll's
// bytes were written to disk) and the marker detail string.
func (c *outputCollector) spoolNoticeLocked(final bool) (spoolPath string, detail string) {
	saved := c.pollSaved
	if !final {
		saved -= c.pendingSavedLocked()
	}
	if c.spoolPath == "" || saved == 0 {
		if c.spoolErr != nil {
			return "", "; spool unavailable"
		}
		if c.spoolCapped {
			return "", "; spool cap reached"
		}
		return "", ""
	}
	if c.spoolErr != nil {
		return c.spoolPath, fmt.Sprintf("; partial output saved at %s (spool write error)", c.spoolPath)
	}
	if c.spoolCapped {
		return c.spoolPath, fmt.Sprintf("; partial output saved at %s (capped at %d bytes)", c.spoolPath, c.maxSpoolBytes)
	}
	return c.spoolPath, fmt.Sprintf("; full output saved at %s", c.spoolPath)
}

func allocateRuneBudgets(outRunes, errRunes int64, total int) (int, int) {
	if errRunes == 0 {
		return total, 0
	}
	if outRunes == 0 {
		return 0, total
	}
	half := int64(total / 2)
	if outRunes <= half {
		return int(outRunes), total - int(outRunes)
	}
	if errRunes <= half {
		return total - int(errRunes), int(errRunes)
	}
	return total - int(half), int(half)
}

// streamCapture stores exact bytes while within streamKeepBytes, and switches to a
// fixed-size head + tail ring buffer once exceeded.
type streamCapture struct {
	head       []byte
	tail       []byte
	tailPos    int
	totalRunes int64
	pendingLen int
	pending    [utf8.UTFMax]byte
}

func (s *streamCapture) isRaw() bool {
	return s.tail == nil
}

func (s *streamCapture) rawSnapshot(final bool) string {
	if !final {
		return string(s.head[:len(s.head)-s.pendingLen])
	}
	return string(s.head)
}

func (s *streamCapture) resetAfterSnapshot(final bool) {
	if final || s.pendingLen == 0 {
		*s = streamCapture{}
		return
	}
	*s = streamCapture{
		head:       slices.Clone(s.pending[:s.pendingLen]),
		pendingLen: s.pendingLen,
		pending:    s.pending,
	}
}

func (s *streamCapture) append(p []byte) {
	s.countRunes(p)

	if s.isRaw() {
		take := min(streamKeepBytes-len(s.head), len(p))
		s.head = append(s.head, p[:take]...)
		p = p[take:]
		if len(p) == 0 {
			return
		}
		s.tail = make([]byte, streamKeepBytes)
		if len(p) < streamKeepBytes {
			copy(s.tail, s.head)
		}
	}

	if len(p) >= streamKeepBytes {
		copy(s.tail, p[len(p)-streamKeepBytes:])
		s.tailPos = 0
		return
	}
	first := copy(s.tail[s.tailPos:], p)
	copy(s.tail, p[first:])
	s.tailPos = (s.tailPos + len(p)) % streamKeepBytes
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

	complete := trimTrailingIncompleteUTF8(data)
	s.totalRunes += int64(utf8.RuneCount(complete))
	s.pendingLen = copy(s.pending[:], data[len(complete):])
}

func (s *streamCapture) snapshotRunes(final bool) int64 {
	if final {
		// Any incomplete trailing bytes at EOF count as replacement runes
		// (matching utf8.RuneCount / string iteration semantics).
		return s.totalRunes + int64(s.pendingLen)
	}
	return s.totalRunes
}

func (s *streamCapture) tailBytes() []byte {
	if s.isRaw() {
		return s.head
	}
	if s.tailPos == 0 {
		return s.tail
	}
	return slices.Concat(s.tail[s.tailPos:], s.tail[:s.tailPos])
}

func (s *streamCapture) render(limitRunes int, spoolDetail string, final bool) (string, bool) {
	total := s.snapshotRunes(final)
	if total == 0 || limitRunes <= 0 {
		return "", total > 0
	}
	if s.isRaw() && total <= int64(limitRunes) {
		return s.rawSnapshot(final), false
	}

	headSrc := trimTrailingIncompleteUTF8(s.head)
	tailSrc := trimLeadingIncompleteUTF8(s.tailBytes())
	if !final {
		tailSrc = trimTrailingIncompleteUTF8(tailSrc)
	}

	// Estimate marker with a conservative omitted count, then refine once exact
	// head+tail rune counts are chosen.
	marker := formatOmitMarker(max(total-int64(limitRunes), 1), spoolDetail)
	markerRunes := utf8.RuneCountInString(marker)
	if markerRunes >= limitRunes {
		// Tiny caller-specified limit: return a clean prefix within limitRunes.
		return takeFirstRunes(headSrc, limitRunes), true
	}

	avail := limitRunes - markerRunes
	if int64(avail) >= total {
		// Prevent head+tail overlap if a caller requests a larger Snapshot limit
		// after streamCapture already overflowed.
		avail = int(total - 1)
	}
	headBudget := (avail * 6) / 10
	tailBudget := avail - headBudget

	headStr := takeFirstRunes(headSrc, headBudget)
	tailStr := takeLastRunes(tailSrc, tailBudget)

	kept := int64(utf8.RuneCountInString(headStr) + utf8.RuneCountInString(tailStr))
	marker = formatOmitMarker(max(total-kept, 0), spoolDetail)

	// Re-trim tail by a few runes if the refined omitted-count string grew longer.
	for excess := utf8.RuneCountInString(headStr) + utf8.RuneCountInString(marker) + utf8.RuneCountInString(tailStr) - limitRunes; excess > 0; {
		if tailBudget > 0 {
			tailBudget -= min(excess, tailBudget)
			tailStr = takeLastRunes(tailSrc, tailBudget)
		} else if headBudget > 0 {
			headBudget -= min(excess, headBudget)
			headStr = takeFirstRunes(headSrc, headBudget)
		} else {
			return takeFirstRunes(headSrc, limitRunes), true
		}
		kept = int64(utf8.RuneCountInString(headStr) + utf8.RuneCountInString(tailStr))
		marker = formatOmitMarker(max(total-kept, 0), spoolDetail)
		excess = utf8.RuneCountInString(headStr) + utf8.RuneCountInString(marker) + utf8.RuneCountInString(tailStr) - limitRunes
	}

	return headStr + marker + tailStr, true
}

func formatOmitMarker(omitted int64, detail string) string {
	return fmt.Sprintf("\n... [omitted %d chars%s] ...\n", omitted, detail)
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
