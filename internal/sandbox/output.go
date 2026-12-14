package sandbox

import (
	"fmt"
	"os"
	"sync"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

// streamKeepBytes holds a full MaxInlineChars stream of 4-byte UTF-8 runes plus
// up to utf8.UTFMax-1 trailing incomplete bytes so a live poll at the exact
// inline boundary never prematurely overflows into head+tail/spool mode.
const streamKeepBytes = protocol.MaxInlineChars*utf8.UTFMax + (utf8.UTFMax - 1)

type pendingByte struct {
	isStdout    bool
	b           byte
	spooled     bool
	preSpoolOff int // byte offset in preSpool while !spoolAttempt; -1 once flushed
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

	mu               sync.Mutex
	closed           bool
	stdout           streamCapture
	stderr           streamCapture
	preSpool         []byte        // arrival-ordered raw bytes for current unread interval before spool opens
	pendingOrder     []pendingByte // arrival-ordered incomplete trailing UTF-8 bytes across both streams
	spoolAttempt     bool
	spoolFile        *os.File
	spoolPath        string
	spoolWritten     int64
	spoolCapped      bool
	spoolErr         error
	pollSpooledBytes int64
}

func newOutputCollector(ws *Workspace, chatID, callID string, inlineLimitRunes int, maxSpoolBytes int64) *outputCollector {
	limitRunes := inlineLimitRunes
	if limitRunes <= 0 || limitRunes > protocol.MaxInlineChars {
		limitRunes = protocol.MaxInlineChars
	}
	if maxSpoolBytes <= 0 || maxSpoolBytes > protocol.MaxSpoolBytes {
		maxSpoolBytes = protocol.MaxSpoolBytes
	}
	return &outputCollector{
		ws:               ws,
		chatID:           chatID,
		callID:           callID,
		inlineLimitRunes: limitRunes,
		maxSpoolBytes:    maxSpoolBytes,
		stdout:           newStreamCapture(streamKeepBytes),
		stderr:           newStreamCapture(streamKeepBytes),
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

	if !c.spoolAttempt && len(c.preSpool)+len(p) > streamKeepBytes*2 {
		c.openSpoolLocked()
	}

	s.append(p)

	if c.spoolAttempt {
		written := c.writeSpoolLocked(p)
		c.updatePendingOrderLocked(isStdout, p, s.pendingLen, -1, written)
		return
	}

	baseOff := len(c.preSpool)
	c.preSpool = append(c.preSpool, p...)
	c.updatePendingOrderLocked(isStdout, p, s.pendingLen, baseOff, 0)
	// Count only completed runes during streaming so a split multibyte UTF-8
	// sequence does not prematurely open a spool file; final Snapshot still
	// accounts for any genuinely dangling EOF bytes.
	if c.stdout.totalRunes+c.stderr.totalRunes > int64(c.inlineLimitRunes) {
		c.openSpoolLocked()
	}
}

// Snapshot returns unread stdout and stderr bounded to maxInlineChars runes,
// lazily spooling if truncation is required, and resets the unread buffers for
// subsequent interactive polls. When final is false (live poll), incomplete
// trailing UTF-8 sequences are held back for the next poll.
func (c *outputCollector) Snapshot(maxInlineChars int, final bool) (stdout, stderr string, truncated bool, spoolPath string) {
	if maxInlineChars <= 0 || maxInlineChars > protocol.MaxInlineChars {
		maxInlineChars = protocol.MaxInlineChars
	}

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

	sp, spNote := c.spoolNoticeLocked()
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

func (c *outputCollector) updatePendingOrderLocked(isStdout bool, p []byte, newPending, baseOff, spooledLen int) {
	oldCount := 0
	for _, pb := range c.pendingOrder {
		if pb.isStdout == isStdout {
			oldCount++
		}
	}
	keepOld := 0
	if newPending > len(p) {
		keepOld = newPending - len(p)
	}
	dropOld := max(oldCount-keepOld, 0)

	if dropOld > 0 {
		out := c.pendingOrder[:0]
		for _, pb := range c.pendingOrder {
			if pb.isStdout == isStdout && dropOld > 0 {
				dropOld--
				continue
			}
			out = append(out, pb)
		}
		c.pendingOrder = out
	}

	addFromP := min(len(p), newPending)
	start := len(p) - addFromP
	for j := start; j < len(p); j++ {
		pb := pendingByte{
			isStdout:    isStdout,
			b:           p[j],
			preSpoolOff: -1,
		}
		if baseOff >= 0 {
			pb.preSpoolOff = baseOff + j
		} else {
			pb.spooled = j < spooledLen
		}
		c.pendingOrder = append(c.pendingOrder, pb)
	}
}

func (c *outputCollector) resetPollLocked(final bool) {
	c.stdout.resetAfterSnapshot(final)
	c.stderr.resetAfterSnapshot(final)
	c.pollSpooledBytes = 0
	if final {
		c.pendingOrder = c.pendingOrder[:0]
		if !c.spoolAttempt {
			c.preSpool = nil
		}
		return
	}

	if !c.spoolAttempt {
		c.preSpool = nil
		if len(c.pendingOrder) > 0 {
			c.preSpool = make([]byte, len(c.pendingOrder))
			for i := range c.pendingOrder {
				c.preSpool[i] = c.pendingOrder[i].b
				c.pendingOrder[i].preSpoolOff = i
			}
		}
		return
	}

	// Preserve spool coverage for already-spooled incomplete UTF-8 bytes carried
	// into the next poll so later truncation still exposes the saved spool path.
	for _, pb := range c.pendingOrder {
		if pb.spooled {
			c.pollSpooledBytes++
		}
	}
}

// Close marks the collector terminal (ignoring subsequent writes) and closes
// any open spool file.
func (c *outputCollector) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}
	c.closed = true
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
	clearPendingOffsets := func(written int) {
		for i := range c.pendingOrder {
			if c.pendingOrder[i].preSpoolOff >= 0 && c.pendingOrder[i].preSpoolOff < written {
				c.pendingOrder[i].spooled = true
			}
			c.pendingOrder[i].preSpoolOff = -1
		}
	}
	if c.ws == nil {
		clearPendingOffsets(0)
		return
	}
	f, rel, err := c.ws.CreateSpoolFile(c.chatID, c.callID)
	if err != nil {
		c.spoolErr = err
		clearPendingOffsets(0)
		return
	}
	c.spoolFile = f
	c.spoolPath = rel

	written := c.writeSpoolLocked(buffered)
	clearPendingOffsets(written)

	// If Close() already ran (e.g., final Snapshot requested a tighter limit),
	// close the newly created spool FD immediately after flushing.
	if c.closed && c.spoolFile != nil {
		if err := c.spoolFile.Close(); err != nil && c.spoolErr == nil {
			c.spoolErr = err
		}
		c.spoolFile = nil
	}
}

func (c *outputCollector) writeSpoolLocked(p []byte) int {
	if len(p) == 0 {
		return 0
	}
	if c.spoolFile == nil {
		if c.spoolErr == nil && c.spoolWritten >= c.maxSpoolBytes {
			c.spoolCapped = true
		}
		return 0
	}
	remaining := c.maxSpoolBytes - c.spoolWritten
	if remaining <= 0 {
		c.spoolCapped = true
		return 0
	}
	toWrite := p
	capped := false
	if int64(len(toWrite)) > remaining {
		toWrite = toWrite[:remaining]
		capped = true
	}
	n, err := c.spoolFile.Write(toWrite)
	c.spoolWritten += int64(n)
	c.pollSpooledBytes += int64(n)
	if err != nil {
		if c.spoolErr == nil {
			c.spoolErr = err
		}
		_ = c.spoolFile.Close()
		c.spoolFile = nil
		return n
	}
	if capped {
		c.spoolCapped = true
	}
	return n
}

// spoolNoticeLocked returns the honest spoolPath (empty if none of this poll's
// bytes were written to disk) and the marker detail string.
func (c *outputCollector) spoolNoticeLocked() (spoolPath string, detail string) {
	if c.spoolPath == "" || c.pollSpooledBytes == 0 {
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

// streamCapture stores exact bytes while within keepBytes, and switches to a
// fixed-size head + tail ring buffer once exceeded.
type streamCapture struct {
	keepBytes  int
	raw        []byte
	overflowed bool

	head       []byte
	tail       []byte
	tailPos    int
	tailFull   bool
	totalRunes int64
	pendingLen int
	pending    [utf8.UTFMax]byte
}

func newStreamCapture(keepBytes int) streamCapture {
	if keepBytes < 1024 {
		keepBytes = 1024
	}
	return streamCapture{keepBytes: keepBytes}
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

func (s *streamCapture) rawSnapshot(final bool) string {
	if !final && s.pendingLen > 0 && len(s.raw) >= s.pendingLen {
		return string(s.raw[:len(s.raw)-s.pendingLen])
	}
	return string(s.raw)
}

func (s *streamCapture) resetAfterSnapshot(final bool) {
	if final || s.pendingLen == 0 {
		s.reset()
		return
	}
	pendingLen := s.pendingLen
	pending := s.pending
	s.reset()
	s.raw = append([]byte(nil), pending[:pendingLen]...)
	s.pendingLen = pendingLen
	s.pending = pending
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

func (s *streamCapture) finalTotalRunes() int64 {
	// Any incomplete trailing bytes at EOF count as replacement runes
	// (matching utf8.RuneCount / string iteration semantics).
	return s.totalRunes + int64(s.pendingLen)
}

func (s *streamCapture) snapshotRunes(final bool) int64 {
	if !final {
		return s.totalRunes
	}
	return s.finalTotalRunes()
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

func (s *streamCapture) render(limitRunes int, spoolDetail string, final bool) (string, bool) {
	total := s.snapshotRunes(final)
	if total == 0 || limitRunes <= 0 {
		return "", total > 0
	}
	if !s.overflowed && total <= int64(limitRunes) {
		return s.rawSnapshot(final), false
	}

	headSrc := trimTrailingIncompleteUTF8(s.headBytes())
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
