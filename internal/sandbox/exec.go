//go:build linux

package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	defaultMaxActiveSessions = 32
	defaultExitedRetention   = 5 * time.Minute
	defaultKillDrainGrace    = 500 * time.Millisecond
	pollCoalesceWindow       = 25 * time.Millisecond
	maxPTYDimension          = 65535
	readBufferSize           = 32 * 1024
	maxRepresentableTimeoutS = math.MaxInt64 / int64(time.Second)

	// Linux waitid(2) constants (not all exported by stdlib syscall).
	waitidPPID    = 1
	waitidWExited = 0x00000004
	waitidWNoWait = 0x01000000
)

var (
	// ErrInvalidRequest indicates malformed exec/input/kill parameters.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrSessionNotFound indicates an unknown, expired, reaped, or cross-chat session_id.
	ErrSessionNotFound = errors.New("session not found")
	// ErrTooManySessions indicates the active/retained interactive session cap was reached.
	ErrTooManySessions = errors.New("too many active sessions")
	// ErrRunnerClosed indicates the Runner has been shut down.
	ErrRunnerClosed = errors.New("runner closed")
)

// RunnerOption configures a Runner instance.
type RunnerOption func(*Runner)

// WithMaxSessions overrides the maximum number of concurrent interactive
// sessions (including retained exited sessions awaiting reap).
func WithMaxSessions(n int) RunnerOption {
	return func(r *Runner) {
		if n > 0 {
			r.maxSessions = n
		}
	}
}

// WithExitedRetention overrides how long an exited interactive session retains
// unread output and terminal status before automatic expiry.
func WithExitedRetention(d time.Duration) RunnerOption {
	return func(r *Runner) {
		if d > 0 {
			r.exitedRetention = d
		}
	}
}

// WithKillDrainGrace overrides how long session teardown waits for pipe/PTY
// drain goroutines after SIGKILL before force-closing parent read descriptors.
func WithKillDrainGrace(d time.Duration) RunnerOption {
	return func(r *Runner) {
		if d > 0 {
			r.killDrainGrace = d
		}
	}
}

// Runner executes bash commands inside a Workspace with descriptor-pinned cwd,
// process-group isolation, optional Linux PTY allocation, bounded output
// spooling, and chat-scoped interactive session management.
type Runner struct {
	ws              *Workspace
	maxSessions     int
	exitedRetention time.Duration
	killDrainGrace  time.Duration
	pollCoalesce    time.Duration
	onPollWait      func()
	onPollCoalesce  func()
	onLeaderExited  func(*execSession)

	mu                 sync.Mutex
	closed             bool
	pendingInteractive int
	inFlight           sync.WaitGroup
	sessions           map[string]*execSession
	live               map[*execSession]struct{}
}

// NewRunner constructs a Runner bound to ws.
func NewRunner(ws *Workspace, opts ...RunnerOption) (*Runner, error) {
	if ws == nil {
		return nil, fmt.Errorf("%w: workspace is nil", ErrInvalidRequest)
	}
	r := &Runner{
		ws:              ws,
		maxSessions:     defaultMaxActiveSessions,
		exitedRetention: defaultExitedRetention,
		killDrainGrace:  defaultKillDrainGrace,
		pollCoalesce:    pollCoalesceWindow,
		sessions:        make(map[string]*execSession),
		live:            make(map[*execSession]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r, nil
}

// Close terminates all active one-shot and interactive sessions, waits for any
// in-flight launches to register or abort, stops retention timers, and waits
// for process groups and drain goroutines to exit.
func (r *Runner) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	// Wait for any Exec admitted before r.closed=true to either register in
	// r.live or tear down after observing ErrRunnerClosed.
	r.inFlight.Wait()

	r.mu.Lock()
	live := make([]*execSession, 0, len(r.live))
	for s := range r.live {
		live = append(live, s)
	}
	for id, s := range r.sessions {
		s.stopExpiryTimerLocked()
		delete(r.sessions, id)
	}
	r.mu.Unlock()

	for _, s := range live {
		s.killProcessGroup()
	}
	for _, s := range live {
		<-s.done
	}
	return nil
}

// Exec runs a bash command in one-shot mode (!TTY && YieldMs == 0) or
// interactive session mode (TTY || YieldMs > 0).
//
// B-side spooling to .tmp/tool_<call_id>.txt is best-effort: spool filesystem
// errors are recorded on the collector and surfaced in the truncation marker
// without failing or discarding an executed command's output or exit status.
func (r *Runner) Exec(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
	if err := validateExecRequest(req); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	interactive := req.TTY || req.YieldMs > 0
	rows := req.Rows
	if rows == 0 {
		rows = protocol.DefaultPTYRows
	}
	cols := req.Cols
	if cols == 0 {
		cols = protocol.DefaultPTYCols
	}

	yieldMs := req.YieldMs
	if interactive && yieldMs == 0 {
		yieldMs = protocol.DefaultExecYieldMs
	}
	if yieldMs > protocol.MaxExecYieldMs {
		yieldMs = protocol.MaxExecYieldMs
	}

	var timeout time.Duration
	if req.TimeoutSec > 0 {
		timeout = time.Duration(req.TimeoutSec) * time.Second
	}

	maxInline := normalizeInlineLimit(req.MaxInlineChars)
	maxSpool := req.MaxSpoolBytes
	if maxSpool == 0 || maxSpool > protocol.MaxSpoolBytes {
		maxSpool = protocol.MaxSpoolBytes
	}

	if err := r.beginExec(interactive); err != nil {
		return nil, err
	}
	inFlightActive := true
	finishLaunch := func() {
		if !inFlightActive {
			return
		}
		inFlightActive = false
		r.inFlight.Done()
	}
	defer finishLaunch()

	reserved := interactive
	releaseReservation := func() {
		if !reserved {
			return
		}
		reserved = false
		r.mu.Lock()
		r.pendingInteractive--
		r.mu.Unlock()
	}
	defer releaseReservation()

	dirFile, err := r.ws.OpenDirPinned(req.ChatID, req.Cwd)
	if err != nil {
		return nil, err
	}
	dirClosed := false
	closeDir := func() {
		if !dirClosed {
			dirClosed = true
			_ = dirFile.Close()
		}
	}
	defer closeDir()

	sessionID := ""
	if interactive {
		sessionID, err = generateSessionID()
		if err != nil {
			return nil, fmt.Errorf("generate session_id: %w", err)
		}
	}

	collector := newOutputCollector(r.ws, req.ChatID, req.CallID, maxInline, maxSpool)
	s, err := startSession(r, sessionID, req.ChatID, req.Cmd, dirFile, req.TTY, interactive, rows, cols, timeout, collector)
	runtime.KeepAlive(dirFile)
	closeDir()
	if err != nil {
		collector.Close()
		return nil, err
	}

	if err := r.registerLive(s); err != nil {
		s.killProcessGroup()
		<-s.done
		return nil, err
	}
	finishLaunch()

	if !interactive {
		select {
		case <-s.done:
			return s.finalResponse(maxInline), nil
		default:
		}
		select {
		case <-s.done:
			return s.finalResponse(maxInline), nil
		case <-ctx.Done():
			s.killProcessGroup()
			<-s.done
			return nil, ctx.Err()
		}
	}

	yieldTimer := time.NewTimer(time.Duration(yieldMs) * time.Millisecond)
	defer yieldTimer.Stop()

	select {
	case <-s.done:
		return s.finalResponse(maxInline), nil
	case <-ctx.Done():
		s.killProcessGroup()
		<-s.done
		return nil, ctx.Err()
	case <-yieldTimer.C:
		select {
		case <-s.done:
			return s.finalResponse(maxInline), nil
		default:
		}
		reserved = false
		alreadyExited, err := r.commitInteractiveSession(s)
		if err != nil {
			s.killProcessGroup()
			<-s.done
			return nil, err
		}
		if alreadyExited {
			return s.finalResponse(maxInline), nil
		}
		return s.liveResponse(maxInline), nil
	}
}

// ExecInput writes optional input to a running interactive session (or polls
// for unread output when Input is empty), optionally closes stdin on non-TTY
// sessions, waits up to YieldMs for exit, and returns incremental output.
// If the session exited before this call, its retained unread output and
// terminal status are returned immediately and the session is reaped.
func (r *Runner) ExecInput(ctx context.Context, req protocol.ExecInputRequest) (*protocol.ExecResponse, error) {
	if err := validateExecInputRequest(req); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	yieldMs := req.YieldMs
	if yieldMs == 0 {
		yieldMs = protocol.DefaultExecYieldMs
	}
	if yieldMs > protocol.MaxExecYieldMs {
		yieldMs = protocol.MaxExecYieldMs
	}
	maxInline := normalizeInlineLimit(req.MaxInlineChars)

	s, alreadyExited, err := r.lookupOrReapExited(req.ChatID, req.SessionID, req.CloseStdin)
	if err != nil {
		return nil, err
	}
	if alreadyExited {
		return s.finalResponse(maxInline), nil
	}

	yieldDur := time.Duration(yieldMs) * time.Millisecond
	yieldDeadline := time.Now().Add(yieldDur)
	writeDeadline := yieldDeadline
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(writeDeadline) {
		writeDeadline = ctxDeadline
	}

	pollOnly := req.Input == "" && !req.CloseStdin
	if !pollOnly {
		if err := s.writeAndMaybeClose(ctx, req.Input, req.CloseStdin, writeDeadline); err != nil {
			return nil, err
		}
	}

	if resp := r.tryFinalResponse(s, maxInline); resp != nil {
		return resp, nil
	}

	if pollOnly {
		// Drain any stale wakeup token before checking HasUnread so no new
		// output arriving concurrently can miss a wakeup.
		select {
		case <-s.outputCh:
		default:
		}
		if s.collector.HasUnread() {
			if resp := r.tryFinalResponse(s, maxInline); resp != nil {
				return resp, nil
			}
			return r.liveOrKilledResponse(ctx, s, maxInline)
		}
	}

	remaining := time.Until(yieldDeadline)
	if remaining <= 0 {
		if resp := r.tryFinalResponse(s, maxInline); resp != nil {
			return resp, nil
		}
		return r.liveOrKilledResponse(ctx, s, maxInline)
	}

	yieldTimer := time.NewTimer(remaining)
	defer yieldTimer.Stop()

	if pollOnly {
		if r.onPollWait != nil {
			r.onPollWait()
		}
		select {
		case <-s.done:
			return r.finishExitedResponse(s, maxInline), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.outputCh:
			// Coalesce rapid burst chunks briefly (or return immediately if the
			// process exits during the coalesce window).
			coalesce := min(time.Until(yieldDeadline), r.pollCoalesce)
			if coalesce > 0 {
				cTimer := time.NewTimer(coalesce)
				defer cTimer.Stop()
				if r.onPollCoalesce != nil {
					r.onPollCoalesce()
				}
				select {
				case <-s.done:
					return r.finishExitedResponse(s, maxInline), nil
				case <-ctx.Done():
					// Restore output readiness notification for any concurrent
					// waiter since this canceled poll did not consume output.
					s.notifyOutput()
					return nil, ctx.Err()
				case <-cTimer.C:
				}
			}
			if resp := r.tryFinalResponse(s, maxInline); resp != nil {
				return resp, nil
			}
			return r.liveOrKilledResponse(ctx, s, maxInline)
		case <-yieldTimer.C:
			if resp := r.tryFinalResponse(s, maxInline); resp != nil {
				return resp, nil
			}
			return r.liveOrKilledResponse(ctx, s, maxInline)
		}
	}

	select {
	case <-s.done:
		return r.finishExitedResponse(s, maxInline), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-yieldTimer.C:
		if resp := r.tryFinalResponse(s, maxInline); resp != nil {
			return resp, nil
		}
		return r.liveOrKilledResponse(ctx, s, maxInline)
	}
}

// ExecKill terminates a running (or retained exited) interactive session owned
// by ChatID, waits for process-group cleanup and pipe/PTY draining, and returns
// remaining unread output and terminal status.
func (r *Runner) ExecKill(ctx context.Context, req protocol.ExecKillRequest) (*protocol.ExecResponse, error) {
	if err := protocol.ValidateChatID(req.ChatID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := protocol.ValidateSessionID(req.SessionID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s, err := r.takeSession(req.ChatID, req.SessionID)
	if err != nil {
		return nil, err
	}
	defer r.releaseInteractiveSlot()

	s.claimForKill()
	s.killProcessGroup()
	<-s.done
	return s.finalResponse(protocol.MaxInlineChars), nil
}

func (r *Runner) beginExec(interactive bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrRunnerClosed
	}
	if interactive {
		r.pruneExpiredLocked(time.Now())
		if len(r.sessions)+r.pendingInteractive >= r.maxSessions {
			return ErrTooManySessions
		}
		r.pendingInteractive++
	}
	r.inFlight.Add(1)
	return nil
}

func (r *Runner) registerLive(s *execSession) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrRunnerClosed
	}
	select {
	case <-s.done:
		return nil
	default:
		r.live[s] = struct{}{}
	}
	return nil
}

func (r *Runner) commitInteractiveSession(s *execSession) (alreadyExited bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pendingInteractive--
	if r.closed {
		return false, ErrRunnerClosed
	}
	select {
	case <-s.done:
		return true, nil
	default:
	}
	s.yielded = true
	r.sessions[s.id] = s
	return false, nil
}

func (r *Runner) onSessionExited(s *execSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.live, s)
	if r.closed {
		return
	}
	if s.yielded && r.sessions[s.id] == s {
		s.exitedAt = time.Now()
		s.expiryTimer = time.AfterFunc(r.exitedRetention, func() {
			r.expireSession(s.id, s)
		})
	}
}

func (r *Runner) expireSession(id string, target *execSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[id] == target {
		delete(r.sessions, id)
	}
}

func (r *Runner) pruneExpiredLocked(now time.Time) {
	for id, s := range r.sessions {
		if !s.exitedAt.IsZero() && now.Sub(s.exitedAt) >= r.exitedRetention {
			s.stopExpiryTimerLocked()
			delete(r.sessions, id)
		}
	}
}

func (r *Runner) lookupOrReapExited(chatID, sessionID string, closeStdin bool) (*execSession, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, false, ErrRunnerClosed
	}
	r.pruneExpiredLocked(time.Now())
	s, ok := r.sessions[sessionID]
	if !ok || s.chatID != chatID {
		return nil, false, ErrSessionNotFound
	}
	if s.tty && closeStdin {
		return nil, false, fmt.Errorf("%w: close_stdin is invalid on TTY sessions; send \\x04 for Ctrl-D", ErrInvalidRequest)
	}
	select {
	case <-s.done:
		s.stopExpiryTimerLocked()
		delete(r.sessions, sessionID)
		return s, true, nil
	default:
		return s, false, nil
	}
}

func (r *Runner) takeSession(chatID, sessionID string) (*execSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrRunnerClosed
	}
	r.pruneExpiredLocked(time.Now())
	s, ok := r.sessions[sessionID]
	if !ok || s.chatID != chatID {
		return nil, ErrSessionNotFound
	}
	s.stopExpiryTimerLocked()
	delete(r.sessions, sessionID)
	// Keep the session slot occupied until ExecKill's teardown (<-s.done) finishes.
	r.pendingInteractive++
	return s, nil
}

func (r *Runner) releaseInteractiveSlot() {
	r.mu.Lock()
	r.pendingInteractive--
	r.mu.Unlock()
}

func (r *Runner) removeSession(s *execSession) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[s.id] == s {
		s.stopExpiryTimerLocked()
		delete(r.sessions, s.id)
		return true
	}
	return false
}

func (r *Runner) tryFinalResponse(s *execSession, maxInline int) *protocol.ExecResponse {
	select {
	case <-s.done:
		return r.finishExitedResponse(s, maxInline)
	default:
		return nil
	}
}

// finishExitedResponse ensures only the caller that claims session removal
// (e.g. ExecKill via takeSession or the winning ExecInput via removeSession)
// consumes the final unread output snapshot, preventing concurrent callers
// from competing over terminal output.
func (r *Runner) finishExitedResponse(s *execSession, maxInline int) *protocol.ExecResponse {
	if r.removeSession(s) {
		return s.finalResponse(maxInline)
	}
	return s.exitStatusWithoutOutput()
}

// liveOrKilledResponse returns a live snapshot unless terminal output ownership
// has been claimed (by ExecKill or another finalResponse) or the session has
// already exited, in which case it returns terminal status instead of a stale
// Running:true response.
func (r *Runner) liveOrKilledResponse(ctx context.Context, s *execSession, maxInline int) (*protocol.ExecResponse, error) {
	if resp := s.tryLiveResponse(maxInline); resp != nil {
		return resp, nil
	}
	select {
	case <-s.done:
		return r.finishExitedResponse(s, maxInline), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type execSession struct {
	runner    *Runner
	id        string
	chatID    string
	tty       bool
	pgid      int
	cmd       *exec.Cmd
	collector *outputCollector

	// Immutable descriptors after start; closed via sync.Once helpers so
	// concurrent Read/Write/Close remain race-free through Go's poll.FD.
	ptmx            *os.File
	ptmxCloseOnce   sync.Once
	stdinPipe       *os.File
	stdinCloseOnce  sync.Once
	stdoutPipe      *os.File
	stdoutCloseOnce sync.Once
	stderrPipe      *os.File
	stderrCloseOnce sync.Once

	writeSem    chan struct{}
	stdinClosed bool

	snapMu          sync.Mutex
	terminalClaimed bool

	stateMu      sync.Mutex
	leaderReaped bool
	exited       bool
	killed       bool
	timedOut     bool
	exitCode     int
	timeoutTimer *time.Timer

	outputCh chan struct{}
	done     chan struct{}

	// Guarded by runner.mu.
	yielded     bool
	exitedAt    time.Time
	expiryTimer *time.Timer
}

func startSession(
	runner *Runner,
	sessionID string,
	chatID string,
	command string,
	dirFile *os.File,
	tty bool,
	interactive bool,
	rows int,
	cols int,
	timeout time.Duration,
	collector *outputCollector,
) (*execSession, error) {
	cmd := exec.Command("bash", "-c", command)
	cmd.Dir = fmt.Sprintf("/proc/self/fd/%d", dirFile.Fd())
	cmd.Env = childEnv(tty)

	writeSem := make(chan struct{}, 1)
	writeSem <- struct{}{}

	s := &execSession{
		runner:    runner,
		id:        sessionID,
		chatID:    chatID,
		tty:       tty,
		cmd:       cmd,
		collector: collector,
		writeSem:  writeSem,
		outputCh:  make(chan struct{}, 1),
		done:      make(chan struct{}),
	}

	var childFiles []*os.File
	closeChildFiles := func() {
		for _, f := range childFiles {
			_ = f.Close()
		}
	}
	closeParentFiles := func() {
		s.closeAllFDs()
	}

	if tty {
		ptmx, pts, err := openPTY(rows, cols)
		if err != nil {
			return nil, err
		}
		s.ptmx = ptmx
		childFiles = append(childFiles, pts)
		cmd.Stdin = pts
		cmd.Stdout = pts
		cmd.Stderr = pts
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Setsid:  true,
			Setctty: true,
			Ctty:    0,
		}
	} else {
		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			return nil, fmt.Errorf("create stdout pipe: %w", err)
		}
		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			_ = stdoutR.Close()
			_ = stdoutW.Close()
			return nil, fmt.Errorf("create stderr pipe: %w", err)
		}
		s.stdoutPipe = stdoutR
		s.stderrPipe = stderrR
		childFiles = append(childFiles, stdoutW, stderrW)
		cmd.Stdout = stdoutW
		cmd.Stderr = stderrW

		if interactive {
			stdinR, stdinW, err := os.Pipe()
			if err != nil {
				closeChildFiles()
				closeParentFiles()
				return nil, fmt.Errorf("create stdin pipe: %w", err)
			}
			s.stdinPipe = stdinW
			childFiles = append(childFiles, stdinR)
			cmd.Stdin = stdinR
		}

		// Setsid creates both a new session and a new process group
		// (sid == pgid == pid) without a controlling terminal, preventing the
		// leader from calling setpgid(2) to leave its process group.
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Setsid: true,
		}
	}

	if err := cmd.Start(); err != nil {
		closeChildFiles()
		closeParentFiles()
		return nil, fmt.Errorf("start command: %w", err)
	}
	// Close child-side descriptors in the parent immediately so EOF/EIO propagates
	// when the child process exits.
	closeChildFiles()

	s.pgid = cmd.Process.Pid

	var drainWG sync.WaitGroup
	emitStdout := func(p []byte) {
		s.collector.WriteStdout(p)
		s.notifyOutput()
	}
	emitStderr := func(p []byte) {
		s.collector.WriteStderr(p)
		s.notifyOutput()
	}
	if tty {
		drainWG.Add(1)
		go func() {
			defer drainWG.Done()
			drainReader(s.ptmx, emitStdout, true)
		}()
	} else {
		drainWG.Add(2)
		go func() {
			defer drainWG.Done()
			drainReader(s.stdoutPipe, emitStdout, false)
		}()
		go func() {
			defer drainWG.Done()
			drainReader(s.stderrPipe, emitStderr, false)
		}()
	}

	drainDone := make(chan struct{})
	go func() {
		drainWG.Wait()
		close(drainDone)
	}()

	if timeout > 0 {
		s.stateMu.Lock()
		s.timeoutTimer = time.AfterFunc(timeout, s.triggerTimeout)
		s.stateMu.Unlock()
	}

	go s.monitor(drainDone)
	return s, nil
}

func (s *execSession) monitor(drainDone <-chan struct{}) {
	// Wait for the leader process to exit WITHOUT reaping its PID yet so the
	// kernel keeps the PID/PGID pinned while remaining process-group members
	// are terminated and pipes/PTY finish draining.
	//
	// If waitid(2) fails, we fail closed using the exact same teardown sequence:
	// terminate the still-pinned process group before reaping so signaling can
	// never race with PID reuse, and bound draining independently.
	_ = waitProcessNoReap(s.pgid)
	if s.runner.onLeaderExited != nil {
		s.runner.onLeaderExited(s)
	}

	// Terminate any remaining background children in this process group (both
	// detached ones like `sleep 60 >/dev/null 2>&1 & echo done` and children
	// still holding stdout/stderr open like `sleep 600 & echo done`) while the
	// unreaped leader still pins the PGID. Stop the lifetime timer and mark
	// exited BEFORE reaping via cmd.Wait() so no concurrent timeout or kill can
	// signal a recycled PID/PGID or flip TimedOut after leader exit.
	s.stateMu.Lock()
	s.signalProcessGroupLocked()
	s.leaderReaped = true
	s.exited = true
	timer := s.timeoutTimer
	s.timeoutTimer = nil
	s.stateMu.Unlock()

	if timer != nil {
		timer.Stop()
	}

	s.waitDrainOrForceClose(drainDone)

	waitErr := s.cmd.Wait()
	code, killedBySIGKILL := exitInfoFromWaitErr(waitErr)

	s.stateMu.Lock()
	s.exitCode = code
	// If triggerTimeout raced after the leader had already exited (or died
	// from a non-SIGKILL signal like Ctrl-C), clear TimedOut so a completed
	// command is never misreported as timed out.
	if !killedBySIGKILL {
		s.timedOut = false
	}
	s.stateMu.Unlock()

	s.closeAllFDs()
	s.collector.Close()

	close(s.done)
	s.runner.onSessionExited(s)
}

func (s *execSession) waitDrainOrForceClose(drainDone <-chan struct{}) {
	grace := time.NewTimer(s.runner.killDrainGrace)
	defer grace.Stop()

	select {
	case <-drainDone:
		return
	case <-grace.C:
		s.closeReadFDs()
		<-drainDone
	}
}

func (s *execSession) triggerTimeout() {
	s.stateMu.Lock()
	if s.exited || s.killed || s.leaderReaped {
		s.stateMu.Unlock()
		return
	}
	// If the leader has already exited (including via external/self SIGKILL)
	// before monitor acquires stateMu, do not misclassify it as timed out.
	if s.pgid > 0 && processAlreadyExitedNoReap(s.pgid) {
		s.stateMu.Unlock()
		return
	}
	s.timedOut = true
	s.killed = true
	s.signalProcessGroupLocked()
	s.stateMu.Unlock()
}

func (s *execSession) killProcessGroup() {
	s.stateMu.Lock()
	if s.exited {
		s.stateMu.Unlock()
		return
	}
	s.killed = true
	s.signalProcessGroupLocked()
	s.stateMu.Unlock()
}

func (s *execSession) signalProcessGroupLocked() {
	if s.leaderReaped || s.pgid <= 0 {
		return
	}
	_ = syscall.Kill(-s.pgid, syscall.SIGKILL)
	_ = syscall.Kill(s.pgid, syscall.SIGKILL)
}

func (s *execSession) writeAndMaybeClose(ctx context.Context, input string, closeStdin bool, deadline time.Time) error {
	if err := s.acquireWriteLock(ctx, deadline); err != nil {
		if errors.Is(err, errSessionExitedDuringWrite) {
			return nil
		}
		return err
	}
	defer func() { s.writeSem <- struct{}{} }()

	// Re-check cancellation, deadline, and exit after acquiring write admission
	// so a queued write or CloseStdin never mutates stdin past ctx/deadline.
	if err := ctx.Err(); err != nil {
		return err
	}
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return os.ErrDeadlineExceeded
	}
	select {
	case <-s.done:
		return nil
	default:
	}

	if input != "" {
		if !s.tty && s.stdinClosed {
			return fmt.Errorf("%w: stdin already closed", ErrInvalidRequest)
		}
		target := s.stdinPipe
		if s.tty {
			target = s.ptmx
		}
		if err := writeAllWithDeadline(ctx, target, []byte(input), deadline); err != nil {
			if !isBrokenInputError(err) {
				return err
			}
			// Child closed stdin/PTY or exited mid-write; still perform any
			// requested CloseStdin cleanup before letting caller collect exit.
		}
	}

	if closeStdin && !s.tty {
		s.stdinClosed = true
		s.closeStdinPipe()
	}
	return nil
}

func (s *execSession) acquireWriteLock(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return os.ErrDeadlineExceeded
	}
	select {
	case <-s.writeSem:
		return nil
	default:
	}

	var timerC <-chan time.Time
	if !deadline.IsZero() {
		wait := time.Until(deadline)
		if wait <= 0 {
			return os.ErrDeadlineExceeded
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timerC = timer.C
	}

	select {
	case <-s.writeSem:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timerC:
		return os.ErrDeadlineExceeded
	case <-s.done:
		return errSessionExitedDuringWrite
	}
}

var errSessionExitedDuringWrite = errors.New("session exited during write")

func (s *execSession) claimForKill() {
	s.snapMu.Lock()
	s.terminalClaimed = true
	s.snapMu.Unlock()
}

func (s *execSession) tryLiveResponse(maxInline int) *protocol.ExecResponse {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if s.terminalClaimed {
		return nil
	}
	select {
	case <-s.done:
		return nil
	default:
	}
	return s.liveResponseLocked(maxInline)
}

func (s *execSession) notifyOutput() {
	if s.collector.HasUnread() {
		select {
		case s.outputCh <- struct{}{}:
		default:
		}
	}
}

func (s *execSession) liveResponse(maxInline int) *protocol.ExecResponse {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	return s.liveResponseLocked(maxInline)
}

func (s *execSession) liveResponseLocked(maxInline int) *protocol.ExecResponse {
	stdout, stderr, truncated, spoolPath := s.collector.Snapshot(maxInline, false)
	return &protocol.ExecResponse{
		SessionID: s.id,
		Running:   true,
		Stdout:    stdout,
		Stderr:    stderr,
		Truncated: truncated,
		SpoolPath: spoolPath,
	}
}

func (s *execSession) finalResponse(maxInline int) *protocol.ExecResponse {
	s.snapMu.Lock()
	s.terminalClaimed = true
	stdout, stderr, truncated, spoolPath := s.collector.Snapshot(maxInline, true)
	s.snapMu.Unlock()

	s.stateMu.Lock()
	code := s.exitCode
	timedOut := s.timedOut
	s.stateMu.Unlock()

	return &protocol.ExecResponse{
		Running:   false,
		Stdout:    stdout,
		Stderr:    stderr,
		ExitCode:  &code,
		TimedOut:  timedOut,
		Truncated: truncated,
		SpoolPath: spoolPath,
	}
}

func (s *execSession) exitStatusWithoutOutput() *protocol.ExecResponse {
	s.stateMu.Lock()
	code := s.exitCode
	timedOut := s.timedOut
	s.stateMu.Unlock()

	return &protocol.ExecResponse{
		Running:  false,
		ExitCode: &code,
		TimedOut: timedOut,
	}
}

func (s *execSession) stopExpiryTimerLocked() {
	if s.expiryTimer != nil {
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	}
}

func (s *execSession) closePTMX() {
	if s.ptmx != nil {
		s.ptmxCloseOnce.Do(func() {
			_ = s.ptmx.Close()
		})
	}
}

func (s *execSession) closeStdinPipe() {
	if s.stdinPipe != nil {
		s.stdinCloseOnce.Do(func() {
			_ = s.stdinPipe.Close()
		})
	}
}

func (s *execSession) closeReadFDs() {
	s.closePTMX()
	if s.stdoutPipe != nil {
		s.stdoutCloseOnce.Do(func() {
			_ = s.stdoutPipe.Close()
		})
	}
	if s.stderrPipe != nil {
		s.stderrCloseOnce.Do(func() {
			_ = s.stderrPipe.Close()
		})
	}
}

func (s *execSession) closeAllFDs() {
	s.closeStdinPipe()
	s.closeReadFDs()
}

func drainReader(r *os.File, emit func([]byte), isPTY bool) {
	buf := make([]byte, readBufferSize)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			emit(buf[:n])
		}
		if err != nil {
			// On Linux, reading /dev/ptmx returns EIO once all slave FDs close.
			if err == io.EOF || errors.Is(err, os.ErrClosed) || (isPTY && errors.Is(err, syscall.EIO)) {
				return
			}
			return
		}
	}
}

func writeAllWithDeadline(ctx context.Context, f *os.File, data []byte, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !deadline.IsZero() {
		_ = f.SetWriteDeadline(deadline)
	}

	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		_ = f.SetWriteDeadline(time.Now())
	})
	defer func() {
		// If the cancellation callback already started running, wait for it
		// to finish before clearing the deadline so it cannot clobber a
		// subsequent writer's deadline.
		if !stopCancel() {
			<-cancelDone
		}
		_ = f.SetWriteDeadline(time.Time{})
	}()

	for len(data) > 0 {
		n, err := f.Write(data)
		data = data[n:]
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
	}
	return nil
}

const is64bit = ^uint(0) >> 63 // 0 on 32-bit Linux, 1 on 64-bit Linux

// siginfoChild mirrors Linux's 128-byte siginfo_t layout for SIGCHLD/waitid(2)
// across 32-bit and 64-bit Linux architectures.
type siginfoChild struct {
	_      [0]uintptr
	Signo  int32
	_      [2 + is64bit]int32 // si_errno, si_code (swapped on MIPS), plus 64-bit pad
	Pid    int32
	Uid    uint32
	Status int32
	_      [128 - (6+is64bit)*4]byte
}

// waitProcessNoReap blocks until pid exits without reaping its zombie so the
// PID/PGID remains kernel-pinned during pipe/PTY draining and process-group
// signaling.
func waitProcessNoReap(pid int) error {
	var si siginfoChild
	for {
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			uintptr(waitidPPID),
			uintptr(pid),
			uintptr(unsafe.Pointer(&si)),
			uintptr(waitidWExited|waitidWNoWait),
			0,
			0,
		)
		runtime.KeepAlive(&si)
		if errno == 0 {
			return nil
		}
		if errno == syscall.EINTR {
			continue
		}
		return errno
	}
}

// processAlreadyExitedNoReap polls waitid(P_PID, pid, ..., WEXITED|WNOWAIT|WNOHANG)
// without reaping pid and reports whether the leader has already exited.
func processAlreadyExitedNoReap(pid int) bool {
	var si siginfoChild
	for {
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			uintptr(waitidPPID),
			uintptr(pid),
			uintptr(unsafe.Pointer(&si)),
			uintptr(waitidWExited|waitidWNoWait|syscall.WNOHANG),
			0,
			0,
		)
		runtime.KeepAlive(&si)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return false
		}
		return si.Signo == int32(syscall.SIGCHLD) && si.Pid == int32(pid)
	}
}

func isBrokenInputError(err error) bool {
	return errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.EIO) ||
		errors.Is(err, os.ErrClosed)
}

func exitInfoFromWaitErr(err error) (code int, killedBySIGKILL bool) {
	if err == nil {
		return 0, false
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
			if ws.Exited() {
				return ws.ExitStatus(), false
			}
			if ws.Signaled() {
				return 128 + int(ws.Signal()), ws.Signal() == syscall.SIGKILL
			}
		}
		return exitErr.ExitCode(), false
	}
	return 1, false
}

func childEnv(tty bool) []string {
	env := os.Environ()
	out := make([]string, 0, len(env)+1)
	hasTerm := false
	for _, kv := range env {
		if strings.HasPrefix(kv, "PWD=") {
			continue
		}
		if strings.HasPrefix(kv, "TERM=") && len(kv) > len("TERM=") {
			hasTerm = true
		}
		out = append(out, kv)
	}
	if tty && !hasTerm {
		out = append(out, "TERM=xterm-256color")
	}
	return out
}

func validateExecRequest(req protocol.ExecRequest) error {
	if err := protocol.ValidateChatID(req.ChatID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := protocol.ValidateCallID(req.CallID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if strings.TrimSpace(req.Cmd) == "" {
		return fmt.Errorf("%w: cmd is required", ErrInvalidRequest)
	}
	if strings.ContainsRune(req.Cmd, '\x00') {
		return fmt.Errorf("%w: NUL byte in cmd", ErrInvalidRequest)
	}
	if req.Rows < 0 || req.Rows > maxPTYDimension {
		return fmt.Errorf("%w: rows must be between 0 and %d", ErrInvalidRequest, maxPTYDimension)
	}
	if req.Cols < 0 || req.Cols > maxPTYDimension {
		return fmt.Errorf("%w: cols must be between 0 and %d", ErrInvalidRequest, maxPTYDimension)
	}
	if req.YieldMs < 0 {
		return fmt.Errorf("%w: yield_ms must be non-negative", ErrInvalidRequest)
	}
	if req.TimeoutSec < 0 {
		return fmt.Errorf("%w: timeout_sec must be non-negative", ErrInvalidRequest)
	}
	if int64(req.TimeoutSec) > maxRepresentableTimeoutS {
		return fmt.Errorf("%w: timeout_sec overflows duration", ErrInvalidRequest)
	}
	if req.MaxInlineChars < 0 {
		return fmt.Errorf("%w: max_inline_chars must be non-negative", ErrInvalidRequest)
	}
	if req.MaxSpoolBytes < 0 {
		return fmt.Errorf("%w: max_spool_bytes must be non-negative", ErrInvalidRequest)
	}
	return nil
}

func validateExecInputRequest(req protocol.ExecInputRequest) error {
	if err := protocol.ValidateChatID(req.ChatID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := protocol.ValidateSessionID(req.SessionID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if req.YieldMs < 0 {
		return fmt.Errorf("%w: yield_ms must be non-negative", ErrInvalidRequest)
	}
	if req.MaxInlineChars < 0 {
		return fmt.Errorf("%w: max_inline_chars must be non-negative", ErrInvalidRequest)
	}
	return nil
}

func normalizeInlineLimit(limit int) int {
	if limit <= 0 || limit > protocol.MaxInlineChars {
		return protocol.MaxInlineChars
	}
	return limit
}

func generateSessionID() (string, error) {
	var rnd [12]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", err
	}
	return "sess_" + hex.EncodeToString(rnd[:]), nil
}
