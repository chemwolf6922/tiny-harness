//go:build linux

package sandbox

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	// Keep the final result available for half an hour between agent calls.
	defaultExitedRetention = 30 * time.Minute
	defaultKillDrainGrace  = 500 * time.Millisecond
	// Group nearby writes without delaying an interactive prompt by more than 0.1s.
	pollCoalesceWindow       = 100 * time.Millisecond
	maxPTYDimension          = math.MaxUint16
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
	// ErrRunnerClosed indicates the Runner has been shut down.
	ErrRunnerClosed = errors.New("runner closed")
)

// Runner executes bash commands inside a Workspace with descriptor-pinned cwd,
// process-group isolation, optional Linux PTY allocation, bounded output
// spooling, and chat-scoped interactive session management.
type Runner struct {
	ws             *Workspace
	onLeaderExited func(*execSession)

	mu           sync.Mutex
	shutdownDone chan struct{}
	inFlight     sync.WaitGroup
	sessions     map[string]*execSession
	live         map[*execSession]struct{}
}

// NewRunner constructs a Runner bound to ws.
func NewRunner(ws *Workspace) (*Runner, error) {
	if ws == nil {
		return nil, fmt.Errorf("%w: workspace is nil", ErrInvalidRequest)
	}
	return &Runner{
		ws:       ws,
		sessions: make(map[string]*execSession),
		live:     make(map[*execSession]struct{}),
	}, nil
}

// Close terminates all active one-shot and interactive sessions, waits for any
// in-flight launches to register or abort, stops retention timers, and waits
// for process groups and drain goroutines to exit.
func (r *Runner) Close() error {
	r.mu.Lock()
	if done := r.shutdownDone; done != nil {
		r.mu.Unlock()
		<-done
		return nil
	}
	r.shutdownDone = make(chan struct{})
	defer close(r.shutdownDone)
	r.mu.Unlock()

	r.inFlight.Wait()

	r.mu.Lock()
	live := make([]*execSession, 0, len(r.live))
	for s := range r.live {
		live = append(live, s)
	}
	for _, s := range r.sessions {
		r.removeSessionLocked(s)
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
	session, err := r.launch(ctx, req, interactive)
	if err != nil {
		return nil, err
	}

	var yield <-chan time.Time
	if interactive {
		yield = time.After(execYield(req.YieldMs))
	}
	select {
	case <-session.done:
		return session.finalResponse(), nil
	case <-ctx.Done():
		session.killAndWait()
		return nil, ctx.Err()
	case <-yield:
	}

	exited, err := r.commitInteractiveSession(ctx, session)
	if err != nil {
		session.killAndWait()
		return nil, err
	}
	if exited {
		return session.finalResponse(), nil
	}
	resp, err := r.liveOrKilledResponse(ctx, session)
	if err != nil {
		session.killAndWait()
		r.removeSession(session)
	}
	return resp, err
}

func execYield(ms int) time.Duration {
	return time.Duration(cmp.Or(ms, protocol.DefaultExecYieldMs)) * time.Millisecond
}

func (r *Runner) launch(ctx context.Context, req protocol.ExecRequest, interactive bool) (*execSession, error) {
	if err := r.beginExec(); err != nil {
		return nil, err
	}
	defer r.inFlight.Done()
	dirFile, err := r.ws.OpenDirPinned(req.ChatID, req.Cwd)
	if err != nil {
		return nil, err
	}
	defer dirFile.Close()

	sessionID := ""
	if interactive {
		sessionID = "sess_" + rand.Text()
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	session, err := r.startSession(req, sessionID, dirFile)
	if err != nil {
		return nil, err
	}
	if err := r.registerLive(session); err != nil {
		session.killAndWait()
		return nil, err
	}
	return session, nil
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

	s, alreadyExited, err := r.lookupOrReapExited(req.ChatID, req.SessionID, req.CloseStdin)
	if err != nil {
		return nil, err
	}
	if alreadyExited {
		return s.finalResponse(), nil
	}

	deadline := time.Now().Add(execYield(req.YieldMs))
	var output <-chan struct{}
	if req.Input != "" || req.CloseStdin {
		writeDeadline := deadline
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			writeDeadline = ctxDeadline
		}
		if err := s.writeAndMaybeClose(ctx, req.Input, req.CloseStdin, writeDeadline); err != nil {
			return nil, err
		}
	} else {
		// Drain any stale wakeup token before checking HasUnread so no new
		// output arriving concurrently can miss a wakeup.
		select {
		case <-s.outputCh:
		default:
		}
		if s.collector.HasUnread() {
			return r.liveOrKilledResponse(ctx, s)
		}
		output = s.outputCh
	}

	select {
	case <-s.done:
		return r.finishExitedResponse(s), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(time.Until(deadline)):
	case <-output:
		select {
		case <-s.done:
			return r.finishExitedResponse(s), nil
		case <-ctx.Done():
			// Restore output readiness notification for any concurrent
			// waiter since this canceled poll did not consume output.
			s.notifyOutput()
			return nil, ctx.Err()
		case <-time.After(min(time.Until(deadline), pollCoalesceWindow)):
		}
	}
	return r.liveOrKilledResponse(ctx, s)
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
	s.claimForKill()
	s.killAndWait()
	return s.finalResponse(), nil
}

func (r *Runner) beginExec() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shutdownDone != nil {
		return ErrRunnerClosed
	}
	r.inFlight.Add(1)
	return nil
}

func (r *Runner) registerLive(s *execSession) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shutdownDone != nil {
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

func (r *Runner) commitInteractiveSession(ctx context.Context, s *execSession) (alreadyExited bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shutdownDone != nil {
		return false, ErrRunnerClosed
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-s.done:
		return true, nil
	default:
	}
	r.sessions[s.id] = s
	return false, nil
}

func (r *Runner) onSessionExited(s *execSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.live, s)
	if r.shutdownDone == nil && r.sessions[s.id] == s {
		s.exitedAt = time.Now()
		s.expiryTimer = time.AfterFunc(defaultExitedRetention, func() {
			r.removeSession(s)
		})
	}
}

func (r *Runner) sessionLocked(chatID, sessionID string) (*execSession, error) {
	if r.shutdownDone != nil {
		return nil, ErrRunnerClosed
	}
	s := r.sessions[sessionID]
	if s == nil || s.chatID != chatID {
		return nil, ErrSessionNotFound
	}
	// The timer may still be waiting for the lock at the retention deadline.
	if !s.exitedAt.IsZero() && time.Since(s.exitedAt) >= defaultExitedRetention {
		r.removeSessionLocked(s)
		return nil, ErrSessionNotFound
	}
	return s, nil
}

func (r *Runner) lookupOrReapExited(chatID, sessionID string, closeStdin bool) (*execSession, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.sessionLocked(chatID, sessionID)
	if err != nil {
		return nil, false, err
	}
	if s.tty && closeStdin {
		return nil, false, fmt.Errorf("%w: close_stdin is invalid on TTY sessions; send \\x04 for Ctrl-D", ErrInvalidRequest)
	}
	select {
	case <-s.done:
		r.removeSessionLocked(s)
		return s, true, nil
	default:
		return s, false, nil
	}
}

func (r *Runner) takeSession(chatID, sessionID string) (*execSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, err := r.sessionLocked(chatID, sessionID)
	if err != nil {
		return nil, err
	}
	r.removeSessionLocked(s)
	return s, nil
}

func (r *Runner) removeSession(s *execSession) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions[s.id] != s {
		return false
	}
	r.removeSessionLocked(s)
	return true
}

func (r *Runner) removeSessionLocked(s *execSession) {
	if s.expiryTimer != nil {
		s.expiryTimer.Stop()
		s.expiryTimer = nil
	}
	delete(r.sessions, s.id)
}

// finishExitedResponse ensures only the caller that claims session removal
// (e.g. ExecKill via takeSession or the winning ExecInput via removeSession)
// consumes the final unread output snapshot, preventing concurrent callers
// from competing over terminal output.
func (r *Runner) finishExitedResponse(s *execSession) *protocol.ExecResponse {
	if r.removeSession(s) {
		return s.finalResponse()
	}
	return s.exitStatusWithoutOutput()
}

// liveOrKilledResponse returns a live snapshot unless terminal output ownership
// has been claimed (by ExecKill or another finalResponse) or the session has
// already exited, in which case it returns terminal status instead of a stale
// Running:true response.
func (r *Runner) liveOrKilledResponse(ctx context.Context, s *execSession) (*protocol.ExecResponse, error) {
	if resp, err := s.tryLiveResponse(ctx); resp != nil || err != nil {
		return resp, err
	}
	select {
	case <-s.done:
		return r.finishExitedResponse(s), nil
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
	ptmx           *os.File
	readCloseOnce  sync.Once
	stdinPipe      *os.File
	stdinCloseOnce sync.Once
	stdoutPipe     *os.File
	stderrPipe     *os.File

	writeSem    chan struct{}
	stdinClosed bool

	snapMu          sync.Mutex
	terminalClaimed bool

	stateMu      sync.Mutex
	exited       bool
	killed       bool
	timedOut     bool
	exitCode     int
	timeoutTimer *time.Timer

	outputCh chan struct{}
	done     chan struct{}

	// Guarded by runner.mu.
	exitedAt    time.Time
	expiryTimer *time.Timer
}

func (r *Runner) startSession(req protocol.ExecRequest, sessionID string, dirFile *os.File) (*execSession, error) {
	cmd := exec.Command("bash", "-c", req.Cmd)
	cmd.Dir = fmt.Sprintf("/proc/self/fd/%d", dirFile.Fd())
	cmd.Env = childEnv(req.TTY)

	writeSem := make(chan struct{}, 1)
	writeSem <- struct{}{}

	s := &execSession{
		runner:   r,
		id:       sessionID,
		chatID:   req.ChatID,
		tty:      req.TTY,
		cmd:      cmd,
		writeSem: writeSem,
		outputCh: make(chan struct{}, 1),
		done:     make(chan struct{}),
	}

	if err := s.startChild(req.Rows, req.Cols); err != nil {
		s.closeAllFDs()
		return nil, err
	}
	s.pgid = cmd.Process.Pid
	s.collector = newOutputCollector(r.ws, req.ChatID, req.CallID)

	var drains sync.WaitGroup
	if s.tty {
		drains.Go(func() { s.drain(s.ptmx, s.collector.WriteStdout) })
	} else {
		drains.Go(func() { s.drain(s.stdoutPipe, s.collector.WriteStdout) })
		drains.Go(func() { s.drain(s.stderrPipe, s.collector.WriteStderr) })
	}
	drainDone := make(chan struct{})
	go func() {
		drains.Wait()
		close(drainDone)
	}()

	if req.TimeoutSec > 0 {
		s.stateMu.Lock()
		s.timeoutTimer = time.AfterFunc(time.Duration(req.TimeoutSec)*time.Second, s.triggerTimeout)
		s.stateMu.Unlock()
	}

	go s.monitor(drainDone)
	return s, nil
}

func (s *execSession) startChild(rows, cols int) error {
	cmd := s.cmd
	// Setsid creates both a new session and a new process group
	// (sid == pgid == pid) without a controlling terminal, preventing the
	// leader from calling setpgid(2) to leave its process group.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: s.tty}
	if s.tty {
		ptmx, pts, err := openPTY(cmp.Or(rows, protocol.DefaultPTYRows), cmp.Or(cols, protocol.DefaultPTYCols))
		if err != nil {
			return err
		}
		defer pts.Close()
		s.ptmx = ptmx
		cmd.Stdin, cmd.Stdout, cmd.Stderr = pts, pts, pts
	} else {
		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			return fmt.Errorf("create stdout pipe: %w", err)
		}
		defer stdoutW.Close()
		s.stdoutPipe, cmd.Stdout = stdoutR, stdoutW

		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			return fmt.Errorf("create stderr pipe: %w", err)
		}
		defer stderrW.Close()
		s.stderrPipe, cmd.Stderr = stderrR, stderrW

		if s.id != "" {
			stdinR, stdinW, err := os.Pipe()
			if err != nil {
				return fmt.Errorf("create stdin pipe: %w", err)
			}
			defer stdinR.Close()
			s.stdinPipe, cmd.Stdin = stdinW, stdinR
		}
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start command: %w", err)
	}
	return nil
}

func (s *execSession) monitor(drainDone <-chan struct{}) {
	// Wait for the leader process to exit WITHOUT reaping its PID yet so the
	// kernel keeps the PID/PGID pinned while remaining process-group members
	// are terminated and pipes/PTY finish draining.
	//
	// If waitid(2) fails, we fail closed using the exact same teardown sequence:
	// terminate the still-pinned process group before reaping so signaling can
	// never race with PID reuse, and bound draining independently.
	if _, err := waitProcessNoReap(s.pgid, 0); err != nil {
		slog.Error("wait for command leader failed", "error", err)
	}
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
	grace := time.NewTimer(defaultKillDrainGrace)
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
	defer s.stateMu.Unlock()
	if s.exited || s.killed {
		return
	}
	// If the leader has already exited (including via external/self SIGKILL)
	// before monitor acquires stateMu, do not misclassify it as timed out.
	if s.pgid > 0 {
		if exited, err := waitProcessNoReap(s.pgid, syscall.WNOHANG); err != nil {
			slog.Error("check command timeout failed", "error", err)
		} else if exited {
			return
		}
	}
	s.timedOut = true
	s.killed = true
	s.signalProcessGroupLocked()
}

func (s *execSession) killAndWait() {
	s.killProcessGroup()
	<-s.done
}

func (s *execSession) killProcessGroup() {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.killed = true
	s.signalProcessGroupLocked()
}

func (s *execSession) signalProcessGroupLocked() {
	if s.exited || s.pgid <= 0 {
		return
	}
	if err := syscall.Kill(-s.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		slog.Error("kill command group failed", "error", err)
	}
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
	if !time.Now().Before(deadline) {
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
		if err := s.writeInput(ctx, target, input, deadline); err != nil {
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
	select {
	case <-s.writeSem:
		return nil
	default:
	}
	select {
	case <-s.writeSem:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(deadline)):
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

func (s *execSession) tryLiveResponse(ctx context.Context) (*protocol.ExecResponse, error) {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if err := ctx.Err(); err != nil {
		s.notifyOutput()
		return nil, err
	}
	if s.terminalClaimed {
		return nil, nil
	}
	select {
	case <-s.done:
		return nil, nil
	default:
	}
	return s.liveResponseLocked(), nil
}

func (s *execSession) notifyOutput() {
	if s.collector.HasUnread() {
		select {
		case s.outputCh <- struct{}{}:
		default:
		}
	}
}

func (s *execSession) liveResponseLocked() *protocol.ExecResponse {
	stdout, stderr, truncated, spoolPath := s.collector.Snapshot(false)
	return &protocol.ExecResponse{
		SessionID: s.id,
		Running:   true,
		Stdout:    stdout,
		Stderr:    stderr,
		Truncated: truncated,
		SpoolPath: spoolPath,
	}
}

func (s *execSession) finalResponse() *protocol.ExecResponse {
	s.snapMu.Lock()
	s.terminalClaimed = true
	stdout, stderr, truncated, spoolPath := s.collector.Snapshot(true)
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

func (s *execSession) closeStdinPipe() {
	if s.stdinPipe != nil {
		s.stdinCloseOnce.Do(func() {
			_ = s.stdinPipe.Close()
		})
	}
}

func (s *execSession) closeReadFDs() {
	s.readCloseOnce.Do(func() {
		for _, f := range []*os.File{s.ptmx, s.stdoutPipe, s.stderrPipe} {
			if f != nil {
				_ = f.Close()
			}
		}
	})
}

func (s *execSession) closeAllFDs() {
	s.closeStdinPipe()
	s.closeReadFDs()
}

func (s *execSession) drain(file *os.File, emit func([]byte)) {
	buf := make([]byte, readBufferSize)
	for {
		n, err := file.Read(buf)
		if n > 0 {
			emit(buf[:n])
			s.notifyOutput()
		}
		if err != nil {
			if err != io.EOF && !errors.Is(err, os.ErrClosed) && !(s.tty && errors.Is(err, syscall.EIO)) {
				slog.Error("read command output failed", "error", err)
			}
			return
		}
	}
}

func (s *execSession) writeInput(ctx context.Context, f *os.File, input string, deadline time.Time) error {
	if err := f.SetWriteDeadline(deadline); err != nil {
		// Deadline setup can race with teardown before done is closed.
		s.stateMu.Lock()
		defer s.stateMu.Unlock()
		if s.exited {
			return os.ErrClosed
		}
		return err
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

	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := f.WriteString(input); err != nil {
		return cmp.Or(ctx.Err(), err)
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

// Wait or poll without reaping the leader, keeping the PID and PGID pinned
// until process-group cleanup and output draining finish.
func waitProcessNoReap(pid, flags int) (bool, error) {
	var si siginfoChild
	for {
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			uintptr(waitidPPID),
			uintptr(pid),
			uintptr(unsafe.Pointer(&si)),
			uintptr(waitidWExited|waitidWNoWait|flags),
			0,
			0,
		)
		runtime.KeepAlive(&si)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return false, errno
		}
		return si.Signo == int32(syscall.SIGCHLD) && si.Pid == int32(pid), nil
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
	slog.Error("reap command failed", "error", err)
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
	if req.TimeoutSec < 0 {
		return fmt.Errorf("%w: timeout_sec must be non-negative", ErrInvalidRequest)
	}
	if int64(req.TimeoutSec) > maxRepresentableTimeoutS {
		return fmt.Errorf("%w: timeout_sec overflows duration", ErrInvalidRequest)
	}
	return validateYield(req.YieldMs)
}

func validateExecInputRequest(req protocol.ExecInputRequest) error {
	if err := protocol.ValidateChatID(req.ChatID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := protocol.ValidateSessionID(req.SessionID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return validateYield(req.YieldMs)
}

func validateYield(yieldMs int) error {
	if yieldMs < 0 {
		return fmt.Errorf("%w: yield_ms must be non-negative", ErrInvalidRequest)
	}
	if int64(yieldMs) > math.MaxInt64/int64(time.Millisecond) {
		return fmt.Errorf("%w: yield_ms overflows duration", ErrInvalidRequest)
	}
	return nil
}
