//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func newTestRunner(t *testing.T, opts ...RunnerOption) (*Workspace, *Runner) {
	t.Helper()
	ws, err := OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatalf("OpenWorkspace: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close() })

	r, err := NewRunner(ws, opts...)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return ws, r
}

func waitForPIDDead(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if isPIDDeadOrZombie(pid) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("process %d is still alive after %v", pid, timeout)
}

func isPIDDeadOrZombie(pid int) bool {
	if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
		return true
	}
	statBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	// Format: "<pid> (<comm>) <state> ..." — find the last ')' to skip comm safely.
	s := string(statBytes)
	idx := strings.LastIndexByte(s, ')')
	if idx >= 0 && idx+2 < len(s) && s[idx+2] == 'Z' {
		return true
	}
	return false
}

func readPIDFile(t *testing.T, path string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(path)
		if err == nil {
			s := strings.TrimSpace(string(b))
			if s != "" {
				pid, err := strconv.Atoi(s)
				if err == nil && pid > 0 {
					return pid
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for valid PID in %s", path)
	return 0
}

func TestExecOneShotBasicAndCwd(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	resp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_chat1",
		CallID: "call_basic",
		Cmd:    `printf "out:%s\n" "$(pwd)"; printf "err:hello\n" >&2`,
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if resp.Running {
		t.Fatalf("expected Running=false, got true")
	}
	if resp.SessionID != "" {
		t.Fatalf("expected empty SessionID, got %q", resp.SessionID)
	}
	if resp.ExitCode == nil || *resp.ExitCode != 0 {
		t.Fatalf("expected exit_code=0, got %v", resp.ExitCode)
	}
	if resp.TimedOut || resp.Truncated || resp.SpoolPath != "" {
		t.Fatalf("unexpected flags: timedOut=%v truncated=%v spool=%q", resp.TimedOut, resp.Truncated, resp.SpoolPath)
	}

	wantCwd := filepath.Join(ws.RootDir(), "chats", "oc_chat1")
	if got := strings.TrimSpace(resp.Stdout); got != "out:"+wantCwd {
		t.Fatalf("stdout = %q, want %q", got, "out:"+wantCwd)
	}
	if resp.Stderr != "err:hello\n" {
		t.Fatalf("stderr = %q, want %q", resp.Stderr, "err:hello\n")
	}

	// Non-zero exit code still returns nil error with ExitCode populated.
	resp, err = r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_chat1",
		CallID: "call_nonzero",
		Cmd:    `echo fail; exit 42`,
	})
	if err != nil {
		t.Fatalf("Exec non-zero: %v", err)
	}
	if resp.ExitCode == nil || *resp.ExitCode != 42 {
		t.Fatalf("expected exit_code=42, got %v", resp.ExitCode)
	}
	if resp.Stdout != "fail\n" {
		t.Fatalf("stdout = %q, want %q", resp.Stdout, "fail\n")
	}

	// Relative and absolute workspace cwds work.
	resp, err = r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_chat1",
		CallID: "call_relcwd",
		Cmd:    `pwd`,
		Cwd:    "inbox",
	})
	if err != nil {
		t.Fatalf("Exec rel cwd: %v", err)
	}
	if got, want := strings.TrimSpace(resp.Stdout), filepath.Join(wantCwd, "inbox"); got != want {
		t.Fatalf("rel cwd = %q, want %q", got, want)
	}

	sharedDir := filepath.Join(ws.RootDir(), "shared")
	resp, err = r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_chat1",
		CallID: "call_abscwd",
		Cmd:    `pwd`,
		Cwd:    sharedDir,
	})
	if err != nil {
		t.Fatalf("Exec abs cwd: %v", err)
	}
	if got := strings.TrimSpace(resp.Stdout); got != sharedDir {
		t.Fatalf("abs cwd = %q, want %q", got, sharedDir)
	}
}

func TestExecRejectsEscapingCwd(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	if err := ws.EnsureChatDirs("oc_escape"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	escapeLink := filepath.Join(ws.RootDir(), "chats", "oc_escape", "outside")
	if err := os.Symlink("/tmp", escapeLink); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	regularFile := filepath.Join(ws.RootDir(), "chats", "oc_escape", "plain.txt")
	if err := os.WriteFile(regularFile, []byte("hi"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	for _, tc := range []struct {
		name string
		cwd  string
	}{
		{"parent escape", "../../.."},
		{"outside abs", "/etc"},
		{"symlink escape", "outside"},
		{"regular file", "plain.txt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := r.Exec(context.Background(), protocol.ExecRequest{
				ChatID: "oc_escape",
				CallID: "call_esc",
				Cmd:    "pwd",
				Cwd:    tc.cwd,
			})
			if err == nil {
				t.Fatalf("expected error for cwd %q, got nil", tc.cwd)
			}
			if !errors.Is(err, ErrInvalidPath) {
				t.Fatalf("expected ErrInvalidPath for cwd %q, got %v", tc.cwd, err)
			}
		})
	}
}

func TestExecOneShotTimeoutKillsProcessGroup(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	pidFile := filepath.Join(ws.RootDir(), "chats", "oc_to", "child.pid")
	cmd := fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, pidFile)

	resp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:     "oc_to",
		CallID:     "call_to",
		Cmd:        cmd,
		TimeoutSec: 1,
	})
	if err != nil {
		t.Fatalf("Exec timeout: %v", err)
	}
	if resp.Running {
		t.Fatalf("expected Running=false after timeout")
	}
	if !resp.TimedOut {
		t.Fatalf("expected TimedOut=true")
	}
	if resp.ExitCode == nil || *resp.ExitCode == 0 {
		t.Fatalf("expected non-zero exit code after timeout, got %v", resp.ExitCode)
	}

	childPID := readPIDFile(t, pidFile, 2*time.Second)
	waitForPIDDead(t, childPID, 2*time.Second)
}

func TestExecOneShotCancelKillsProcessGroup(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	if err := ws.EnsureChatDirs("oc_cancel"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	pidFile := filepath.Join(ws.RootDir(), "chats", "oc_cancel", "child.pid")
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := r.Exec(ctx, protocol.ExecRequest{
			ChatID:     "oc_cancel",
			CallID:     "call_cancel",
			Cmd:        fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, pidFile),
			TimeoutSec: 30,
		})
		errCh <- err
	}()

	childPID := readPIDFile(t, pidFile, 3*time.Second)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Exec did not return promptly on cancel")
	}

	waitForPIDDead(t, childPID, 2*time.Second)
}

func TestExecSpoolsAndDrainsPastCapWithoutDeadlock(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	const (
		totalBytes = 256 * 1024 // well above Linux 64 KiB pipe buffer
		spoolCap   = 4096
		inlineCap  = 240
	)

	// Emit 256 KiB of 'A's with head/tail markers.
	cmd := fmt.Sprintf(`printf "HEAD:"; head -c %d /dev/zero | tr '\0' 'A'; printf ":TAIL\n"`, totalBytes)
	resp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:         "oc_spool",
		CallID:         "call_spool_1",
		Cmd:            cmd,
		MaxInlineChars: inlineCap,
		MaxSpoolBytes:  spoolCap,
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if resp.ExitCode == nil || *resp.ExitCode != 0 {
		t.Fatalf("expected exit_code=0, got %v", resp.ExitCode)
	}
	if !resp.Truncated {
		t.Fatalf("expected Truncated=true")
	}
	wantSpool := ".tmp/tool_call_spool_1.txt"
	if resp.SpoolPath != wantSpool {
		t.Fatalf("SpoolPath = %q, want %q", resp.SpoolPath, wantSpool)
	}
	if !strings.HasPrefix(resp.Stdout, "HEAD:") || !strings.HasSuffix(resp.Stdout, ":TAIL\n") {
		t.Fatalf("expected head+tail markers in stdout, got %q", resp.Stdout)
	}

	fi, err := os.Stat(filepath.Join(ws.RootDir(), "chats", "oc_spool", wantSpool))
	if err != nil {
		t.Fatalf("Stat spool file: %v", err)
	}
	if fi.Size() != spoolCap {
		t.Fatalf("spool file size = %d, want %d", fi.Size(), spoolCap)
	}
}

func TestExecInteractivePipeLifecycleAndIsolation(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// Fast interactive command exits within YieldMs and does not retain a session.
	fast, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pipe",
		CallID:  "call_fast",
		Cmd:     "echo quick",
		YieldMs: 1000,
	})
	if err != nil {
		t.Fatalf("fast Exec: %v", err)
	}
	if fast.Running || fast.SessionID != "" || fast.ExitCode == nil || *fast.ExitCode != 0 {
		t.Fatalf("unexpected fast response: %+v", fast)
	}
	if fast.Stdout != "quick\n" {
		t.Fatalf("fast stdout = %q, want %q", fast.Stdout, "quick\n")
	}

	// Start a persistent cat process.
	start, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pipe",
		CallID:  "call_cat",
		Cmd:     "cat",
		YieldMs: 80,
	})
	if err != nil {
		t.Fatalf("start cat: %v", err)
	}
	if !start.Running || start.SessionID == "" || start.ExitCode != nil {
		t.Fatalf("expected yielded running session, got %+v", start)
	}
	if err := protocol.ValidateSessionID(start.SessionID); err != nil {
		t.Fatalf("invalid generated SessionID %q: %v", start.SessionID, err)
	}

	// Cross-chat isolation: another chat cannot input or kill this session.
	if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_other",
		SessionID: start.SessionID,
		Input:     "nope\n",
		YieldMs:   50,
	}); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound for cross-chat ExecInput, got %v", err)
	}
	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_other",
		SessionID: start.SessionID,
	}); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound for cross-chat ExecKill, got %v", err)
	}

	// Send first line.
	step1, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_pipe",
		SessionID: start.SessionID,
		Input:     "alpha\n",
		YieldMs:   100,
	})
	if err != nil {
		t.Fatalf("step1 ExecInput: %v", err)
	}
	if !step1.Running || step1.SessionID != start.SessionID {
		t.Fatalf("expected still running, got %+v", step1)
	}
	if step1.Stdout != "alpha\n" {
		t.Fatalf("step1 stdout = %q, want %q", step1.Stdout, "alpha\n")
	}

	// Send second line and close stdin so cat exits cleanly.
	step2, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:     "oc_pipe",
		SessionID:  start.SessionID,
		Input:      "beta\n",
		CloseStdin: true,
		YieldMs:    1000,
	})
	if err != nil {
		t.Fatalf("step2 ExecInput: %v", err)
	}
	if step2.Running || step2.ExitCode == nil || *step2.ExitCode != 0 {
		t.Fatalf("expected clean exit, got %+v", step2)
	}
	if step2.Stdout != "beta\n" {
		t.Fatalf("step2 stdout = %q, want %q", step2.Stdout, "beta\n")
	}

	// Session is now reaped.
	if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_pipe",
		SessionID: start.SessionID,
		YieldMs:   50,
	}); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound after reap, got %v", err)
	}
}

func TestExecInputAfterCloseStdinRejectedWhileRunning(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	start, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_close",
		CallID:  "call_close",
		Cmd:     `cat >/dev/null; sleep 5`,
		YieldMs: 80,
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if !start.Running {
		t.Fatalf("expected running session")
	}

	// Close stdin while process keeps running.
	res, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:     "oc_close",
		SessionID:  start.SessionID,
		CloseStdin: true,
		YieldMs:    80,
	})
	if err != nil {
		t.Fatalf("close stdin: %v", err)
	}
	if !res.Running {
		t.Fatalf("expected still running after CloseStdin")
	}

	// Further non-empty input fails with ErrInvalidRequest.
	if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_close",
		SessionID: start.SessionID,
		Input:     "too late\n",
		YieldMs:   50,
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest writing after CloseStdin, got %v", err)
	}

	// Empty poll still succeeds while running.
	poll, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_close",
		SessionID: start.SessionID,
		YieldMs:   50,
	})
	if err != nil || !poll.Running {
		t.Fatalf("empty poll after CloseStdin: resp=%+v err=%v", poll, err)
	}

	// Clean up with ExecKill.
	killed, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_close",
		SessionID: start.SessionID,
	})
	if err != nil || killed.Running || killed.ExitCode == nil {
		t.Fatalf("ExecKill: resp=%+v err=%v", killed, err)
	}
}

func TestExecRetainedExitAndRetentionExpiry(t *testing.T) {
	t.Parallel()

	t.Run("reaped_between_calls", func(t *testing.T) {
		t.Parallel()
		_, r := newTestRunner(t, WithExitedRetention(2*time.Second))

		s1, err := r.Exec(context.Background(), protocol.ExecRequest{
			ChatID:  "oc_retain",
			CallID:  "call_r1",
			Cmd:     `sleep 0.12; echo finished; exit 7`,
			YieldMs: 40,
		})
		if err != nil || !s1.Running {
			t.Fatalf("s1 Exec: resp=%+v err=%v", s1, err)
		}
		time.Sleep(250 * time.Millisecond)

		reapStart := time.Now()
		reaped, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
			ChatID:    "oc_retain",
			SessionID: s1.SessionID,
			YieldMs:   5000, // must return immediately since already exited
		})
		if err != nil {
			t.Fatalf("reap ExecInput: %v", err)
		}
		if time.Since(reapStart) > 500*time.Millisecond {
			t.Fatalf("reap waited %v, expected immediate return", time.Since(reapStart))
		}
		if reaped.Running || reaped.ExitCode == nil || *reaped.ExitCode != 7 {
			t.Fatalf("expected exited with code 7, got %+v", reaped)
		}
		if reaped.Stdout != "finished\n" {
			t.Fatalf("reaped stdout = %q, want %q", reaped.Stdout, "finished\n")
		}
		if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
			ChatID:    "oc_retain",
			SessionID: s1.SessionID,
			YieldMs:   50,
		}); !errors.Is(err, ErrSessionNotFound) {
			t.Fatalf("expected ErrSessionNotFound on second reap, got %v", err)
		}
	})

	t.Run("retention_expiry", func(t *testing.T) {
		t.Parallel()
		_, r := newTestRunner(t, WithExitedRetention(120*time.Millisecond))

		s2, err := r.Exec(context.Background(), protocol.ExecRequest{
			ChatID:  "oc_retain",
			CallID:  "call_r2",
			Cmd:     `sleep 0.08; echo bye`,
			YieldMs: 30,
		})
		if err != nil || !s2.Running {
			t.Fatalf("s2 Exec: resp=%+v err=%v", s2, err)
		}
		time.Sleep(350 * time.Millisecond)

		if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
			ChatID:    "oc_retain",
			SessionID: s2.SessionID,
			YieldMs:   50,
		}); !errors.Is(err, ErrSessionNotFound) {
			t.Fatalf("expected ErrSessionNotFound after retention expiry, got %v", err)
		}
	})
}

func TestExecInteractiveSessionLifetimeTimeout(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:     "oc_life",
		CallID:     "call_life",
		Cmd:        `echo started; sleep 30`,
		YieldMs:    80,
		TimeoutSec: 1,
	})
	if err != nil || !s.Running {
		t.Fatalf("Exec: resp=%+v err=%v", s, err)
	}

	// Poll until the 1s lifetime timeout kills the session.
	res, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_life",
		SessionID: s.SessionID,
		YieldMs:   3000,
	})
	if err != nil {
		t.Fatalf("ExecInput: %v", err)
	}
	if res.Running || !res.TimedOut || res.ExitCode == nil {
		t.Fatalf("expected timed out exit, got %+v", res)
	}
}

func TestExecKillKillsProcessGroupAndEscapedGrandchildDoesNotHang(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t, WithKillDrainGrace(120*time.Millisecond))

	if err := ws.EnsureChatDirs("oc_kill"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	pidFile := filepath.Join(ws.RootDir(), "chats", "oc_kill", "sub.pid")

	// Spawn a child in the same process group and verify ExecKill terminates it.
	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_kill",
		CallID:  "call_kill_pg",
		Cmd:     fmt.Sprintf(`echo hello; sleep 60 & echo $! > %q; wait`, pidFile),
		YieldMs: 120,
	})
	if err != nil || !s.Running {
		t.Fatalf("Exec: resp=%+v err=%v", s, err)
	}
	childPID := readPIDFile(t, pidFile, 2*time.Second)

	killed, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_kill",
		SessionID: s.SessionID,
	})
	if err != nil {
		t.Fatalf("ExecKill: %v", err)
	}
	if killed.Running || killed.ExitCode == nil || killed.TimedOut {
		t.Fatalf("unexpected kill response: %+v", killed)
	}
	waitForPIDDead(t, childPID, 2*time.Second)

	// Verify ExecKill returns within bounded grace even if an escaped setsid
	// process inherits stdout for a short duration.
	s2, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_kill",
		CallID:  "call_kill_setsid",
		Cmd:     `setsid sleep 1 & echo alive; sleep 60`,
		YieldMs: 120,
	})
	if err != nil || !s2.Running {
		t.Fatalf("Exec setsid: resp=%+v err=%v", s2, err)
	}
	start := time.Now()
	killed2, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_kill",
		SessionID: s2.SessionID,
	})
	elapsed := time.Since(start)
	if err != nil || killed2.Running {
		t.Fatalf("ExecKill setsid: resp=%+v err=%v", killed2, err)
	}
	if elapsed > 800*time.Millisecond {
		t.Fatalf("ExecKill took %v, expected bounded drain grace", elapsed)
	}
}

func TestExecPTYSizingEchoAndControlKeys(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// Verify explicit Rows/Cols and stderr merged into stdout.
	sizeResp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pty",
		CallID:  "call_pty_size",
		Cmd:     `stty size; printf "from-stderr\n" >&2`,
		TTY:     true,
		Rows:    40,
		Cols:    120,
		YieldMs: 1000,
	})
	if err != nil {
		t.Fatalf("PTY size Exec: %v", err)
	}
	if sizeResp.Running || sizeResp.ExitCode == nil || *sizeResp.ExitCode != 0 {
		t.Fatalf("expected clean PTY exit, got %+v", sizeResp)
	}
	if !strings.Contains(sizeResp.Stdout, "40 120") {
		t.Fatalf("expected stty size '40 120' in stdout, got %q", sizeResp.Stdout)
	}
	if !strings.Contains(sizeResp.Stdout, "from-stderr") {
		t.Fatalf("expected stderr merged into PTY stdout, got %q", sizeResp.Stdout)
	}
	if sizeResp.Stderr != "" {
		t.Fatalf("expected empty Stderr in TTY mode, got %q", sizeResp.Stderr)
	}

	// Interactive PTY session: send input, verify CloseStdin is rejected (400),
	// then interrupt with Ctrl-C (\x03).
	sess, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pty",
		CallID:  "call_pty_ctrlc",
		Cmd:     `echo ready; cat`,
		TTY:     true,
		YieldMs: 120,
	})
	if err != nil || !sess.Running {
		t.Fatalf("PTY start: resp=%+v err=%v", sess, err)
	}

	// CloseStdin on TTY must return ErrInvalidRequest without destroying session.
	if _, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:     "oc_pty",
		SessionID:  sess.SessionID,
		CloseStdin: true,
		YieldMs:    50,
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest for CloseStdin on TTY, got %v", err)
	}

	// Send line to cat on PTY.
	echoResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_pty",
		SessionID: sess.SessionID,
		Input:     "ping\n",
		YieldMs:   150,
	})
	if err != nil || !echoResp.Running {
		t.Fatalf("PTY input: resp=%+v err=%v", echoResp, err)
	}
	if !strings.Contains(echoResp.Stdout, "ping") {
		t.Fatalf("expected 'ping' in PTY output, got %q", echoResp.Stdout)
	}

	// Send Ctrl-C (\x03) to interrupt cat via controlling terminal SIGINT.
	intResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_pty",
		SessionID: sess.SessionID,
		Input:     "\x03",
		YieldMs:   1000,
	})
	if err != nil {
		t.Fatalf("PTY Ctrl-C: %v", err)
	}
	if intResp.Running || intResp.ExitCode == nil || *intResp.ExitCode == 0 {
		t.Fatalf("expected non-zero exit after Ctrl-C, got %+v", intResp)
	}
}

func TestExecPTYCtrlDEOFAndKill(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// Ctrl-D (\x04) cleanly terminates cat in canonical PTY mode.
	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pty2",
		CallID:  "call_pty_eof",
		Cmd:     `cat`,
		TTY:     true,
		YieldMs: 100,
	})
	if err != nil || !s.Running {
		t.Fatalf("PTY cat: resp=%+v err=%v", s, err)
	}

	eofResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_pty2",
		SessionID: s.SessionID,
		Input:     "\x04",
		YieldMs:   1000,
	})
	if err != nil {
		t.Fatalf("PTY Ctrl-D: %v", err)
	}
	if eofResp.Running || eofResp.ExitCode == nil || *eofResp.ExitCode != 0 {
		t.Fatalf("expected exit_code=0 after Ctrl-D, got %+v", eofResp)
	}

	// ExecKill on a TTY session cleanly terminates and unblocks PTY drain.
	s2, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_pty2",
		CallID:  "call_pty_kill",
		Cmd:     `trap '' TERM; sleep 60`,
		TTY:     true,
		YieldMs: 100,
	})
	if err != nil || !s2.Running {
		t.Fatalf("PTY trap: resp=%+v err=%v", s2, err)
	}
	killResp, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_pty2",
		SessionID: s2.SessionID,
	})
	if err != nil || killResp.Running || killResp.ExitCode == nil {
		t.Fatalf("PTY ExecKill: resp=%+v err=%v", killResp, err)
	}
}

func TestExecMaxSessionsAndRunnerClose(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t, WithMaxSessions(2))

	s1, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_cap",
		CallID:  "call_s1",
		Cmd:     "sleep 30",
		YieldMs: 50,
	})
	if err != nil || !s1.Running {
		t.Fatalf("s1: resp=%+v err=%v", s1, err)
	}
	s2, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_cap",
		CallID:  "call_s2",
		Cmd:     "sleep 30",
		YieldMs: 50,
	})
	if err != nil || !s2.Running {
		t.Fatalf("s2: resp=%+v err=%v", s2, err)
	}

	// 3rd interactive session hits ErrTooManySessions.
	if _, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_cap",
		CallID:  "call_s3",
		Cmd:     "sleep 30",
		YieldMs: 50,
	}); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions, got %v", err)
	}

	// Killing one frees capacity.
	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_cap",
		SessionID: s1.SessionID,
	}); err != nil {
		t.Fatalf("ExecKill s1: %v", err)
	}

	pidFile := filepath.Join(ws.RootDir(), "chats", "oc_cap", "close.pid")
	s3, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_cap",
		CallID:  "call_s3_ok",
		Cmd:     fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, pidFile),
		YieldMs: 120,
	})
	if err != nil || !s3.Running {
		t.Fatalf("s3 after free: resp=%+v err=%v", s3, err)
	}
	childPID := readPIDFile(t, pidFile, 2*time.Second)

	// Runner.Close() terminates all remaining live sessions and rejects new calls.
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitForPIDDead(t, childPID, 2*time.Second)

	if _, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_cap",
		CallID: "call_after_close",
		Cmd:    "echo hi",
	}); !errors.Is(err, ErrRunnerClosed) {
		t.Fatalf("expected ErrRunnerClosed after Close, got %v", err)
	}
}

func TestRunnerConcurrentCloseWaitsForLaunch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, runner := newTestRunner(t)
		if err := runner.beginExec(false); err != nil {
			t.Fatal(err)
		}
		finished := make(chan error, 2)
		for range 2 {
			go func() { finished <- runner.Close() }()
		}
		synctest.Wait()
		if len(finished) != 0 {
			t.Error("Close returned with a launch still in flight")
		}
		runner.inFlight.Done()
		for range 2 {
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestExecValidationErrors(t *testing.T) {
	t.Parallel()
	if _, err := NewRunner(nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest for nil workspace, got %v", err)
	}

	_, r := newTestRunner(t)

	badExecs := []protocol.ExecRequest{
		{ChatID: "../bad", CallID: "c1", Cmd: "echo hi"},
		{ChatID: "oc_ok", CallID: "bad/id", Cmd: "echo hi"},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "   "},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo\x00hi"},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", Rows: -1},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", Rows: 70000},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", Cols: -1},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", Cols: 70000},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", YieldMs: -1},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", TimeoutSec: -1},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", MaxInlineChars: -1},
		{ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", MaxSpoolBytes: -1},
	}
	if int64(math.MaxInt) > maxRepresentableTimeoutS {
		overflowTimeout := int64(maxRepresentableTimeoutS) + 1
		badExecs = append(badExecs, protocol.ExecRequest{
			ChatID: "oc_ok", CallID: "c1", Cmd: "echo hi", TimeoutSec: int(overflowTimeout),
		})
	}
	for i, req := range badExecs {
		if _, err := r.Exec(context.Background(), req); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("badExecs[%d]: expected ErrInvalidRequest, got %v", i, err)
		}
	}

	badInputs := []protocol.ExecInputRequest{
		{ChatID: "bad/id", SessionID: "sess_1"},
		{ChatID: "oc_ok", SessionID: "bad/id"},
		{ChatID: "oc_ok", SessionID: "sess_1", YieldMs: -1},
		{ChatID: "oc_ok", SessionID: "sess_1", MaxInlineChars: -1},
	}
	for i, req := range badInputs {
		if _, err := r.ExecInput(context.Background(), req); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("badInputs[%d]: expected ErrInvalidRequest, got %v", i, err)
		}
	}

	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "bad/id",
		SessionID: "sess_1",
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest for bad kill chat_id, got %v", err)
	}
	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_ok",
		SessionID: "bad/id",
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest for bad kill session_id, got %v", err)
	}
}

func TestCanceledHandoffKeepsSlotUntilTeardown(t *testing.T) {
	_, runner := newTestRunner(t, WithMaxSessions(1))
	if err := runner.beginExec(true); err != nil {
		t.Fatal(err)
	}
	runner.inFlight.Done()
	defer runner.releaseInteractiveSlot()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	session := &execSession{id: "pending", done: make(chan struct{})}
	if _, err := runner.commitInteractiveSession(ctx, session); !errors.Is(err, context.Canceled) {
		t.Fatalf("handoff error = %v, want cancellation", err)
	}
	if err := runner.beginExec(true); err == nil {
		runner.inFlight.Done()
		t.Fatal("admitted another session before the canceled command was reaped")
	} else if !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("beginExec error = %v, want session limit", err)
	}
}

func TestExecInteractiveCancelKillsAndReleasesReservation(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t, WithMaxSessions(1))

	if err := ws.EnsureChatDirs("oc_ic"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	pidFile := filepath.Join(ws.RootDir(), "chats", "oc_ic", "ic.pid")
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, err := r.Exec(ctx, protocol.ExecRequest{
			ChatID:  "oc_ic",
			CallID:  "call_ic",
			Cmd:     fmt.Sprintf(`sleep 60 & echo $! > %q; wait`, pidFile),
			YieldMs: 10000,
		})
		errCh <- err
	}()

	childPID := readPIDFile(t, pidFile, 3*time.Second)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("interactive Exec did not return promptly on cancel")
	}
	waitForPIDDead(t, childPID, 2*time.Second)

	// Capacity of 1 must be available again because the cancelled session was never committed.
	okResp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_ic",
		CallID:  "call_ic_next",
		Cmd:     "echo recovered",
		YieldMs: 1000,
	})
	if err != nil {
		t.Fatalf("Exec after interactive cancel: %v", err)
	}
	if okResp.Stdout != "recovered\n" {
		t.Fatalf("stdout = %q, want %q", okResp.Stdout, "recovered\n")
	}
}

func TestExecInputContextCancelKeepsSessionAliveAndKillInterruptsPoll(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_poll",
		CallID:  "call_poll",
		Cmd:     "cat",
		YieldMs: 60,
	})
	if err != nil || !s.Running {
		t.Fatalf("start cat: resp=%+v err=%v", s, err)
	}

	// Cancelling ExecInput's context returns ctx.Err() without killing the session.
	pollCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if _, err := r.ExecInput(pollCtx, protocol.ExecInputRequest{
		ChatID:    "oc_poll",
		SessionID: s.SessionID,
		YieldMs:   5000,
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	// Session is still alive and responsive.
	echoResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_poll",
		SessionID: s.SessionID,
		Input:     "still-alive\n",
		YieldMs:   100,
	})
	if err != nil || !echoResp.Running || echoResp.Stdout != "still-alive\n" {
		t.Fatalf("expected live echo after cancelled poll, got resp=%+v err=%v", echoResp, err)
	}

	// ExecKill immediately interrupts a concurrent long-waiting ExecInput.
	inputDone := make(chan struct {
		resp *protocol.ExecResponse
		err  error
	}, 1)
	go func() {
		resp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
			ChatID:    "oc_poll",
			SessionID: s.SessionID,
			YieldMs:   10000,
		})
		inputDone <- struct {
			resp *protocol.ExecResponse
			err  error
		}{resp, err}
	}()

	time.Sleep(50 * time.Millisecond)
	killStart := time.Now()
	killResp, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_poll",
		SessionID: s.SessionID,
	})
	if err != nil || killResp.Running || killResp.ExitCode == nil {
		t.Fatalf("ExecKill: resp=%+v err=%v", killResp, err)
	}
	if time.Since(killStart) > 2*time.Second {
		t.Fatalf("ExecKill waited too long: %v", time.Since(killStart))
	}

	select {
	case res := <-inputDone:
		if res.err != nil || res.resp.Running || res.resp.ExitCode == nil {
			t.Fatalf("concurrent ExecInput after kill: resp=%+v err=%v", res.resp, res.err)
		}
		if res.resp.Stdout != "" || res.resp.Stderr != "" {
			t.Fatalf("expected ExecKill to retain terminal output ownership, got stdout=%q stderr=%q", res.resp.Stdout, res.resp.Stderr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("concurrent ExecInput did not wake promptly after ExecKill")
	}
}

func TestStartSessionPinnedCwdSurvivesConcurrentRename(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	if err := ws.EnsureChatDirs("oc_pin"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	origDir := filepath.Join(ws.RootDir(), "chats", "oc_pin", "orig")
	movedDir := filepath.Join(ws.RootDir(), "chats", "oc_pin", "moved")
	if err := os.MkdirAll(origDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(origDir, "marker.txt"), []byte("pinned-ok"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	dirFile, err := ws.OpenDirPinned("oc_pin", "orig")
	if err != nil {
		t.Fatalf("OpenDirPinned: %v", err)
	}
	defer dirFile.Close()

	// Rename orig -> moved and replace orig with a symlink pointing outside /workspace.
	if err := os.Rename(origDir, movedDir); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := os.Symlink("/etc", origDir); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	s, err := r.startSession(protocol.ExecRequest{
		ChatID:     "oc_pin",
		CallID:     "call_pin",
		Cmd:        `pwd; cat marker.txt`,
		TimeoutSec: 5,
	}, "", dirFile)
	if err != nil {
		t.Fatalf("startSession: %v", err)
	}
	_ = dirFile.Close()

	<-s.done
	resp := s.finalResponse(protocol.MaxInlineChars)
	if resp.ExitCode == nil || *resp.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %+v", resp)
	}
	if !strings.Contains(resp.Stdout, movedDir) || !strings.Contains(resp.Stdout, "pinned-ok") {
		t.Fatalf("expected child to run in pinned moved dir with marker, got %q", resp.Stdout)
	}
}

func TestExecInputPollWakesOnUnreadOutput(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// Start a command that emits output after 120ms and keeps running.
	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_wake",
		CallID:  "call_wake",
		Cmd:     `sleep 0.12; echo burst1; echo burst2; sleep 30`,
		YieldMs: 40,
	})
	if err != nil || !s.Running {
		t.Fatalf("start: resp=%+v err=%v", s, err)
	}

	// Empty-input poll with a large 5s YieldMs should wake up shortly after output arrives.
	pollStart := time.Now()
	pollResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_wake",
		SessionID: s.SessionID,
		YieldMs:   5000,
	})
	elapsed := time.Since(pollStart)
	if err != nil {
		t.Fatalf("poll ExecInput: %v", err)
	}
	if !pollResp.Running {
		t.Fatalf("expected still running, got %+v", pollResp)
	}
	if !strings.Contains(pollResp.Stdout, "burst1") || !strings.Contains(pollResp.Stdout, "burst2") {
		t.Fatalf("expected burst1 and burst2 in stdout, got %q", pollResp.Stdout)
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("empty-input poll waited %v instead of waking on unread output", elapsed)
	}

	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_wake",
		SessionID: s.SessionID,
	}); err != nil {
		t.Fatalf("ExecKill: %v", err)
	}
}

func TestExecInputBlockedWriteCancelDeadlineAndRecovery(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	if err := ws.EnsureChatDirs("oc_blk"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}
	goFile := filepath.Join(ws.RootDir(), "chats", "oc_blk", "go")

	// Child does not read stdin until the trigger file exists, then runs cat.
	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_blk",
		CallID:  "call_blk",
		Cmd:     fmt.Sprintf(`while [ ! -f %q ]; do sleep 0.02; done; cat`, goFile),
		YieldMs: 60,
	})
	if err != nil || !s.Running {
		t.Fatalf("start non-reading child: resp=%+v err=%v", s, err)
	}

	// 512 KiB exceeds Linux's 64 KiB pipe buffer, so Writer 1 deterministically
	// blocks inside f.Write while holding writeSem.
	bigPayload := strings.Repeat("x", 512*1024)
	writeCtx, cancelWrite := context.WithCancel(context.Background())
	writer1Err := make(chan error, 1)
	go func() {
		_, err := r.ExecInput(writeCtx, protocol.ExecInputRequest{
			ChatID:    "oc_blk",
			SessionID: s.SessionID,
			Input:     bigPayload,
			YieldMs:   5000,
		})
		writer1Err <- err
	}()

	// Wait until Writer 1 has acquired writeSem and is blocked writing the pipe.
	r.mu.Lock()
	sess := r.sessions[s.SessionID]
	r.mu.Unlock()
	if sess == nil {
		t.Fatalf("session %s missing from runner", s.SessionID)
	}
	acquiredDeadline := time.Now().Add(2 * time.Second)
	for len(sess.writeSem) != 0 {
		if time.Now().After(acquiredDeadline) {
			t.Fatalf("timed out waiting for Writer 1 to acquire writeSem")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Competing queued CloseStdin must hit its yield deadline promptly and must
	// NOT close stdin after its deadline expires.
	queuedStart := time.Now()
	_, err = r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:     "oc_blk",
		SessionID:  s.SessionID,
		CloseStdin: true,
		YieldMs:    80,
	})
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("queued CloseStdin: expected os.ErrDeadlineExceeded, got %v", err)
	}
	if time.Since(queuedStart) > 1*time.Second {
		t.Fatalf("queued CloseStdin took %v, expected prompt deadline", time.Since(queuedStart))
	}

	// Cancelling Writer 1 must unblock f.Write promptly and restore write deadline.
	cancelStart := time.Now()
	cancelWrite()
	select {
	case err := <-writer1Err:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Writer 1: expected context.Canceled, got %v", err)
		}
		if time.Since(cancelStart) > 1*time.Second {
			t.Fatalf("Writer 1 cancel took %v, expected prompt unblock", time.Since(cancelStart))
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Writer 1 did not unblock after cancel")
	}

	// Unblock child so it drains the pipe, then verify a subsequent write +
	// CloseStdin succeeds cleanly (stdin was not closed and write deadline was cleared).
	if err := os.WriteFile(goFile, []byte("1"), 0o644); err != nil {
		t.Fatalf("create trigger file: %v", err)
	}

	finalResp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:     "oc_blk",
		SessionID:  s.SessionID,
		Input:      "\nAFTER_RECOVERY\n",
		CloseStdin: true,
		YieldMs:    3000,
	})
	if err != nil {
		t.Fatalf("recovery ExecInput: %v", err)
	}
	if finalResp.Running || finalResp.ExitCode == nil || *finalResp.ExitCode != 0 {
		t.Fatalf("expected clean exit 0 after recovery, got %+v", finalResp)
	}
	if !strings.Contains(finalResp.Stdout, "AFTER_RECOVERY") {
		t.Fatalf("expected AFTER_RECOVERY in stdout tail, got %q", finalResp.Stdout)
	}
}

func TestExecInputCanceledBeforeSnapshotPreservesOutput(t *testing.T) {
	_, runner := newTestRunner(t)
	session := &execSession{
		id:        "pending",
		chatID:    "chat",
		collector: newOutputCollector(nil, "chat", "call", 100, 1024),
		outputCh:  make(chan struct{}, 1),
		done:      make(chan struct{}),
	}
	runner.sessions[session.id] = session
	session.collector.WriteStdout([]byte("unread"))
	ctx, cancel := context.WithCancel(t.Context())
	session.snapMu.Lock()
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		close(started)
		_, err := runner.liveOrKilledResponse(ctx, session, 100)
		result <- err
	}()
	<-started
	cancel()
	session.snapMu.Unlock()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("snapshot error = %v, want cancellation", err)
	}
	if len(session.outputCh) != 1 {
		t.Fatal("canceled snapshot did not restore output notification")
	}
	resp, err := runner.ExecInput(t.Context(), protocol.ExecInputRequest{
		ChatID: session.chatID, SessionID: session.id, YieldMs: 50,
	})
	if err != nil || resp.Stdout != "unread" || session.collector.HasUnread() {
		t.Fatalf("next poll: resp=%+v err=%v", resp, err)
	}
}

func TestExecInputStalePollNeverReturnsRunningAfterFinalResponse(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_stale",
		CallID:  "call_stale",
		Cmd:     `sleep 0.1; echo final-line; exit 3`,
		YieldMs: 30,
	})
	if err != nil || !s.Running {
		t.Fatalf("start: resp=%+v err=%v", s, err)
	}

	r.mu.Lock()
	sess := r.sessions[s.SessionID]
	r.mu.Unlock()
	if sess == nil {
		t.Fatalf("session %s missing", s.SessionID)
	}

	// Wait for the process to exit and let one ExecInput reap the final response.
	<-sess.done
	winner, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_stale",
		SessionID: s.SessionID,
		YieldMs:   1000,
	})
	if err != nil {
		t.Fatalf("winner ExecInput: %v", err)
	}
	if winner.Running || winner.ExitCode == nil || *winner.ExitCode != 3 || winner.Stdout != "final-line\n" {
		t.Fatalf("unexpected winner response: %+v", winner)
	}

	// A stale poll that held a reference to sess before removal must NOT return
	// Running:true; liveOrKilledResponse must return terminal status without stealing output.
	staleResp, err := r.liveOrKilledResponse(context.Background(), sess, protocol.MaxInlineChars)
	if err != nil {
		t.Fatalf("stale liveOrKilledResponse: %v", err)
	}
	if staleResp.Running || staleResp.SessionID != "" || staleResp.ExitCode == nil || *staleResp.ExitCode != 3 {
		t.Fatalf("expected terminal status for stale poll, got %+v", staleResp)
	}
	if staleResp.Stdout != "" || staleResp.Stderr != "" {
		t.Fatalf("expected empty output for stale poll, got stdout=%q stderr=%q", staleResp.Stdout, staleResp.Stderr)
	}
}

func TestExecCleanExitTerminatesBackgroundProcessGroupChild(t *testing.T) {
	t.Parallel()
	ws, r := newTestRunner(t)

	if err := ws.EnsureChatDirs("oc_bg"); err != nil {
		t.Fatalf("EnsureChatDirs: %v", err)
	}

	// Case 1: Detached background child redirects stdout/stderr to /dev/null.
	pidFile1 := filepath.Join(ws.RootDir(), "chats", "oc_bg", "bg1.pid")
	resp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_bg",
		CallID: "call_bg1",
		Cmd:    fmt.Sprintf(`sleep 60 >/dev/null 2>&1 & echo $! > %q; echo done`, pidFile1),
	})
	if err != nil {
		t.Fatalf("Exec detached bg: %v", err)
	}
	if resp.Running || resp.TimedOut || resp.ExitCode == nil || *resp.ExitCode != 0 {
		t.Fatalf("expected clean exit 0, got %+v", resp)
	}
	if resp.Stdout != "done\n" {
		t.Fatalf("stdout = %q, want %q", resp.Stdout, "done\n")
	}
	waitForPIDDead(t, readPIDFile(t, pidFile1, 2*time.Second), 2*time.Second)

	// Case 2: Background child keeps inherited stdout/stderr pipes open.
	// Must complete promptly without waiting for TimeoutSec or flipping TimedOut.
	pidFile2 := filepath.Join(ws.RootDir(), "chats", "oc_bg", "bg2.pid")
	start := time.Now()
	resp2, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:     "oc_bg",
		CallID:     "call_bg2",
		Cmd:        fmt.Sprintf(`sleep 600 & echo $! > %q; echo done`, pidFile2),
		TimeoutSec: 5,
	})
	if err != nil {
		t.Fatalf("Exec open-pipe bg: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Exec waited %v for background child holding stdout open", time.Since(start))
	}
	if resp2.Running || resp2.TimedOut || resp2.ExitCode == nil || *resp2.ExitCode != 0 {
		t.Fatalf("expected clean non-timed-out exit 0, got %+v", resp2)
	}
	if resp2.Stdout != "done\n" {
		t.Fatalf("stdout = %q, want %q", resp2.Stdout, "done\n")
	}
	waitForPIDDead(t, readPIDFile(t, pidFile2, 2*time.Second), 2*time.Second)
}

func TestExecInputCancelledPollRestoresOutputNotification(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// Use a long coalesce window and explicit hooks so Poll 1 is deterministically
	// canceled while coalescing regardless of goroutine scheduling delays.
	waiting := make(chan struct{}, 1)
	coalescing := make(chan struct{}, 1)
	r.pollCoalesce = 2 * time.Second
	r.onPollWait = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	r.onPollCoalesce = func() {
		select {
		case coalescing <- struct{}{}:
		default:
		}
	}

	s, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_renotify",
		CallID:  "call_renotify",
		Cmd:     `sleep 30`,
		YieldMs: 40,
	})
	if err != nil || !s.Running {
		t.Fatalf("start: resp=%+v err=%v", s, err)
	}

	r.mu.Lock()
	sess := r.sessions[s.SessionID]
	r.mu.Unlock()
	if sess == nil {
		t.Fatalf("session %s missing", s.SessionID)
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	p1Err := make(chan error, 1)
	go func() {
		_, err := r.ExecInput(ctx1, protocol.ExecInputRequest{
			ChatID:    "oc_renotify",
			SessionID: s.SessionID,
			YieldMs:   5000,
		})
		p1Err <- err
	}()

	// Wait until Poll 1 has passed HasUnread() and is entering the outputCh select.
	select {
	case <-waiting:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Poll 1 to enter wait select")
	}

	// Deliver unread output and wait until Poll 1 explicitly enters coalescing.
	sess.collector.WriteStdout([]byte("hello-peer\n"))
	sess.notifyOutput()
	select {
	case <-coalescing:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Poll 1 to enter coalesce window")
	}

	// Cancel Poll 1 while it is guaranteed to be inside the 2s coalesce select.
	cancel1()
	select {
	case err := <-p1Err:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Poll 1: expected context.Canceled, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("Poll 1 did not return after cancel")
	}

	// Verify Poll 1 restored the outputCh notification token.
	select {
	case <-sess.outputCh:
		sess.notifyOutput()
	default:
		t.Fatalf("expected canceled Poll 1 to restore outputCh notification")
	}

	// Peer poll must receive the unconsumed output immediately.
	pollStart := time.Now()
	p2Resp, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
		ChatID:    "oc_renotify",
		SessionID: s.SessionID,
		YieldMs:   5000,
	})
	if err != nil {
		t.Fatalf("Poll 2: %v", err)
	}
	if time.Since(pollStart) > 500*time.Millisecond {
		t.Fatalf("Poll 2 waited %v, expected immediate unread output", time.Since(pollStart))
	}
	if p2Resp.Stdout != "hello-peer\n" {
		t.Fatalf("Poll 2 stdout = %q, want %q", p2Resp.Stdout, "hello-peer\n")
	}

	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_renotify",
		SessionID: s.SessionID,
	}); err != nil {
		t.Fatalf("ExecKill: %v", err)
	}
}

func TestMonitorClearsTimedOutOnCleanExitRace(t *testing.T) {
	t.Parallel()
	if got := unsafe.Sizeof(siginfoChild{}); got != 128 {
		t.Fatalf("sizeof(siginfoChild) = %d, want 128", got)
	}
	_, r := newTestRunner(t)

	// Deterministically inject triggerTimeout right after waitid reports leader
	// exit and before monitor marks s.exited = true.
	r.onLeaderExited = func(s *execSession) {
		s.triggerTimeout()
	}

	cases := []struct {
		name     string
		cmd      string
		wantCode int
	}{
		{"exit_zero", "echo ok; exit 0", 0},
		{"exit_nonzero", "exit 7", 7},
		{"sigterm", "kill -TERM $$", 128 + int(syscall.SIGTERM)},
		{"sigkill", "kill -KILL $$", 128 + int(syscall.SIGKILL)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := r.Exec(context.Background(), protocol.ExecRequest{
				ChatID:     "oc_race",
				CallID:     "call_" + tc.name,
				Cmd:        tc.cmd,
				TimeoutSec: 30,
			})
			if err != nil {
				t.Fatalf("Exec %s: %v", tc.name, err)
			}
			if resp.Running {
				t.Fatalf("expected Running=false, got true")
			}
			if resp.TimedOut {
				t.Fatalf("expected TimedOut=false when leader had already exited before timeout, got true (resp=%+v)", resp)
			}
			if resp.ExitCode == nil || *resp.ExitCode != tc.wantCode {
				t.Fatalf("exit_code = %v, want %d", resp.ExitCode, tc.wantCode)
			}
		})
	}
}

func TestExecKillHoldsSessionSlotUntilTeardownCompletes(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t, WithMaxSessions(1), WithKillDrainGrace(300*time.Millisecond))

	// Spawn a detached sleeper holding stdout open so ExecKill's teardown waits
	// for killDrainGrace (~300ms) after takeSession removes the session ID.
	s1, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_slot",
		CallID:  "call_slot1",
		Cmd:     `setsid sleep 1 & echo ready; sleep 60`,
		YieldMs: 120,
	})
	if err != nil || !s1.Running {
		t.Fatalf("start s1: resp=%+v err=%v", s1, err)
	}
	if !strings.Contains(s1.Stdout, "ready") {
		poll, err := r.ExecInput(context.Background(), protocol.ExecInputRequest{
			ChatID:    "oc_slot",
			SessionID: s1.SessionID,
			YieldMs:   1000,
		})
		if err != nil || !poll.Running || !strings.Contains(poll.Stdout, "ready") {
			t.Fatalf("wait for ready: resp=%+v err=%v", poll, err)
		}
	}

	r.mu.Lock()
	sess1 := r.sessions[s1.SessionID]
	r.mu.Unlock()
	if sess1 == nil {
		t.Fatalf("session %s missing", s1.SessionID)
	}

	killDone := make(chan error, 1)
	go func() {
		resp, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
			ChatID:    "oc_slot",
			SessionID: s1.SessionID,
		})
		if err == nil && (resp.Running || resp.ExitCode == nil) {
			err = fmt.Errorf("unexpected kill response: %+v", resp)
		}
		killDone <- err
	}()

	// Wait until takeSession has removed s1 from r.sessions while teardown is still in progress.
	waitDeadline := time.Now().Add(2 * time.Second)
	for {
		r.mu.Lock()
		_, stillInMap := r.sessions[s1.SessionID]
		r.mu.Unlock()
		if !stillInMap {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for ExecKill to take session")
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case <-sess1.done:
		t.Fatalf("session finished tearing down before concurrent capacity check")
	default:
	}

	// While s1 is still tearing down, maxSessions=1 must reject a new interactive session.
	if _, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_slot",
		CallID:  "call_slot2",
		Cmd:     "echo nope",
		YieldMs: 100,
	}); !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions during ExecKill teardown, got %v", err)
	}

	// Once ExecKill finishes, the slot is released and a new interactive session succeeds.
	select {
	case err := <-killDone:
		if err != nil {
			t.Fatalf("ExecKill: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("ExecKill did not finish promptly")
	}

	s3, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_slot",
		CallID:  "call_slot3",
		Cmd:     "echo slot-freed",
		YieldMs: 1000,
	})
	if err != nil {
		t.Fatalf("Exec after ExecKill teardown: %v", err)
	}
	if s3.Stdout != "slot-freed\n" {
		t.Fatalf("stdout = %q, want %q", s3.Stdout, "slot-freed\n")
	}
}

func TestExecNonTTYLeaderIsSessionLeader(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// In /proc/$$/stat, fields after ") " are: state($1) ppid($2) pgrp($3) sid($4) tty_nr($5).
	resp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_sid",
		CallID: "call_sid",
		Cmd:    `stat=$(cat /proc/$$/stat); rest=${stat##*) }; set -- $rest; printf "%s %s %s %s\n" "$$" "$3" "$4" "$5"`,
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if resp.ExitCode == nil || *resp.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %+v", resp)
	}
	fields := strings.Fields(resp.Stdout)
	if len(fields) != 4 {
		t.Fatalf("unexpected /proc/$$/stat output %q", resp.Stdout)
	}
	pid, pgrp, sid, ttyNr := fields[0], fields[1], fields[2], fields[3]
	if pid != pgrp || pid != sid {
		t.Fatalf("expected non-TTY leader pid==pgrp==sid, got pid=%s pgrp=%s sid=%s", pid, pgrp, sid)
	}
	if ttyNr != "0" {
		t.Fatalf("expected no controlling terminal (tty_nr=0) in non-TTY mode, got %s", ttyNr)
	}
}

func TestExecOptionalTimeoutDefaultsToNoneAndAllowsLargeValues(t *testing.T) {
	t.Parallel()
	_, r := newTestRunner(t)

	// One-shot default (TimeoutSec == 0): arms no timeout timer.
	oneShotSawTimer := false
	r.onLeaderExited = func(s *execSession) {
		s.stateMu.Lock()
		oneShotSawTimer = s.timeoutTimer != nil
		s.stateMu.Unlock()
	}
	oneShotResp, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID: "oc_oneshot_noto",
		CallID: "call_oneshot_noto",
		Cmd:    "printf ok",
	})
	r.onLeaderExited = nil
	if err != nil {
		t.Fatalf("Exec(one-shot no timeout): %v", err)
	}
	if oneShotSawTimer {
		t.Errorf("expected no timeoutTimer for one-shot Exec when TimeoutSec == 0")
	}
	if oneShotResp.TimedOut || oneShotResp.Stdout != "ok" {
		t.Errorf("unexpected one-shot response: %+v", oneShotResp)
	}

	// Default (TimeoutSec == 0): interactive session arms no timeout timer.
	respNoTimeout, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:  "oc_notimeout",
		CallID:  "call_notimeout",
		Cmd:     "sleep 30",
		YieldMs: 50,
	})
	if err != nil {
		t.Fatalf("Exec(no timeout): %v", err)
	}
	if !respNoTimeout.Running || respNoTimeout.SessionID == "" {
		t.Fatalf("expected running session, got %+v", respNoTimeout)
	}

	r.mu.Lock()
	sessNoTimeout := r.sessions[respNoTimeout.SessionID]
	r.mu.Unlock()
	if sessNoTimeout == nil {
		t.Fatal("expected session registered in runner")
	}
	sessNoTimeout.stateMu.Lock()
	hasTimer := sessNoTimeout.timeoutTimer != nil
	sessNoTimeout.stateMu.Unlock()
	if hasTimer {
		t.Errorf("expected no timeoutTimer when TimeoutSec == 0, got non-nil timer")
	}
	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_notimeout",
		SessionID: respNoTimeout.SessionID,
	}); err != nil {
		t.Fatalf("ExecKill(no timeout): %v", err)
	}

	// Large optional TimeoutSec (e.g. 24h, well above any 600s cap) is accepted
	// and arms a timer without error or clamping.
	respLargeTimeout, err := r.Exec(context.Background(), protocol.ExecRequest{
		ChatID:     "oc_largeto",
		CallID:     "call_largeto",
		Cmd:        "sleep 30",
		YieldMs:    50,
		TimeoutSec: 86400,
	})
	if err != nil {
		t.Fatalf("Exec(large timeout): %v", err)
	}
	if !respLargeTimeout.Running || respLargeTimeout.SessionID == "" {
		t.Fatalf("expected running session, got %+v", respLargeTimeout)
	}

	r.mu.Lock()
	sessLarge := r.sessions[respLargeTimeout.SessionID]
	r.mu.Unlock()
	if sessLarge == nil {
		t.Fatal("expected large-timeout session registered in runner")
	}
	sessLarge.stateMu.Lock()
	hasLargeTimer := sessLarge.timeoutTimer != nil
	sessLarge.stateMu.Unlock()
	if !hasLargeTimer {
		t.Errorf("expected non-nil timeoutTimer when TimeoutSec == 86400")
	}
	if _, err := r.ExecKill(context.Background(), protocol.ExecKillRequest{
		ChatID:    "oc_largeto",
		SessionID: respLargeTimeout.SessionID,
	}); err != nil {
		t.Fatalf("ExecKill(large timeout): %v", err)
	}
}
