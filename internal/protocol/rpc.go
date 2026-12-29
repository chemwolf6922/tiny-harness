// Package protocol defines the shared HTTP/JSON RPC contract between
// Container A (harness) and Container B (sandboxd).
//
// The agent operates inside Container B exclusively via CLI execution
// (POST /v1/exec for one-shot or interactive PTY/stdin sessions, driven via
// POST /v1/exec/input and terminated via POST /v1/exec/kill).
//
// The file transfer endpoints (PUT/GET /v1/files) exist strictly for the
// harness in Container A to transfer binary files across the container
// boundary (e.g. saving inbound Lark attachments or generated images into
// /workspace, and reading agent-created files out of /workspace for
// send_file, view_image, or image editing).
package protocol

import (
	"errors"
	"regexp"
	"syscall"
	"time"
)

const (
	Version = "0.1.0"

	DefaultSandboxAddr = ":7331"
	DefaultSandboxURL  = "http://sandbox:7331"

	// Allow Docker DNS and a health response half of one 10s healthcheck
	// interval, so an unavailable sandbox cannot stall startup or /status.
	SandboxHealthTimeout = 5 * time.Second

	// A short interactive poll returns control while a command waits for
	// input. The conventional 80x24 terminal size is overridable at launch.
	DefaultExecYieldMs = 5000
	DefaultPTYRows     = 24
	DefaultPTYCols     = 80

	// Aim for roughly 4k tokens of ordinary English output per poll.
	MaxInlineChars = 16000
	// Keep hundreds of previews' worth of raw logs for inspection without
	// letting a single noisy command fill the workspace. Keep draining past it.
	MaxSpoolBytes int64 = 10 << 20 // 10 MiB per command, not per poll.
)

var validIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func ValidateChatID(chatID string) error {
	if len(chatID) > syscall.NAME_MAX-len(".jsonl") || !validIDPattern.MatchString(chatID) {
		return errors.New("invalid chat_id")
	}
	return nil
}

func ValidateCallID(callID string) error {
	if len(callID) > syscall.NAME_MAX-len("tool_")-len(".txt") || !validIDPattern.MatchString(callID) {
		return errors.New("invalid call_id")
	}
	return nil
}

func ValidateSessionID(sessionID string) error {
	if !validIDPattern.MatchString(sessionID) {
		return errors.New("invalid session_id")
	}
	return nil
}

// ErrorResponse is the JSON body returned for non-2xx RPC errors.
type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

// HealthResponse is returned by GET /health.
type HealthResponse struct {
	OK         bool   `json:"ok"`
	Version    string `json:"version"`
	DiskFreeMB int64  `json:"disk_free_mb"`
}

// ExecRequest is the request body for POST /v1/exec (agent CLI execution in Container B).
//
// Execution modes:
//   - One-shot (TTY == false && YieldMs == 0): runs to exit (or optional
//     TimeoutSec when > 0), killing the process group on timeout (TimedOut == true)
//     or client disconnect.
//   - Interactive session (TTY == true || YieldMs > 0): runs with a PTY (when TTY is
//     true) or an open stdin pipe, waiting up to YieldMs for exit before yielding a
//     live SessionID (Running == true, TimedOut == false) that can be driven with
//     POST /v1/exec/input and terminated with POST /v1/exec/kill. When TimeoutSec > 0,
//     it caps total session lifetime from launch (including time between polls).
//
// TimeoutSec is optional: zero/omitted means no exec timeout, and no maximum
// timeout or yield ceiling is enforced. Zero values for Rows, Cols and YieldMs
// (in TTY mode) use server defaults. PTY dimensions are launch-only.
type ExecRequest struct {
	ChatID     string `json:"chat_id"`
	CallID     string `json:"call_id"`
	Cmd        string `json:"cmd"`
	Cwd        string `json:"cwd,omitempty"`
	TTY        bool   `json:"tty,omitempty"`
	Rows       int    `json:"rows,omitempty"`
	Cols       int    `json:"cols,omitempty"`
	YieldMs    int    `json:"yield_ms,omitempty"`
	TimeoutSec int    `json:"timeout_sec,omitempty"`
}

// ExecInputRequest is the request body for POST /v1/exec/input.
// Writes Input to a session's stdin/PTY (empty Input polls for new unread output)
// and waits up to YieldMs (default DefaultExecYieldMs when zero) for output or exit.
//
// For non-TTY sessions, CloseStdin closes stdin after writing Input (if any); further
// empty-Input polls remain valid until the process exits. CloseStdin is invalid on
// TTY sessions (returns HTTP 400; send "\x04" for Ctrl-D instead).
//
// If a yielded session exits between calls, sandboxd retains its unread output and
// terminal status for (ChatID, SessionID) until reaped by the next /v1/exec/input
// or /v1/exec/kill call (or 30 minutes after exit, whichever comes first).
type ExecInputRequest struct {
	ChatID     string `json:"chat_id"`
	SessionID  string `json:"session_id"`
	Input      string `json:"input,omitempty"`
	CloseStdin bool   `json:"close_stdin,omitempty"`
	YieldMs    int    `json:"yield_ms,omitempty"`
}

// ExecKillRequest is the request body for POST /v1/exec/kill.
// Kills the session's process group, closes its PTY/pipes, and returns any remaining
// unread output and terminal status.
type ExecKillRequest struct {
	ChatID    string `json:"chat_id"`
	SessionID string `json:"session_id"`
}

// ExecResponse is returned by POST /v1/exec, POST /v1/exec/input, and POST /v1/exec/kill.
// Stdout and Stderr contain incremental unread output produced since the prior call
// (merged into Stdout by the PTY when TTY is true). When Running is true, SessionID
// is populated and ExitCode is nil (omitted in JSON). When the process has exited
// (Running is false), ExitCode is non-nil (including 0).
type ExecResponse struct {
	SessionID string `json:"session_id,omitempty"`
	Running   bool   `json:"running"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  *int   `json:"exit_code,omitempty"`
	TimedOut  bool   `json:"timed_out"`
	Truncated bool   `json:"truncated"`
	SpoolPath string `json:"spool_path,omitempty"`
}

// FileUploadResponse is returned by PUT /v1/files?chat_id=...&path=...
// for harness-to-sandbox binary file transfer (never exposed as an agent FS tool).
// The companion GET /v1/files?chat_id=...&path=... streams raw bytes back to the
// harness so Container A can read files created by the agent in /workspace.
type FileUploadResponse struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}
