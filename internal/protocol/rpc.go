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
	"fmt"
	"regexp"
)

const (
	Version = "0.1.0"

	DefaultSandboxAddr = ":7331"
	DefaultSandboxURL  = "http://sandbox:7331"

	// Shared A<->B RPC limits (binary MiB for byte sizes).
	MaxJSONBodyBytes     int64 = 4 << 20   // 4 MiB
	MaxFileUploadBytes   int64 = 100 << 20 // 100 MiB (harness -> sandbox)
	MaxFileDownloadBytes int64 = 50 << 20  // 50 MiB (sandbox -> harness)
	DefaultExecYieldMs   int   = 5000
	MaxExecYieldMs       int   = 60000
	DefaultPTYRows       int   = 24
	DefaultPTYCols       int   = 80
	MaxInlineChars       int   = 16000
	MaxSpoolBytes        int64 = 10 << 20 // 10 MiB
)

var validIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ValidateChatID verifies chat_id matches ^[A-Za-z0-9_-]{1,64}$.
func ValidateChatID(chatID string) error {
	if !validIDPattern.MatchString(chatID) {
		return fmt.Errorf("invalid chat_id: must match ^[A-Za-z0-9_-]{1,64}$")
	}
	return nil
}

// ValidateCallID verifies call_id matches ^[A-Za-z0-9_-]{1,64}$.
func ValidateCallID(callID string) error {
	if !validIDPattern.MatchString(callID) {
		return fmt.Errorf("invalid call_id: must match ^[A-Za-z0-9_-]{1,64}$")
	}
	return nil
}

// ValidateSessionID verifies session_id matches ^[A-Za-z0-9_-]{1,64}$.
func ValidateSessionID(sessionID string) error {
	if !validIDPattern.MatchString(sessionID) {
		return fmt.Errorf("invalid session_id: must match ^[A-Za-z0-9_-]{1,64}$")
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
// timeout ceiling is enforced. Zero values for Rows, Cols, YieldMs (in TTY mode),
// MaxInlineChars, and MaxSpoolBytes use server defaults. PTY dimensions
// (Rows/Cols) are launch-only.
type ExecRequest struct {
	ChatID         string `json:"chat_id"`
	CallID         string `json:"call_id"`
	Cmd            string `json:"cmd"`
	Cwd            string `json:"cwd,omitempty"`
	TTY            bool   `json:"tty,omitempty"`
	Rows           int    `json:"rows,omitempty"`
	Cols           int    `json:"cols,omitempty"`
	YieldMs        int    `json:"yield_ms,omitempty"`
	TimeoutSec     int    `json:"timeout_sec,omitempty"`
	MaxInlineChars int    `json:"max_inline_chars,omitempty"`
	MaxSpoolBytes  int64  `json:"max_spool_bytes,omitempty"`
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
// or /v1/exec/kill call (or post-exit retention expiry).
type ExecInputRequest struct {
	ChatID         string `json:"chat_id"`
	SessionID      string `json:"session_id"`
	Input          string `json:"input,omitempty"`
	CloseStdin     bool   `json:"close_stdin,omitempty"`
	YieldMs        int    `json:"yield_ms,omitempty"`
	MaxInlineChars int    `json:"max_inline_chars,omitempty"`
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
