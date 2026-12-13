// Package protocol defines the shared HTTP/JSON RPC contract between
// Container A (harness) and Container B (sandboxd).
//
// The agent operates inside Container B exclusively via shell commands
// (POST /v1/exec) with full CLI access to /workspace. The file transfer
// endpoints (PUT/GET /v1/files) exist strictly for the harness in Container A
// to transfer binary files across the container boundary (e.g. saving inbound
// Lark attachments or generated images into /workspace, and reading agent-created
// files out of /workspace for send_file, view_image, or image editing).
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
	MaxJSONBodyBytes      int64 = 4 << 20   // 4 MiB
	MaxFileUploadBytes    int64 = 100 << 20 // 100 MiB (harness -> sandbox)
	MaxFileDownloadBytes  int64 = 50 << 20  // 50 MiB (sandbox -> harness)
	DefaultExecTimeoutSec int   = 120
	MaxExecTimeoutSec     int   = 600
	MaxInlineChars        int   = 16000
	MaxSpoolBytes         int64 = 10 << 20 // 10 MiB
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

// ExecRequest is the request body for POST /v1/exec (agent shell execution in Container B).
// Zero values for TimeoutSec, MaxInlineChars, and MaxSpoolBytes use server defaults.
type ExecRequest struct {
	ChatID         string `json:"chat_id"`
	CallID         string `json:"call_id"`
	Cmd            string `json:"cmd"`
	Cwd            string `json:"cwd,omitempty"`
	TimeoutSec     int    `json:"timeout_sec,omitempty"`
	MaxInlineChars int    `json:"max_inline_chars,omitempty"`
	MaxSpoolBytes  int64  `json:"max_spool_bytes,omitempty"`
}

// ExecResponse is the response body for POST /v1/exec.
type ExecResponse struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exit_code"`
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
