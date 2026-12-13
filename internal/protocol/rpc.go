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
	MaxRawUploadBytes     int64 = 100 << 20 // 100 MiB
	MaxRawDownloadBytes   int64 = 50 << 20  // 50 MiB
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

// ExecRequest is the request body for POST /v1/exec.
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

// FSReadRequest is the request body for POST /v1/fs/read.
// StartLine and EndLine are 1-indexed; zero values default to line 1 through EOF.
type FSReadRequest struct {
	ChatID    string `json:"chat_id"`
	Path      string `json:"path"`
	StartLine int    `json:"start_line,omitempty"`
	EndLine   int    `json:"end_line,omitempty"`
}

// FSReadResponse is the response body for POST /v1/fs/read.
type FSReadResponse struct {
	Path       string `json:"path"`
	Content    string `json:"content"`
	StartLine  int    `json:"start_line"`
	EndLine    int    `json:"end_line"`
	TotalLines int    `json:"total_lines"`
	Truncated  bool   `json:"truncated"`
}

// FSWriteRequest is the request body for POST /v1/fs/write.
type FSWriteRequest struct {
	ChatID  string `json:"chat_id"`
	Path    string `json:"path"`
	Content string `json:"content"`
}

// FSWriteResponse is the response body for POST /v1/fs/write.
type FSWriteResponse struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// FSEditRequest is the request body for POST /v1/fs/edit.
type FSEditRequest struct {
	ChatID    string `json:"chat_id"`
	Path      string `json:"path"`
	OldString string `json:"old_string"`
	NewString string `json:"new_string"`
}

// FSEditResponse is the response body for POST /v1/fs/edit.
type FSEditResponse struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// FSGlobRequest is the request body for POST /v1/fs/glob.
type FSGlobRequest struct {
	ChatID  string `json:"chat_id"`
	Pattern string `json:"pattern"`
	Root    string `json:"root,omitempty"`
}

// FSGlobEntry describes one matched entry in FSGlobResponse.
type FSGlobEntry struct {
	Path  string `json:"path"`
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"`
	IsDir bool   `json:"is_dir"`
}

// FSGlobResponse is the response body for POST /v1/fs/glob.
type FSGlobResponse struct {
	Entries   []FSGlobEntry `json:"entries"`
	Truncated bool          `json:"truncated"`
}

// FSGrepRequest is the request body for POST /v1/fs/grep.
// A zero MaxResults uses the server default.
type FSGrepRequest struct {
	ChatID     string `json:"chat_id"`
	Pattern    string `json:"pattern"`
	Root       string `json:"root,omitempty"`
	Glob       string `json:"glob,omitempty"`
	MaxResults int    `json:"max_results,omitempty"`
}

// FSGrepMatch describes one matched line in FSGrepResponse.
type FSGrepMatch struct {
	Path       string `json:"path"`
	LineNumber int    `json:"line_number"`
	LineText   string `json:"line_text"`
}

// FSGrepResponse is the response body for POST /v1/fs/grep.
type FSGrepResponse struct {
	Matches   []FSGrepMatch `json:"matches"`
	Truncated bool          `json:"truncated"`
}

// FSRawWriteResponse is the response body for PUT /v1/fs/raw.
type FSRawWriteResponse struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}
