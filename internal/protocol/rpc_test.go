package protocol

import (
	"encoding/json"
	"strings"
	"syscall"
	"testing"
)

func TestValidateIDs(t *testing.T) {
	valid := []string{
		"A",
		"oc_abc123",
		"chat-01",
		strings.Repeat("a", 65),
		"0123456789_ABCDEFGHIJKLMNOPQRSTUVWXYZ-abcdefghijklmnopqrstuvwxyz",
	}
	invalid := []string{
		"",
		".",
		"..",
		"../escape",
		"a/b",
		`a\b`,
		"chat id",
		"chat.id",
		"chat\n",
		"chat\x00id",
		"中文",
		"café",
	}

	validators := []struct {
		name string
		fn   func(string) error
	}{
		{"ValidateChatID", ValidateChatID},
		{"ValidateCallID", ValidateCallID},
		{"ValidateSessionID", ValidateSessionID},
	}

	for _, v := range validators {
		t.Run(v.name, func(t *testing.T) {
			for _, id := range valid {
				if err := v.fn(id); err != nil {
					t.Errorf("%s(%q) unexpected error: %v", v.name, id, err)
				}
			}
			for _, id := range invalid {
				if err := v.fn(id); err == nil {
					t.Errorf("%s(%q) expected error, got nil", v.name, id)
				}
			}
		})
	}
}

func TestIDFilenameBoundaries(t *testing.T) {
	chat := strings.Repeat("a", syscall.NAME_MAX-len(".jsonl"))
	call := strings.Repeat("b", syscall.NAME_MAX-len("tool_")-len(".txt"))
	if ValidateChatID(chat) != nil || ValidateChatID(chat+"a") == nil {
		t.Error("chat ID must leave space for the journal suffix")
	}
	if ValidateCallID(call) != nil || ValidateCallID(call+"b") == nil {
		t.Error("call ID must fit the spool filename")
	}
	if err := ValidateSessionID(strings.Repeat("s", syscall.NAME_MAX+1)); err != nil {
		t.Errorf("session IDs are not filenames: %v", err)
	}
}

func TestJSONWireShape(t *testing.T) {
	// Running ExecResponse includes session_id and omits nil exit_code and empty spool_path.
	runningRespJSON, err := json.Marshal(ExecResponse{SessionID: "sess_1", Running: true, Stdout: "Password: "})
	if err != nil {
		t.Fatalf("marshal running ExecResponse: %v", err)
	}
	var runningMap map[string]any
	if err := json.Unmarshal(runningRespJSON, &runningMap); err != nil {
		t.Fatalf("unmarshal running ExecResponse: %v", err)
	}
	for _, key := range []string{"session_id", "running", "stdout", "stderr", "timed_out", "truncated"} {
		if _, ok := runningMap[key]; !ok {
			t.Errorf("running ExecResponse missing required key %q in %s", key, runningRespJSON)
		}
	}
	for _, omitted := range []string{"exit_code", "spool_path"} {
		if _, ok := runningMap[omitted]; ok {
			t.Errorf("running ExecResponse should omit %q in %s", omitted, runningRespJSON)
		}
	}

	// Exited ExecResponse serializes exit_code even when 0, and omits empty session_id/spool_path.
	zero := 0
	exitedRespJSON, err := json.Marshal(ExecResponse{Running: false, ExitCode: &zero})
	if err != nil {
		t.Fatalf("marshal exited ExecResponse: %v", err)
	}
	var exitedMap map[string]any
	if err := json.Unmarshal(exitedRespJSON, &exitedMap); err != nil {
		t.Fatalf("unmarshal exited ExecResponse: %v", err)
	}
	for _, key := range []string{"running", "stdout", "stderr", "exit_code", "timed_out", "truncated"} {
		if _, ok := exitedMap[key]; !ok {
			t.Errorf("exited ExecResponse missing required key %q in %s", key, exitedRespJSON)
		}
	}
	if code, ok := exitedMap["exit_code"].(float64); !ok || code != 0 {
		t.Errorf("exited ExecResponse exit_code=%#v, want numeric 0", exitedMap["exit_code"])
	}
	for _, omitted := range []string{"session_id", "spool_path"} {
		if _, ok := exitedMap[omitted]; ok {
			t.Errorf("exited ExecResponse should omit %q in %s", omitted, exitedRespJSON)
		}
	}

	// HealthResponse keeps all typed fields even when zero/false.
	healthJSON, err := json.Marshal(HealthResponse{})
	if err != nil {
		t.Fatalf("marshal HealthResponse: %v", err)
	}
	var healthMap map[string]any
	if err := json.Unmarshal(healthJSON, &healthMap); err != nil {
		t.Fatalf("unmarshal HealthResponse: %v", err)
	}
	for _, key := range []string{"ok", "version", "disk_free_mb"} {
		if _, ok := healthMap[key]; !ok {
			t.Errorf("HealthResponse missing required key %q in %s", key, healthJSON)
		}
	}

	// Optional request fields omit when zero and serialize when set.
	minExecReq, err := json.Marshal(ExecRequest{ChatID: "c1", CallID: "k1", Cmd: "pwd"})
	if err != nil {
		t.Fatalf("marshal minimal ExecRequest: %v", err)
	}
	var reqMap map[string]any
	if err := json.Unmarshal(minExecReq, &reqMap); err != nil {
		t.Fatalf("unmarshal ExecRequest: %v", err)
	}
	for _, omitted := range []string{"cwd", "tty", "rows", "cols", "yield_ms", "timeout_sec", "max_inline_chars", "max_spool_bytes"} {
		if _, ok := reqMap[omitted]; ok {
			t.Errorf("minimal ExecRequest should omit %q in %s", omitted, minExecReq)
		}
	}

	fullExecReq, err := json.Marshal(ExecRequest{
		ChatID:     "c1",
		CallID:     "k1",
		Cmd:        "python3",
		Cwd:        "sub",
		TTY:        true,
		Rows:       30,
		Cols:       120,
		YieldMs:    5000,
		TimeoutSec: 60,
	})
	if err != nil {
		t.Fatalf("marshal full ExecRequest: %v", err)
	}
	var fullReqMap map[string]any
	if err := json.Unmarshal(fullExecReq, &fullReqMap); err != nil {
		t.Fatalf("unmarshal full ExecRequest: %v", err)
	}
	for _, key := range []string{"chat_id", "call_id", "cmd", "cwd", "tty", "rows", "cols", "yield_ms", "timeout_sec"} {
		if _, ok := fullReqMap[key]; !ok {
			t.Errorf("full ExecRequest missing key %q in %s", key, fullExecReq)
		}
	}

	// ExecInputRequest & ExecKillRequest JSON keys and control-key round-trip.
	wantInput := "yes\n\x03\x1b[A"
	inputJSON, err := json.Marshal(ExecInputRequest{
		ChatID:     "c1",
		SessionID:  "sess_1",
		Input:      wantInput,
		CloseStdin: true,
		YieldMs:    2000,
	})
	if err != nil {
		t.Fatalf("marshal ExecInputRequest: %v", err)
	}
	var inputMap map[string]any
	if err := json.Unmarshal(inputJSON, &inputMap); err != nil {
		t.Fatalf("unmarshal ExecInputRequest: %v", err)
	}
	for _, key := range []string{"chat_id", "session_id", "input", "close_stdin", "yield_ms"} {
		if _, ok := inputMap[key]; !ok {
			t.Errorf("ExecInputRequest missing key %q in %s", key, inputJSON)
		}
	}
	var decodedInput ExecInputRequest
	if err := json.Unmarshal(inputJSON, &decodedInput); err != nil {
		t.Fatalf("round-trip ExecInputRequest: %v", err)
	}
	if decodedInput.Input != wantInput {
		t.Errorf("round-trip Input=%q, want %q", decodedInput.Input, wantInput)
	}

	killJSON, err := json.Marshal(ExecKillRequest{ChatID: "c1", SessionID: "sess_1"})
	if err != nil {
		t.Fatalf("marshal ExecKillRequest: %v", err)
	}
	var killMap map[string]any
	if err := json.Unmarshal(killJSON, &killMap); err != nil {
		t.Fatalf("unmarshal ExecKillRequest: %v", err)
	}
	for _, key := range []string{"chat_id", "session_id"} {
		if _, ok := killMap[key]; !ok {
			t.Errorf("ExecKillRequest missing key %q in %s", key, killJSON)
		}
	}

	// FileUploadResponse keeps path and bytes even for 0-byte uploads.
	uploadJSON, err := json.Marshal(FileUploadResponse{Path: "chats/c1/inbox/empty.txt", Bytes: 0})
	if err != nil {
		t.Fatalf("marshal FileUploadResponse: %v", err)
	}
	var uploadMap map[string]any
	if err := json.Unmarshal(uploadJSON, &uploadMap); err != nil {
		t.Fatalf("unmarshal FileUploadResponse: %v", err)
	}
	for _, key := range []string{"path", "bytes"} {
		if _, ok := uploadMap[key]; !ok {
			t.Errorf("FileUploadResponse missing required key %q in %s", key, uploadJSON)
		}
	}
}
