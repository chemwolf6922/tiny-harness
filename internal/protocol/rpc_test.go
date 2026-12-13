package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateIDs(t *testing.T) {
	valid := []string{
		"A",
		"oc_abc123",
		"chat-01",
		strings.Repeat("a", 64),
		"0123456789_ABCDEFGHIJKLMNOPQRSTUVWXYZ-abcdefghijklmnopqrstuvwxyz",
	}
	invalid := []string{
		"",
		strings.Repeat("a", 65),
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

func TestJSONWireShape(t *testing.T) {
	// Zero/false response fields stay present; empty SpoolPath is omitted.
	execRespJSON, err := json.Marshal(ExecResponse{})
	if err != nil {
		t.Fatalf("marshal ExecResponse: %v", err)
	}
	var execMap map[string]any
	if err := json.Unmarshal(execRespJSON, &execMap); err != nil {
		t.Fatalf("unmarshal ExecResponse: %v", err)
	}
	for _, key := range []string{"stdout", "stderr", "exit_code", "timed_out", "truncated"} {
		if _, ok := execMap[key]; !ok {
			t.Errorf("ExecResponse missing required key %q in %s", key, execRespJSON)
		}
	}
	if _, ok := execMap["spool_path"]; ok {
		t.Errorf("ExecResponse should omit empty spool_path in %s", execRespJSON)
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
	for _, omitted := range []string{"cwd", "timeout_sec", "max_inline_chars", "max_spool_bytes"} {
		if _, ok := reqMap[omitted]; ok {
			t.Errorf("minimal ExecRequest should omit %q in %s", omitted, minExecReq)
		}
	}

	fullExecReq, err := json.Marshal(ExecRequest{
		ChatID:         "c1",
		CallID:         "k1",
		Cmd:            "pwd",
		Cwd:            "sub",
		TimeoutSec:     30,
		MaxInlineChars: 8000,
		MaxSpoolBytes:  1024,
	})
	if err != nil {
		t.Fatalf("marshal full ExecRequest: %v", err)
	}
	var fullReqMap map[string]any
	if err := json.Unmarshal(fullExecReq, &fullReqMap); err != nil {
		t.Fatalf("unmarshal full ExecRequest: %v", err)
	}
	for _, key := range []string{"chat_id", "call_id", "cmd", "cwd", "timeout_sec", "max_inline_chars", "max_spool_bytes"} {
		if _, ok := fullReqMap[key]; !ok {
			t.Errorf("full ExecRequest missing key %q in %s", key, fullExecReq)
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
