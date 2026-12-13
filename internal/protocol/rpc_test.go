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
}
