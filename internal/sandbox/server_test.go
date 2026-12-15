//go:build linux

package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func newTestServer(t *testing.T, runnerOpts []RunnerOption, serverOpts ...ServerOption) (*Workspace, *Runner, *Server) {
	t.Helper()
	ws := newTestWorkspace(t)
	runner, err := NewRunner(ws, runnerOpts...)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })

	srv, err := NewServer(ws, runner, serverOpts...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return ws, runner, srv
}

func decodeErrorResp(t *testing.T, body []byte) protocol.ErrorResponse {
	t.Helper()
	var er protocol.ErrorResponse
	if err := json.Unmarshal(body, &er); err != nil {
		t.Fatalf("decode ErrorResponse (%q): %v", string(body), err)
	}
	return er
}

func TestNewServerValidation(t *testing.T) {
	ws := newTestWorkspace(t)
	runner, err := NewRunner(ws)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	defer runner.Close()

	if _, err := NewServer(nil, runner); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("NewServer(nil, runner) err = %v, want ErrInvalidRequest", err)
	}
	if _, err := NewServer(ws, nil); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("NewServer(ws, nil) err = %v, want ErrInvalidRequest", err)
	}
}

func TestServerSelfOriginRejection(t *testing.T) {
	fakeLocal := []netip.Addr{
		netip.MustParseAddr("127.0.0.1"),
		netip.MustParseAddr("::1"),
		netip.MustParseAddr("172.18.0.2"),
		netip.MustParseAddr("fd00::2"),
	}
	_, _, srv := newTestServer(t, nil, WithLocalAddrsFunc(func() ([]netip.Addr, error) {
		return fakeLocal, nil
	}))

	// /health must permit loopback and local IPs as well as remote peers.
	for _, remote := range []string{
		"127.0.0.1:41234",
		"[::1]:41234",
		"[::ffff:127.0.0.1]:41234",
		"172.18.0.2:41234",
		"172.18.0.3:41234",
	} {
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		req.RemoteAddr = remote
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("GET /health from %s status = %d, want 200 (body=%s)", remote, rec.Code, rec.Body.String())
		}
		var hr protocol.HealthResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &hr); err != nil {
			t.Fatalf("decode HealthResponse: %v", err)
		}
		if !hr.OK || hr.Version != protocol.Version || hr.DiskFreeMB < 0 {
			t.Errorf("HealthResponse from %s = %+v", remote, hr)
		}
	}

	// Self-originated /v1/* requests (including spoofed X-Forwarded-For and unknown paths) must be 403.
	forbiddenPeers := []string{
		"127.0.0.1:50000",
		"127.0.0.99:50000",
		"[::1]:50000",
		"[::ffff:127.0.0.1]:50000",
		"172.18.0.2:50000",
		"[::ffff:172.18.0.2]:50000",
		"[fd00::2]:50000",
		"0.0.0.0:50000",
		"[::]:50000",
		"not-a-valid-addr",
		"",
	}
	paths := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/exec"},
		{http.MethodPost, "/v1/exec/input"},
		{http.MethodPost, "/v1/exec/kill"},
		{http.MethodPut, "/v1/files?chat_id=c1&path=inbox/a.txt"},
		{http.MethodGet, "/v1/files?chat_id=c1&path=inbox/a.txt"},
		{http.MethodGet, "/v1/unknown"},
	}
	for _, remote := range forbiddenPeers {
		for _, tc := range paths {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{}`))
			req.RemoteAddr = remote
			req.Header.Set("X-Forwarded-For", "198.51.100.10")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Errorf("%s %s from %q status = %d, want 403 (body=%s)", tc.method, tc.path, remote, rec.Code, rec.Body.String())
				continue
			}
			er := decodeErrorResp(t, rec.Body.Bytes())
			if er.Code != "forbidden" {
				t.Errorf("%s %s from %q code = %q, want forbidden", tc.method, tc.path, remote, er.Code)
			}
		}
	}

	// Remote peer (Container A on 172.18.0.3) is permitted on /v1/*.
	execBody := `{"chat_id":"c1","call_id":"call1","cmd":"printf ok"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/exec", strings.NewReader(execBody))
	req.RemoteAddr = "172.18.0.3:49999"
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("remote POST /v1/exec status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// If local interface enumeration fails, server fails closed with 500.
	_, _, failSrv := newTestServer(t, nil, WithLocalAddrsFunc(func() ([]netip.Addr, error) {
		return nil, errors.New("netlink unavailable")
	}))
	req2 := httptest.NewRequest(http.MethodPost, "/v1/exec", strings.NewReader(execBody))
	req2.RemoteAddr = "172.18.0.3:49999"
	rec2 := httptest.NewRecorder()
	failSrv.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusInternalServerError {
		t.Errorf("localAddrs error status = %d, want 500", rec2.Code)
	}
}

func TestServerAllowSelfForLocalDev(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/exec", "application/json", strings.NewReader(`{"chat_id":"c1","call_id":"call1","cmd":"printf dev"}`))
	if err != nil {
		t.Fatalf("POST /v1/exec: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200 (body=%s)", resp.StatusCode, string(b))
	}
	var er protocol.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&er); err != nil {
		t.Fatalf("decode ExecResponse: %v", err)
	}
	if er.Stdout != "dev" || er.ExitCode == nil || *er.ExitCode != 0 {
		t.Errorf("ExecResponse = %+v", er)
	}

	// Valid loopback Host headers without Origin are accepted.
	for _, host := range []string{
		"127.0.0.1:7331",
		"127.0.0.1",
		"127.0.0.42:7331",
		"[::1]:7331",
		"[::1]",
		"localhost:7331",
		"LOCALHOST",
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"okhost","cmd":"printf ok"}`))
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("allow-self valid Host %q status = %d, want 200 (body=%s)", host, rec.Code, rec.Body.String())
		}
	}

	// Attacker-controlled or invalid Host headers (DNS rebinding) are rejected with 403.
	for _, host := range []string{
		"",
		"evil.example:7331",
		"evil.example",
		"localhost.evil.example:7331",
		"127.0.0.1.evil.example:7331",
		"192.0.2.10:7331",
		"127.0.0.1:0",
		"127.0.0.1:99999",
		"[fe80::1%eth0]:7331",
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"badhost","cmd":"printf nope"}`))
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("allow-self bad Host %q status = %d, want 403 (body=%s)", host, rec.Code, rec.Body.String())
		}
	}

	// Any Origin header (browser CSRF / same-origin rebind) is rejected with 403.
	for _, origin := range []string{"http://127.0.0.1:7331", "http://localhost:7331", "http://evil.example", "null", ""} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"badorigin","cmd":"printf nope"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header["Origin"] = []string{origin}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("allow-self Origin %q status = %d, want 403 (body=%s)", origin, rec.Code, rec.Body.String())
		}
	}
}

func TestServerMethodsRoutesAndJSONValidation(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))

	// Method checks.
	methodTests := []struct {
		method string
		path   string
		allow  string
	}{
		{http.MethodPost, "/health", "GET"},
		{http.MethodGet, "/v1/exec", "POST"},
		{http.MethodGet, "/v1/exec/input", "POST"},
		{http.MethodGet, "/v1/exec/kill", "POST"},
		{http.MethodPost, "/v1/files?chat_id=c1&path=a.txt", "GET, PUT"},
		{http.MethodDelete, "/v1/files?chat_id=c1&path=a.txt", "GET, PUT"},
	}
	for _, tc := range methodTests {
		req := httptest.NewRequest(tc.method, "http://127.0.0.1"+tc.path, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s status = %d, want 405", tc.method, tc.path, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != tc.allow {
			t.Errorf("%s %s Allow = %q, want %q", tc.method, tc.path, got, tc.allow)
		}
	}

	// Unknown routes (including trailing slashes — never 301 redirect).
	for _, p := range []string{"/", "/v1/nope", "/v1/exec/", "/v1//exec"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+p, strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("POST %s status = %d, want 404 (Location=%q)", p, rec.Code, rec.Header().Get("Location"))
		}
	}

	// Missing or wrong Content-Type -> 415 (prevents simple CORS POSTs in -allow-self mode).
	for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "invalid/content/type"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"k1","cmd":"true"}`))
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Errorf("Content-Type %q status = %d, want 415", ct, rec.Code)
		}
	}

	// Invalid JSON bodies: empty, unknown field, trailing tokens.
	badBodies := []string{
		"",
		"   ",
		"{not json",
		`{"chat_id":"c1","call_id":"k1","cmd":"true","extra_unknown":1}`,
		`{"chat_id":"c1","call_id":"k1","cmd":"true"}{"second":true}`,
	}
	for _, body := range badBodies {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("bad body %q status = %d, want 400 (body=%s)", body, rec.Code, rec.Body.String())
		}
	}
}

func TestServerJSONBodySizeBoundary(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	srv.maxJSONBodyBytes = 128

	// Craft payload of exact length 128 bytes.
	prefix := `{"chat_id":"c1","call_id":"k1","cmd":"printf `
	suffix := `"}`
	padLen := 128 - len(prefix) - len(suffix)
	exact := prefix + strings.Repeat("a", padLen) + suffix
	if len(exact) != 128 {
		t.Fatalf("len(exact) = %d, want 128", len(exact))
	}

	// Exact limit passes (even when ContentLength is unknown/-1).
	reqExact := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", io.NopCloser(strings.NewReader(exact)))
	reqExact.Header.Set("Content-Type", "application/json")
	reqExact.ContentLength = -1
	recExact := httptest.NewRecorder()
	srv.ServeHTTP(recExact, reqExact)
	if recExact.Code != http.StatusOK {
		t.Fatalf("exact JSON limit status = %d, want 200 (body=%s)", recExact.Code, recExact.Body.String())
	}

	// Limit + 1 with explicit Content-Length -> 413.
	over := prefix + strings.Repeat("a", padLen+1) + suffix
	reqOverCL := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(over))
	reqOverCL.Header.Set("Content-Type", "application/json")
	recOverCL := httptest.NewRecorder()
	srv.ServeHTTP(recOverCL, reqOverCL)
	if recOverCL.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("over JSON limit (known CL) status = %d, want 413", recOverCL.Code)
	}

	// Limit + 1 with unknown Content-Length (-1) -> 413 via limit+1 probe.
	reqOverChunked := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", io.NopCloser(strings.NewReader(over)))
	reqOverChunked.Header.Set("Content-Type", "application/json")
	reqOverChunked.ContentLength = -1
	recOverChunked := httptest.NewRecorder()
	srv.ServeHTTP(recOverChunked, reqOverChunked)
	if recOverChunked.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("over JSON limit (unknown CL) status = %d, want 413", recOverChunked.Code)
	}
}

func TestServerExecOneShotInteractiveAndErrors(t *testing.T) {
	_, runner, srv := newTestServer(t, []RunnerOption{WithMaxSessions(1)}, WithAllowSelf(true))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	postJSON := func(path string, payload any) (*http.Response, []byte) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		resp, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp, b
	}

	// Non-zero command exit returns HTTP 200 with exit_code=42.
	resp, body := postJSON("/v1/exec", protocol.ExecRequest{
		ChatID: "c1",
		CallID: "nonzero",
		Cmd:    "printf err >&2; exit 42",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("non-zero exec HTTP status = %d, want 200 (body=%s)", resp.StatusCode, string(body))
	}
	var er protocol.ExecResponse
	if err := json.Unmarshal(body, &er); err != nil {
		t.Fatalf("decode ExecResponse: %v", err)
	}
	if er.Running || er.ExitCode == nil || *er.ExitCode != 42 || er.Stderr != "err" {
		t.Errorf("unexpected ExecResponse: %+v", er)
	}

	// Interactive session: launch -> input -> cross-chat 404 -> session cap 429 -> kill.
	resp, body = postJSON("/v1/exec", protocol.ExecRequest{
		ChatID:  "c1",
		CallID:  "sess1",
		Cmd:     "while IFS= read -r line; do printf 'ECHO:%s\\n' \"$line\"; done",
		YieldMs: 100,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("interactive exec status = %d (body=%s)", resp.StatusCode, string(body))
	}
	var live protocol.ExecResponse
	if err := json.Unmarshal(body, &live); err != nil {
		t.Fatalf("decode live ExecResponse: %v", err)
	}
	if !live.Running || live.SessionID == "" || live.ExitCode != nil {
		t.Fatalf("expected running session, got %+v", live)
	}

	// Second interactive session hits WithMaxSessions(1) -> 429.
	resp, body = postJSON("/v1/exec", protocol.ExecRequest{
		ChatID:  "c1",
		CallID:  "sess2",
		Cmd:     "sleep 10",
		YieldMs: 100,
	})
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("session cap status = %d, want 429 (body=%s)", resp.StatusCode, string(body))
	}
	if decodeErrorResp(t, body).Code != "too_many_sessions" {
		t.Errorf("session cap code = %q, want too_many_sessions", decodeErrorResp(t, body).Code)
	}

	// Cross-chat access -> 404.
	resp, body = postJSON("/v1/exec/input", protocol.ExecInputRequest{
		ChatID:    "c2",
		SessionID: live.SessionID,
		Input:     "hi\n",
		YieldMs:   100,
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("cross-chat input status = %d, want 404 (body=%s)", resp.StatusCode, string(body))
	}

	// Valid input returns echoed line.
	resp, body = postJSON("/v1/exec/input", protocol.ExecInputRequest{
		ChatID:    "c1",
		SessionID: live.SessionID,
		Input:     "hello\n",
		YieldMs:   200,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("exec/input status = %d (body=%s)", resp.StatusCode, string(body))
	}
	var inResp protocol.ExecResponse
	if err := json.Unmarshal(body, &inResp); err != nil {
		t.Fatalf("decode input ExecResponse: %v", err)
	}
	if !inResp.Running || !strings.Contains(inResp.Stdout, "ECHO:hello\n") {
		t.Errorf("unexpected input ExecResponse: %+v", inResp)
	}

	// Kill terminates session cleanly.
	resp, body = postJSON("/v1/exec/kill", protocol.ExecKillRequest{
		ChatID:    "c1",
		SessionID: live.SessionID,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("exec/kill status = %d (body=%s)", resp.StatusCode, string(body))
	}
	var killResp protocol.ExecResponse
	if err := json.Unmarshal(body, &killResp); err != nil {
		t.Fatalf("decode kill ExecResponse: %v", err)
	}
	if killResp.Running || killResp.ExitCode == nil {
		t.Errorf("expected exited response after kill, got %+v", killResp)
	}

	// Closed runner returns 503.
	if err := runner.Close(); err != nil {
		t.Fatalf("runner.Close: %v", err)
	}
	resp, body = postJSON("/v1/exec", protocol.ExecRequest{
		ChatID: "c1",
		CallID: "afterclose",
		Cmd:    "true",
	})
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("closed runner status = %d, want 503 (body=%s)", resp.StatusCode, string(body))
	}
}

type failedHandoffWriter struct {
	*httptest.ResponseRecorder
	buffered bool
}

func (writer failedHandoffWriter) Write(data []byte) (int, error) {
	if writer.buffered {
		return writer.ResponseRecorder.Write(data)
	}
	return 0, io.ErrClosedPipe
}

func (writer failedHandoffWriter) FlushError() error { return io.ErrClosedPipe }

func TestServerFailedSessionHandoffReleasesSlot(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered=%t", buffered), func(t *testing.T) {
			_, runner, srv := newTestServer(t, []RunnerOption{WithMaxSessions(1)}, WithAllowSelf(true))
			body := strings.NewReader(`{"chat_id":"c1","call_id":"start","cmd":"cat","yield_ms":10}`)
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", body)
			req.Header.Set("Content-Type", "application/json")
			writer := failedHandoffWriter{httptest.NewRecorder(), buffered}
			srv.ServeHTTP(writer, req)
			if writer.Code != http.StatusOK {
				t.Fatalf("initial exec status = %d", writer.Code)
			}
			resp, err := runner.Exec(t.Context(), protocol.ExecRequest{
				ChatID: "c1", CallID: "after", Cmd: "echo ok", YieldMs: 1000,
			})
			if err != nil || resp.Stdout != "ok\n" {
				t.Fatalf("exec after failed handoff: resp=%+v err=%v", resp, err)
			}
		})
	}
}

func TestServerExecDisconnectKillsProcessGroup(t *testing.T) {
	ws, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	pidFile := filepath.Join(ws.RootDir(), "chats", "c1", "child.pid")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	body, err := json.Marshal(protocol.ExecRequest{
		ChatID: "c1",
		CallID: "cancel1",
		Cmd:    fmt.Sprintf("sleep 60 & echo $! > %q; wait", pidFile),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/exec", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()

	// Wait for child PID file to appear.
	childPID := readPIDFile(t, pidFile, 3*time.Second)

	// Cancel HTTP request (simulating /stop or Container A disconnect).
	cancel()
	<-done

	// Background child in the process group must be terminated cleanly.
	waitForPIDDead(t, childPID, 3*time.Second)
}

func TestServerCanceledContextReturns503(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"k1","cmd":"true"}`)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled POST /v1/exec status = %d, want 503 (body=%q)", rec.Code, rec.Body.String())
	}
	if er := decodeErrorResp(t, rec.Body.Bytes()); er.Code != "service_unavailable" {
		t.Errorf("canceled code = %q, want service_unavailable", er.Code)
	}
}

func TestServerSessionControlUnaffectedByMutatedChatDirs(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	postJSON := func(path string, payload any) (int, []byte) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		resp, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp.StatusCode, b
	}

	// Start an interactive session that replaces inbox with a regular file.
	status, body := postJSON("/v1/exec", protocol.ExecRequest{
		ChatID:  "c1",
		CallID:  "mutate1",
		Cmd:     "rmdir inbox && printf blocking > inbox && while IFS= read -r line; do printf 'GOT:%s\\n' \"$line\"; done",
		YieldMs: 150,
	})
	if status != http.StatusOK {
		t.Fatalf("POST /v1/exec status = %d, want 200 (body=%s)", status, string(body))
	}
	var live protocol.ExecResponse
	if err := json.Unmarshal(body, &live); err != nil {
		t.Fatalf("decode ExecResponse: %v", err)
	}
	if !live.Running || live.SessionID == "" {
		t.Fatalf("expected running session, got %+v", live)
	}

	// /v1/exec/input must still succeed even though inbox is now a regular file.
	status, body = postJSON("/v1/exec/input", protocol.ExecInputRequest{
		ChatID:    "c1",
		SessionID: live.SessionID,
		Input:     "ping\n",
		YieldMs:   200,
	})
	if status != http.StatusOK {
		t.Fatalf("POST /v1/exec/input status = %d, want 200 (body=%s)", status, string(body))
	}
	var inResp protocol.ExecResponse
	if err := json.Unmarshal(body, &inResp); err != nil {
		t.Fatalf("decode input ExecResponse: %v", err)
	}
	if !inResp.Running || !strings.Contains(inResp.Stdout, "GOT:ping\n") {
		t.Errorf("unexpected input ExecResponse: %+v", inResp)
	}

	// /v1/exec/kill must still terminate the session cleanly.
	status, body = postJSON("/v1/exec/kill", protocol.ExecKillRequest{
		ChatID:    "c1",
		SessionID: live.SessionID,
	})
	if status != http.StatusOK {
		t.Fatalf("POST /v1/exec/kill status = %d, want 200 (body=%s)", status, string(body))
	}
	var killResp protocol.ExecResponse
	if err := json.Unmarshal(body, &killResp); err != nil {
		t.Fatalf("decode kill ExecResponse: %v", err)
	}
	if killResp.Running || killResp.ExitCode == nil {
		t.Errorf("expected exited response after kill, got %+v", killResp)
	}
}

func TestServerFilesUploadDownloadAndBoundaries(t *testing.T) {
	ws, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	srv.maxUploadBytes = 16
	srv.maxDownloadBytes = 16
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Query validation errors -> 400.
	badQueries := []string{
		"/v1/files",
		"/v1/files?chat_id=c1",
		"/v1/files?path=inbox/a.txt",
		"/v1/files?chat_id=c1&path=inbox/a.txt&extra=1",
		"/v1/files?chat_id=c1&chat_id=c2&path=inbox/a.txt",
		"/v1/files?chat_id=bad/id&path=inbox/a.txt",
		"/v1/files?chat_id=c1&path=%ZZ",
		"/v1/files?chat_id=c1&path=../../../etc/passwd",
		"/v1/files?chat_id=c1&path=/etc/passwd",
	}
	for _, u := range badQueries {
		req, err := http.NewRequest(http.MethodGet, ts.URL+u, nil)
		if err != nil {
			t.Fatalf("NewRequest(%q): %v", u, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("GET %s status = %d, want 400", u, resp.StatusCode)
		}
	}

	// Missing file -> 404.
	resp, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=inbox/missing.bin")
	if err != nil {
		t.Fatalf("GET missing: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("GET missing status = %d, want 404", resp.StatusCode)
	}

	// 0-byte empty file upload & download.
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/files?chat_id=c1&path=inbox/empty.bin", bytes.NewReader(nil))
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("PUT empty: %v", err)
	}
	var upEmpty protocol.FileUploadResponse
	if err := json.NewDecoder(putResp.Body).Decode(&upEmpty); err != nil {
		t.Fatalf("decode empty upload: %v", err)
	}
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK || upEmpty.Bytes != 0 || upEmpty.Path != "chats/c1/inbox/empty.bin" {
		t.Errorf("PUT empty = (%d, %+v)", putResp.StatusCode, upEmpty)
	}
	getEmpty, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=inbox/empty.bin")
	if err != nil {
		t.Fatalf("GET empty: %v", err)
	}
	emptyData, _ := io.ReadAll(getEmpty.Body)
	getEmpty.Body.Close()
	if getEmpty.StatusCode != http.StatusOK || len(emptyData) != 0 {
		t.Errorf("GET empty = (%d, len=%d)", getEmpty.StatusCode, len(emptyData))
	}

	// Exact upload limit (16 bytes) succeeds (chunked / unknown Content-Length).
	exactPayload := bytes.Repeat([]byte{0xAB}, 16)
	req16, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/files?chat_id=c1&path=inbox/exact.bin", io.NopCloser(bytes.NewReader(exactPayload)))
	req16.ContentLength = -1
	resp16, err := http.DefaultClient.Do(req16)
	if err != nil {
		t.Fatalf("PUT 16B: %v", err)
	}
	var up16 protocol.FileUploadResponse
	_ = json.NewDecoder(resp16.Body).Decode(&up16)
	resp16.Body.Close()
	if resp16.StatusCode != http.StatusOK || up16.Bytes != 16 {
		t.Fatalf("PUT 16B = (%d, %+v)", resp16.StatusCode, up16)
	}

	// Upload limit + 1 (17 bytes) with chunked encoding -> 413 and preserves existing file.
	overPayload := bytes.Repeat([]byte{0xCD}, 17)
	req17, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/files?chat_id=c1&path=inbox/exact.bin", io.NopCloser(bytes.NewReader(overPayload)))
	req17.ContentLength = -1
	resp17, err := http.DefaultClient.Do(req17)
	if err != nil {
		t.Fatalf("PUT 17B: %v", err)
	}
	body17, _ := io.ReadAll(resp17.Body)
	resp17.Body.Close()
	if resp17.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("PUT 17B (chunked) status = %d, want 413 (body=%s)", resp17.StatusCode, string(body17))
	}

	// Upload limit + 1 with known Content-Length -> fast 413.
	req17CL, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/files?chat_id=c1&path=inbox/exact.bin", bytes.NewReader(overPayload))
	resp17CL, err := http.DefaultClient.Do(req17CL)
	if err != nil {
		t.Fatalf("PUT 17B CL: %v", err)
	}
	resp17CL.Body.Close()
	if resp17CL.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("PUT 17B (known CL) status = %d, want 413", resp17CL.StatusCode)
	}

	// Download exact 16B file succeeds and confirms existing content was untouched by failed 413 overwrites.
	get16, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=inbox/exact.bin")
	if err != nil {
		t.Fatalf("GET 16B: %v", err)
	}
	got16, _ := io.ReadAll(get16.Body)
	get16.Body.Close()
	if get16.StatusCode != http.StatusOK || !bytes.Equal(got16, exactPayload) {
		t.Fatalf("GET 16B = (%d, %x), want 200 and %x", get16.StatusCode, got16, exactPayload)
	}
	if ct := get16.Header.Get("Content-Type"); ct != "application/octet-stream" {
		t.Errorf("Content-Type = %q, want application/octet-stream", ct)
	}

	// Download limit + 1 (17 bytes on disk) -> 413.
	bigPath := filepath.Join(ws.RootDir(), "chats", "c1", "outbox", "big.bin")
	if err := os.WriteFile(bigPath, overPayload, 0o644); err != nil {
		t.Fatalf("write big.bin: %v", err)
	}
	getBig, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=outbox/big.bin")
	if err != nil {
		t.Fatalf("GET 17B: %v", err)
	}
	bigErrBody, _ := io.ReadAll(getBig.Body)
	getBig.Body.Close()
	if getBig.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("GET 17B status = %d, want 413 (body=%s)", getBig.StatusCode, string(bigErrBody))
	}

	// Non-regular target (directory) -> 400 not_regular_file.
	getDir, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=outbox")
	if err != nil {
		t.Fatalf("GET dir: %v", err)
	}
	dirBody, _ := io.ReadAll(getDir.Body)
	getDir.Body.Close()
	if getDir.StatusCode != http.StatusBadRequest || decodeErrorResp(t, dirBody).Code != "not_regular_file" {
		t.Errorf("GET dir = (%d, %s), want 400 not_regular_file", getDir.StatusCode, string(dirBody))
	}

	// Escaping symlink -> 400 invalid_path.
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(ws.RootDir(), "chats", "c1", "outbox", "escape.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	getEsc, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=" + url.QueryEscape("outbox/escape.txt"))
	if err != nil {
		t.Fatalf("GET escape: %v", err)
	}
	escBody, _ := io.ReadAll(getEsc.Body)
	getEsc.Body.Close()
	if getEsc.StatusCode != http.StatusBadRequest || decodeErrorResp(t, escBody).Code != "invalid_path" {
		t.Errorf("GET escape = (%d, %s), want 400 invalid_path", getEsc.StatusCode, string(escBody))
	}
}

func TestServerExecInputWriteTimeoutReturns504(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Start a non-TTY process that never reads stdin.
	raw, _ := json.Marshal(protocol.ExecRequest{
		ChatID:  "c1",
		CallID:  "fullpipe",
		Cmd:     "sleep 30",
		YieldMs: 50,
	})
	resp, err := http.Post(ts.URL+"/v1/exec", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST /v1/exec: %v", err)
	}
	var live protocol.ExecResponse
	_ = json.NewDecoder(resp.Body).Decode(&live)
	resp.Body.Close()
	if !live.Running || live.SessionID == "" {
		t.Fatalf("expected running session, got %+v", live)
	}
	defer func() {
		kraw, _ := json.Marshal(protocol.ExecKillRequest{ChatID: "c1", SessionID: live.SessionID})
		kresp, _ := http.Post(ts.URL+"/v1/exec/kill", "application/json", bytes.NewReader(kraw))
		if kresp != nil {
			kresp.Body.Close()
		}
	}()

	// Write more than the Linux pipe buffer (~64 KiB) with a short yield_ms so write times out.
	inRaw, _ := json.Marshal(protocol.ExecInputRequest{
		ChatID:    "c1",
		SessionID: live.SessionID,
		Input:     strings.Repeat("X", 256*1024),
		YieldMs:   100,
	})
	inResp, err := http.Post(ts.URL+"/v1/exec/input", "application/json", bytes.NewReader(inRaw))
	if err != nil {
		t.Fatalf("POST /v1/exec/input: %v", err)
	}
	inBody, _ := io.ReadAll(inResp.Body)
	inResp.Body.Close()
	if inResp.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("blocked stdin write status = %d, want 504 (body=%s)", inResp.StatusCode, string(inBody))
	}
	if decodeErrorResp(t, inBody).Code != "input_timeout" {
		t.Errorf("blocked stdin write code = %q, want input_timeout", decodeErrorResp(t, inBody).Code)
	}
}

func TestServerFileDownloadAbortsOnConcurrentGrowth(t *testing.T) {
	for _, size := range []int64{64, 64 << 10} {
		t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
			ws, _, srv := newTestServer(t, nil, WithAllowSelf(true))
			srv.maxDownloadBytes = size
			if err := ws.EnsureChatDirs("c1"); err != nil {
				t.Fatalf("EnsureChatDirs: %v", err)
			}
			target := filepath.Join(ws.RootDir(), "chats", "c1", "outbox", "grow.bin")
			if err := os.WriteFile(target, bytes.Repeat([]byte{'A'}, int(size)), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			// Simulate concurrent file growth past maxDownloadBytes after OpenFileForRead
			// validated the initial size.
			srv.onAfterOpenRead = func() {
				f, err := os.OpenFile(target, os.O_WRONLY|os.O_APPEND, 0)
				if err == nil {
					_, _ = f.Write([]byte{'B'})
					_ = f.Close()
				}
			}

			ts := httptest.NewServer(srv)
			defer ts.Close()

			resp, err := http.Get(ts.URL + "/v1/files?chat_id=c1&path=outbox/grow.bin")
			if err != nil {
				// Connection abort before response headers were read.
				return
			}
			defer resp.Body.Close()

			_, readErr := io.ReadAll(resp.Body)
			if readErr == nil {
				t.Fatalf("expected aborted stream error when file grew past maxDownloadBytes, got nil (status=%d)", resp.StatusCode)
			}
		})
	}
}

func TestServerCanceledUploadPreservesDestination(t *testing.T) {
	ws, _, srv := newTestServer(t, nil, WithAllowSelf(true))
	path, _, err := ws.WriteFileAtomic("c1", "inbox/doc", strings.NewReader("original"), 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	body := readerFunc(func(buf []byte) (int, error) {
		cancel()
		return copy(buf, "replacement"), io.EOF
	})
	req := httptest.NewRequestWithContext(ctx, http.MethodPut, "http://127.0.0.1/v1/files?chat_id=c1&path=inbox/doc", body)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("canceled upload status = %d, want 503", rec.Code)
	}
	if data, err := ws.root.ReadFile(path); err != nil || string(data) != "original" {
		t.Errorf("destination = %q, err = %v; want original", data, err)
	}
}

func TestServerBodyReadTimeoutReturns408(t *testing.T) {
	ws, _, srv := newTestServer(t, nil, WithAllowSelf(true))

	for _, cancelCtx := range []bool{false, true} {
		name := "active_ctx"
		if cancelCtx {
			name = "canceled_ctx"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if cancelCtx {
				cancel()
			}

			// Stalled JSON body read -> 408 request_timeout (never masked by 503 or 400).
			reqJSON := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", errReader{err: os.ErrDeadlineExceeded}).WithContext(ctx)
			reqJSON.Header.Set("Content-Type", "application/json")
			recJSON := httptest.NewRecorder()
			srv.ServeHTTP(recJSON, reqJSON)
			if recJSON.Code != http.StatusRequestTimeout {
				t.Errorf("JSON body timeout status = %d, want 408 (body=%s)", recJSON.Code, recJSON.Body.String())
			}
			if er := decodeErrorResp(t, recJSON.Body.Bytes()); er.Code != "request_timeout" {
				t.Errorf("JSON body timeout code = %q, want request_timeout", er.Code)
			}

			// Stalled file upload read -> 408 request_timeout (not 504 input_timeout or 503), no partial file left behind.
			reqPut := httptest.NewRequest(http.MethodPut, "http://127.0.0.1/v1/files?chat_id=c1&path=inbox/stalled.bin", errReader{err: os.ErrDeadlineExceeded}).WithContext(ctx)
			recPut := httptest.NewRecorder()
			srv.ServeHTTP(recPut, reqPut)
			if recPut.Code != http.StatusRequestTimeout {
				t.Errorf("PUT body timeout status = %d, want 408 (body=%s)", recPut.Code, recPut.Body.String())
			}
			if er := decodeErrorResp(t, recPut.Body.Bytes()); er.Code != "request_timeout" {
				t.Errorf("PUT body timeout code = %q, want request_timeout", er.Code)
			}
			if _, err := os.Lstat(filepath.Join(ws.RootDir(), "chats", "c1", "inbox", "stalled.bin")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("expected no partial file after upload timeout, err=%v", err)
			}
		})
	}

	// Malformed upload body framing (e.g. corrupt chunked encoding) -> 400 invalid_request, not 500.
	reqBadPut := httptest.NewRequest(http.MethodPut, "http://127.0.0.1/v1/files?chat_id=c1&path=inbox/corrupt.bin", errReader{err: errors.New("invalid byte in chunk length")})
	recBadPut := httptest.NewRecorder()
	srv.ServeHTTP(recBadPut, reqBadPut)
	if recBadPut.Code != http.StatusBadRequest {
		t.Errorf("malformed PUT body status = %d, want 400 (body=%s)", recBadPut.Code, recBadPut.Body.String())
	}
	if er := decodeErrorResp(t, recBadPut.Body.Bytes()); er.Code != "invalid_request" {
		t.Errorf("malformed PUT body code = %q, want invalid_request", er.Code)
	}
	if _, err := os.Lstat(filepath.Join(ws.RootDir(), "chats", "c1", "inbox", "corrupt.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected no partial file after malformed upload, err=%v", err)
	}
}

func TestServerExecOptionalTimeout(t *testing.T) {
	_, _, srv := newTestServer(t, nil, WithAllowSelf(true))

	// Omitted timeout_sec (default: no timeout) succeeds.
	reqDefault := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"to_none","cmd":"printf ok"}`))
	reqDefault.Header.Set("Content-Type", "application/json")
	recDefault := httptest.NewRecorder()
	srv.ServeHTTP(recDefault, reqDefault)
	if recDefault.Code != http.StatusOK {
		t.Fatalf("default timeout status = %d, want 200 (body=%s)", recDefault.Code, recDefault.Body.String())
	}

	// Large optional timeout_sec (e.g. 86400s) is accepted without a max cap.
	reqLarge := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"to_large","cmd":"printf ok","timeout_sec":86400}`))
	reqLarge.Header.Set("Content-Type", "application/json")
	recLarge := httptest.NewRecorder()
	srv.ServeHTTP(recLarge, reqLarge)
	if recLarge.Code != http.StatusOK {
		t.Fatalf("large timeout status = %d, want 200 (body=%s)", recLarge.Code, recLarge.Body.String())
	}

	// Overflowing timeout_sec -> 400 invalid_request.
	reqOverflow := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/exec", strings.NewReader(`{"chat_id":"c1","call_id":"to_over","cmd":"printf ok","timeout_sec":9223372036854775807}`))
	reqOverflow.Header.Set("Content-Type", "application/json")
	recOverflow := httptest.NewRecorder()
	srv.ServeHTTP(recOverflow, reqOverflow)
	if recOverflow.Code != http.StatusBadRequest {
		t.Fatalf("overflow timeout status = %d, want 400 (body=%s)", recOverflow.Code, recOverflow.Body.String())
	}
	if er := decodeErrorResp(t, recOverflow.Body.Bytes()); er.Code != "invalid_request" {
		t.Errorf("overflow timeout code = %q, want invalid_request", er.Code)
	}
}
