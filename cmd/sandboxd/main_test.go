//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func TestParseDaemonFlags(t *testing.T) {
	if _, err := parseDaemonFlags([]string{"-addr", "127.0.0.1:7331", "-allow-self"}, io.Discard); err == nil {
		t.Fatal("unexpected loopback exception")
	}

	if _, err := parseDaemonFlags([]string{"extra"}, io.Discard); err == nil {
		t.Error("expected error for unexpected positional argument")
	}
}

func TestHealthcheckURL(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{":7331", "http://127.0.0.1:7331/health", false},
		{"0.0.0.0:7331", "http://127.0.0.1:7331/health", false},
		{"[::]:7331", "http://[::1]:7331/health", false},
		{"localhost:8080", "http://localhost:8080/health", false},
		{"127.0.0.1:9000", "http://127.0.0.1:9000/health", false},
		{"[::1]:9000", "http://[::1]:9000/health", false},
		{"[fe80::1%eth0]:9000", "http://[fe80::1%25eth0]:9000/health", false},
		{"no-port", "", true},
		{":0", "", true},
		{":70000", "", true},
		{":abc", "", true},
	}
	for _, tc := range cases {
		got, err := healthcheckURL(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("healthcheckURL(%q) = %q, want error", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("healthcheckURL(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

// Model a caller in a separate container without a production bypass flag.
type peerListener struct{ net.Listener }
type peerConn struct{ net.Conn }

func (l peerListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return peerConn{conn}, nil
}

func (peerConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1234}
}

func TestDaemonLifecycleHealthcheckAndSelfRejection(t *testing.T) {
	wsDir := t.TempDir()
	templatePath := filepath.Join(t.TempDir(), "AGENTS.md")
	template := []byte("# Default Agents\n" + strings.Repeat("a", 1<<20))
	if err := os.WriteFile(templatePath, template, 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln := listen(t)
	listenAddr := ln.Addr().String()
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := daemonConfig{workspaceDir: wsDir, agentsMDPath: templatePath}
	go func() {
		doneCh <- runDaemon(ctx, cfg, ln, logger)
	}()

	if err := run(context.Background(), []string{"healthcheck", "-addr", listenAddr, "-timeout", "2s"}, io.Discard); err != nil {
		t.Fatalf("healthcheck failed: %v", err)
	}

	// AGENTS.md was seeded into workspace root.
	seeded, err := os.ReadFile(filepath.Join(wsDir, "AGENTS.md"))
	if err != nil || !bytes.Equal(seeded, template) {
		t.Fatalf("seeded %d of %d bytes (err=%v)", len(seeded), len(template), err)
	}

	// The same loopback caller cannot execute commands.
	resp, err := http.Post("http://"+listenAddr+"/v1/exec", "application/json", strings.NewReader(`{"chat_id":"c1","call_id":"k1","cmd":"true"}`))
	if err != nil {
		t.Fatalf("POST /v1/exec: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("loopback /v1/exec status = %d, want 403", resp.StatusCode)
	}

	// Graceful shutdown on context cancel.
	cancel()
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("runDaemon shutdown err = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for daemon shutdown")
	}

	// Restarting preserves the existing workspace instructions.
	if err := os.WriteFile(filepath.Join(wsDir, "AGENTS.md"), []byte("# Custom\n"), 0o644); err != nil {
		t.Fatalf("write custom AGENTS.md: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	ln2 := listen(t)
	done2 := make(chan error, 1)
	go func() {
		done2 <- runDaemon(ctx2, cfg, ln2, logger)
	}()
	if err := runHealthcheck(ctx2, []string{"-addr", ln2.Addr().String()}, io.Discard); err != nil {
		cancel2()
		t.Fatal(err)
	}
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("second runDaemon err = %v", err)
	}
	kept, err := os.ReadFile(filepath.Join(wsDir, "AGENTS.md"))
	if err != nil || string(kept) != "# Custom\n" {
		t.Errorf("existing AGENTS.md overwritten: %q (err=%v)", string(kept), err)
	}
}

func TestDaemonShutdownKillsInFlightExec(t *testing.T) {
	wsDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln := peerListener{listen(t)}
	listenAddr := ln.Addr().String()
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	go func() {
		doneCh <- runDaemon(ctx, daemonConfig{
			workspaceDir: wsDir,
			agentsMDPath: filepath.Join(wsDir, "does-not-exist.md"),
		}, ln, logger)
	}()

	pidFile := filepath.Join(wsDir, "chats", "c1", "child.pid")
	payload, _ := json.Marshal(protocol.ExecRequest{
		ChatID: "c1",
		CallID: "shutdown1",
		Cmd:    fmt.Sprintf("sleep 60 & echo $! > %q; wait", pidFile),
	})

	type httpResult struct {
		status int
		err    error
	}
	reqDone := make(chan httpResult, 1)
	go func() {
		resp, err := http.Post("http://"+listenAddr+"/v1/exec", "application/json", bytes.NewReader(payload))
		if err != nil {
			reqDone <- httpResult{err: err}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		reqDone <- httpResult{status: resp.StatusCode}
	}()

	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(pidFile)
		if err == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("timed out waiting for child PID")
	}

	// Cancel daemon context (simulating SIGTERM) while exec is in flight.
	cancel()

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("runDaemon shutdown err = %v, want nil", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("daemon shutdown hung while exec was in flight")
	}

	res := <-reqDone
	if res.err == nil && res.status != http.StatusServiceUnavailable {
		t.Errorf("in-flight exec during shutdown returned HTTP %d, want 503 or connection error", res.status)
	}

	// Child process must be dead (or zombie awaiting init reap) after daemon shutdown.
	killDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(killDeadline) {
		if isPIDDeadOrZombie(childPID) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("child PID %d survived daemon shutdown", childPID)
}

type failAfterFirstAcceptListener struct {
	net.Listener
	accepted bool
	failCh   chan error
}

func (l *failAfterFirstAcceptListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.Listener.Accept()
	}
	return nil, <-l.failCh
}

func TestDaemonServeErrorCancelsActiveExec(t *testing.T) {
	wsDir := t.TempDir()
	failCh := make(chan error, 1)
	fln := &failAfterFirstAcceptListener{Listener: peerListener{listen(t)}, failCh: failCh}

	listenAddr := fln.Addr().String()
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	go func() {
		doneCh <- runDaemon(context.Background(), daemonConfig{
			workspaceDir: wsDir,
			agentsMDPath: filepath.Join(wsDir, "missing.md"),
		}, fln, logger)
	}()

	pidFile := filepath.Join(wsDir, "chats", "c1", "serveerr.pid")
	payload, _ := json.Marshal(protocol.ExecRequest{
		ChatID: "c1",
		CallID: "serveerr1",
		Cmd:    fmt.Sprintf("sleep 60 & echo $! > %q; wait", pidFile),
	})

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := http.Post("http://"+listenAddr+"/v1/exec", "application/json", bytes.NewReader(payload))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(pidFile)
		if err == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("timed out waiting for child PID")
	}

	// Trigger a permanent Accept error while the exec handler is active.
	wantErr := errors.New("permanent listener failure")
	failCh <- wantErr

	select {
	case err := <-doneCh:
		if !errors.Is(err, wantErr) {
			t.Fatalf("runDaemon err = %v, want %v", err, wantErr)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("daemon hung waiting for active handler after permanent Serve error")
	}
	<-reqDone

	killDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(killDeadline) {
		if isPIDDeadOrZombie(childPID) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("child PID %d survived permanent Serve error teardown", childPID)
}

func isPIDDeadOrZombie(pid int) bool {
	if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
		return true
	}
	statBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	s := string(statBytes)
	idx := strings.LastIndexByte(s, ')')
	return idx >= 0 && idx+2 < len(s) && s[idx+2] == 'Z'
}

func TestRunHealthcheckResponses(t *testing.T) {
	// Invalid flags.
	if err := runHealthcheck(context.Background(), []string{"-timeout", "0s"}, io.Discard); err == nil {
		t.Error("expected error for zero timeout")
	}
	if err := runHealthcheck(context.Background(), []string{"extra"}, io.Discard); err == nil {
		t.Error("expected error for extra positional args")
	}

	// Non-200 status with otherwise valid ok=true JSON body.
	ts503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"ok":true,"version":"0.1.0","disk_free_mb":100}`))
	}))
	defer ts503.Close()
	if err := runHealthcheck(context.Background(), []string{"-addr", ts503.Listener.Addr().String()}, io.Discard); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("503 healthcheck err = %v, want error mentioning 503", err)
	}

	// 200 with ok=false.
	tsFalse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":false,"version":"0.1.0","disk_free_mb":100}`))
	}))
	defer tsFalse.Close()
	if err := runHealthcheck(context.Background(), []string{"-addr", tsFalse.Listener.Addr().String()}, io.Discard); err == nil || !strings.Contains(err.Error(), "ok=false") {
		t.Errorf("ok=false healthcheck err = %v, want error mentioning ok=false", err)
	}

	// Redirect to a healthy endpoint must still be rejected.
	tsRedir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			http.Redirect(w, r, "/ok", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true,"version":"0.1.0","disk_free_mb":100}`))
	}))
	defer tsRedir.Close()
	if err := runHealthcheck(context.Background(), []string{"-addr", tsRedir.Listener.Addr().String()}, io.Discard); err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Errorf("redirect healthcheck err = %v, want redirect error", err)
	}

	tsBig := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"ok":true}`+strings.Repeat(" ", 64<<10))
	}))
	defer tsBig.Close()
	if err := runHealthcheck(t.Context(), []string{"-addr", tsBig.Listener.Addr().String()}, io.Discard); err != nil {
		t.Errorf("large healthcheck response: %v", err)
	}
}
