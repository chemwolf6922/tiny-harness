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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func TestParseDaemonFlagsAllowSelfLoopbackGuard(t *testing.T) {
	for _, badAddr := range []string{":7331", "0.0.0.0:7331", "[::]:7331", "192.0.2.10:7331", "bad-addr"} {
		_, err := parseDaemonFlags([]string{"-addr", badAddr, "-allow-self"}, io.Discard)
		if err == nil {
			t.Errorf("parseDaemonFlags(-addr %q -allow-self) succeeded, want error", badAddr)
		}
	}

	for _, okAddr := range []string{"127.0.0.1:7331", "[::1]:7331", "localhost:7331", "127.0.0.1:0"} {
		cfg, err := parseDaemonFlags([]string{"-addr", okAddr, "-allow-self"}, io.Discard)
		if err != nil {
			t.Errorf("parseDaemonFlags(-addr %q -allow-self) err = %v, want nil", okAddr, err)
		}
		if !cfg.allowSelf || cfg.addr != okAddr {
			t.Errorf("cfg = %+v", cfg)
		}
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

func TestDaemonLifecycleHealthcheckAndSelfRejection(t *testing.T) {
	wsDir := t.TempDir()
	templatePath := filepath.Join(t.TempDir(), "AGENTS.md")
	if err := os.WriteFile(templatePath, []byte("# Default Agents\n"), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readyCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	go func() {
		doneCh <- runDaemon(ctx, daemonConfig{
			addr:         "127.0.0.1:0",
			workspaceDir: wsDir,
			allowSelf:    false,
			agentsMDPath: templatePath,
		}, logger, func(listenAddr string) {
			readyCh <- listenAddr
		})
	}()

	var listenAddr string
	select {
	case listenAddr = <-readyCh:
	case err := <-doneCh:
		t.Fatalf("daemon exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for daemon startup")
	}

	// AGENTS.md was seeded into workspace root.
	seeded, err := os.ReadFile(filepath.Join(wsDir, "AGENTS.md"))
	if err != nil || string(seeded) != "# Default Agents\n" {
		t.Fatalf("seeded AGENTS.md = %q (err=%v)", string(seeded), err)
	}

	// Built-in healthcheck subcommand succeeds over loopback.
	if err := run(context.Background(), []string{"healthcheck", "-addr", listenAddr, "-timeout", "2s"}, io.Discard); err != nil {
		t.Fatalf("healthcheck failed: %v", err)
	}

	// Default daemon (allowSelf=false) rejects loopback /v1/exec with 403.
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

	// Restarting with modified template preserves existing workspace AGENTS.md
	// and tolerates a missing template path.
	if err := os.WriteFile(filepath.Join(wsDir, "AGENTS.md"), []byte("# Custom\n"), 0o644); err != nil {
		t.Fatalf("write custom AGENTS.md: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	ready2 := make(chan string, 1)
	done2 := make(chan error, 1)
	go func() {
		done2 <- runDaemon(ctx2, daemonConfig{
			addr:         "127.0.0.1:0",
			workspaceDir: wsDir,
			allowSelf:    false,
			agentsMDPath: templatePath,
		}, logger, func(a string) { ready2 <- a })
	}()
	<-ready2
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

	readyCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	go func() {
		doneCh <- runDaemon(ctx, daemonConfig{
			addr:         "127.0.0.1:0",
			workspaceDir: wsDir,
			allowSelf:    true,
			agentsMDPath: filepath.Join(wsDir, "does-not-exist.md"),
		}, logger, func(a string) { readyCh <- a })
	}()

	listenAddr := <-readyCh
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
	baseLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	failCh := make(chan error, 1)
	fln := &failAfterFirstAcceptListener{Listener: baseLn, failCh: failCh}

	readyCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	go func() {
		doneCh <- runDaemonWithListen(
			context.Background(),
			daemonConfig{
				addr:         "127.0.0.1:0",
				workspaceDir: wsDir,
				allowSelf:    true,
				agentsMDPath: filepath.Join(wsDir, "missing.md"),
			},
			func(context.Context, string) (net.Listener, error) { return fln, nil },
			logger,
			func(a string) { readyCh <- a },
		)
	}()

	listenAddr := <-readyCh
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
			t.Fatalf("runDaemonWithListen err = %v, want %v", err, wantErr)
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

func TestRunHealthcheckFailures(t *testing.T) {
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

	// Oversized but otherwise valid ok=true JSON response rejected via limit+1 cap.
	tsBig := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix := `{"ok":true,"version":"`
		suffix := `","disk_free_mb":100}`
		pad := strings.Repeat("a", maxHealthResponseBytes-len(prefix)-len(suffix)+1)
		_, _ = w.Write([]byte(prefix + pad + suffix))
	}))
	defer tsBig.Close()
	if err := runHealthcheck(context.Background(), []string{"-addr", tsBig.Listener.Addr().String()}, io.Discard); err == nil || !strings.Contains(err.Error(), "size limit exceeded") {
		t.Errorf("oversized healthcheck err = %v, want size limit exceeded", err)
	}
}

func TestHandlerGateBlocksAdmissionAfterClose(t *testing.T) {
	var gate handlerGate

	if !gate.Enter() {
		t.Fatal("initial Enter() = false, want true")
	}

	gate.Close()

	if gate.Enter() {
		t.Fatal("Enter() after Close() = true, want false")
	}

	waitDone := make(chan struct{})
	go func() {
		gate.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		t.Fatal("Wait() returned while admitted handler was still active")
	case <-time.After(30 * time.Millisecond):
	}

	// Concurrent post-Close admissions must all be rejected without racing Wait().
	var racers sync.WaitGroup
	for range 16 {
		racers.Add(1)
		go func() {
			defer racers.Done()
			if gate.Enter() {
				t.Errorf("concurrent Enter() after Close() returned true")
				gate.Leave()
			}
		}()
	}
	racers.Wait()

	gate.Leave()
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("Wait() did not return after active handler called Leave()")
	}
}
