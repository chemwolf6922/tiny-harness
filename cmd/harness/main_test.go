//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func TestCheckConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path, os.Getuid()); err == nil {
		t.Fatal("accepted empty config despite missing credentials")
	}
	const valid = `{
		"feishu":{"app_id":"fixture","app_secret":"fixture"},
		"llm":{"endpoint":"https://api.openai.com/v1","api_key":"fixture","model":"test"}
	}`
	if err := os.WriteFile(path, []byte(valid), 0o600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := loadConfig(path, os.Getuid()); err != nil || cfg.Feishu.AppID != "fixture" {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(dir, "fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{filepath.Join(dir, "missing"), dir, link, fifo} {
		if _, err := loadConfig(invalid, os.Getuid()); err == nil {
			t.Errorf("accepted invalid config %q", invalid)
		}
	}
	if _, err := loadConfig(path, os.Getuid()+1); err == nil {
		t.Error("accepted config with wrong owner")
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path, os.Getuid()); err == nil {
		t.Error("accepted group-readable config")
	}
}

func TestSandboxStartup(t *testing.T) {
	for _, test := range []struct {
		name   string
		status *protocol.HealthResponse
		err    error
	}{
		{name: "unhealthy", status: &protocol.HealthResponse{Version: "untrusted"}},
		{name: "transport", err: errors.New("untrusted")},
	} {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			dir := t.TempDir()
			err := serve(t.Context(), logger, dir, func(ctx context.Context) (*protocol.HealthResponse, error) {
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > 5*time.Second {
					t.Fatal("expected bounded health check")
				}
				return test.status, test.err
			}, func(context.Context, *store.Store) error {
				t.Fatal("started Feishu with an unhealthy sandbox")
				return nil
			})
			if err == nil || strings.Contains(err.Error(), "untrusted") || logs.Len() != 0 {
				t.Fatalf("unexpected startup error or logs: %v, %q", err, &logs)
			}
			reopened, err := store.Open(dir)
			if err != nil {
				t.Fatalf("failed startup left the store locked: %v", err)
			}
			reopened.Close()
		})
	}
}

func TestReadyUntilCanceled(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		done := make(chan error, 1)
		go func() {
			done <- serve(ctx, logger, dir, func(context.Context) (*protocol.HealthResponse, error) {
				return &protocol.HealthResponse{OK: true, Version: "untrusted", DiskFreeMB: 42}, nil
			}, func(ctx context.Context, sessions *store.Store) error {
				if _, err := sessions.ReadyIntakes(); err != nil {
					t.Error(err)
				}
				<-ctx.Done()
				return ctx.Err()
			})
		}()
		synctest.Wait()
		if logs.Len() == 0 || strings.Contains(logs.String(), "untrusted") {
			t.Fatalf("unexpected readiness log: %q", &logs)
		}
		err := serve(ctx, logger, dir, func(context.Context) (*protocol.HealthResponse, error) {
			t.Fatal("second writer contacted the sandbox")
			return nil, nil
		}, nil)
		if !errors.Is(err, store.ErrLocked) {
			t.Fatalf("second writer: %v", err)
		}
		select {
		case err := <-done:
			t.Fatalf("exited before cancellation: %v", err)
		default:
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
	reopened, err := store.Open(dir)
	if err != nil {
		t.Fatalf("shutdown left the store locked: %v", err)
	}
	reopened.Close()
}

func TestCancelDuringHealthCheck(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	err := serve(ctx, logger, t.TempDir(), func(probe context.Context) (*protocol.HealthResponse, error) {
		cancel()
		return nil, probe.Err()
	}, func(context.Context, *store.Store) error {
		t.Fatal("started Feishu during canceled startup")
		return nil
	})
	if err != nil || logs.Len() != 0 {
		t.Fatalf("canceled startup: %v, %q", err, &logs)
	}
}

func TestListenerFailureClosesStorage(t *testing.T) {
	dir := t.TempDir()
	want := errors.New("feishu: connection ended")
	err := serve(t.Context(), slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), dir,
		func(context.Context) (*protocol.HealthResponse, error) {
			return &protocol.HealthResponse{OK: true}, nil
		}, func(context.Context, *store.Store) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("lost listener error: %v", err)
	}
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
}
