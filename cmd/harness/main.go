//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger); err != nil {
		logger.Error("harness startup failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) != 1 {
		return errors.New("unexpected command arguments")
	}
	if err := checkConfig("/etc/tiny-harness/config.json", 1000); err != nil {
		return err
	}
	if err := checkDataDir("/data"); err != nil {
		return err
	}
	return serve(ctx, logger, sandboxclient.New().Health)
}

func checkConfig(path string, owner int) error {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return errors.New("cannot open config file")
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return errors.New("cannot inspect config file")
	}
	if info.Mode() != 0o600 || int(info.Sys().(*syscall.Stat_t).Uid) != owner {
		return fmt.Errorf("config must be a regular file owned by uid %d with mode 0600", owner)
	}
	_, err = config.Load(file)
	return err
}

func checkDataDir(dir string) error {
	probe, err := os.CreateTemp(dir, ".startup-*")
	if err != nil {
		return errors.New("cannot create file in data directory")
	}
	closeErr := probe.Close()
	if err := os.Remove(probe.Name()); err != nil || closeErr != nil {
		return errors.New("cannot clean up data directory probe")
	}
	return nil
}

func serve(ctx context.Context, logger *slog.Logger, health func(context.Context) (*protocol.HealthResponse, error)) error {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	status, err := health(probeCtx)
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return errors.New("sandbox health check failed")
	}
	if !status.OK {
		return errors.New("sandbox is not ready")
	}
	logger.Info("harness ready", "disk_free_mb", status.DiskFreeMB)
	<-ctx.Done()
	return nil
}
