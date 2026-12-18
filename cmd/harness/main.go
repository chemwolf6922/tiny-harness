//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"golang.org/x/sys/unix"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), unix.SIGINT, unix.SIGTERM)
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
	return serve(ctx, logger, "/data", sandboxclient.New().Health)
}

func checkConfig(path string, owner int) error {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return errors.New("cannot open config file")
	}
	defer file.Close()

	var info unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &info); err != nil {
		return errors.New("cannot inspect config file")
	}
	if info.Mode != unix.S_IFREG|0o600 || int(info.Uid) != owner {
		return fmt.Errorf("config must be a regular file owned by uid %d with mode 0600", owner)
	}
	_, err = config.Load(file)
	return err
}

func serve(ctx context.Context, logger *slog.Logger, dir string, health func(context.Context) (*protocol.HealthResponse, error)) (err error) {
	sessions, err := store.Open(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, sessions.Close()) }()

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
