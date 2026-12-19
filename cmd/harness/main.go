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

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/tools/feishu"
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
	cfg, err := loadConfig("/etc/tiny-harness/config.json", 1000)
	if err != nil {
		return err
	}
	sandbox := sandboxclient.New()
	return serve(ctx, logger, "/data", sandbox.Health, func(ctx context.Context, sessions *store.Store) error {
		api, err := feishu.NewClient(cfg.Feishu, logger)
		if err != nil {
			return err
		}
		botID, err := api.BotOpenID(ctx)
		if err != nil {
			return err
		}
		receiver, err := feishu.NewReceiver(sessions, botID, api, sandbox.Upload, sandbox.Health, logger)
		if err != nil {
			return err
		}
		runner, err := agent.New(*cfg, sessions, sandbox, api, logger)
		if err != nil {
			return err
		}
		return receiver.Listen(ctx, runner)
	})
}

func loadConfig(path string, owner int) (*config.Config, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, errors.New("cannot open config file")
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, errors.New("cannot inspect config file")
	}
	if info.Mode() != 0o600 || int(info.Sys().(*syscall.Stat_t).Uid) != owner {
		return nil, fmt.Errorf("config must be a regular file owned by uid %d with mode 0600", owner)
	}
	return config.Load(file)
}

func serve(ctx context.Context, logger *slog.Logger, dir string, health func(context.Context) (*protocol.HealthResponse, error), listen func(context.Context, *store.Store) error) (err error) {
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
	logger.Info("sandbox ready", "disk_free_mb", status.DiskFreeMB)
	err = listen(ctx, sessions)
	if ctx.Err() != nil {
		return nil
	}
	return err
}
