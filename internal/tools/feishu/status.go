//go:build linux

package feishu

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type statusRunner interface {
	Status(context.Context, string) (string, error)
}

func (r *Receiver) sendStatus(ctx context.Context, chatID string, runner Runner) error {
	reporter, ok := runner.(statusRunner)
	if !ok {
		return errors.New("feishu: agent status unavailable")
	}
	text, err := reporter.Status(ctx, chatID)
	if err != nil {
		return err
	}
	// Match the startup health probe's five-second budget.
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	health, err := r.health(probe)
	cancel()
	if err != nil || health == nil {
		r.logger.WarnContext(ctx, "feishu: status sandbox health check failed")
		text += "\nSandbox health: unavailable"
	} else {
		text += fmt.Sprintf("\nSandbox OK: %t\nSandbox disk free MB: %d", health.OK, health.DiskFreeMB)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Match the SDK bootstrap budget for this one-shot command response.
	send, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return r.api.SendMessage(send, chatID, text)
}
