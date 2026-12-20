//go:build linux

package feishu

import (
	"context"
	"fmt"
	"time"
)

func (r *Receiver) sendStatus(ctx context.Context, chatID string, runner Runner) error {
	text, err := runner.Status(ctx, chatID)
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
	return r.api.sendCommandReply(ctx, chatID, text)
}
