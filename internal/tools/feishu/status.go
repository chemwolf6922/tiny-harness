//go:build linux

package feishu

import (
	"context"
	"fmt"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func (r *Receiver) sendStatus(ctx context.Context, msg store.Intake, runner Runner) error {
	text, err := runner.Status(ctx, msg.ThreadRootID)
	if err != nil {
		return err
	}
	probe, cancel := context.WithTimeout(ctx, protocol.SandboxHealthTimeout)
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
	return r.api.replyText(context.WithValue(ctx, recipientKey{}, msg.SenderOpenID), msg.ThreadRootID, text, sdkRequestTimeout)
}
