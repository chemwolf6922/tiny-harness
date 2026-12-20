//go:build linux

package feishu

import (
	"context"
	"errors"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func (r *Receiver) sendCompaction(ctx context.Context, chatID string, runner Runner) error {
	text, err := runner.Compact(ctx, chatID)
	if errors.Is(err, store.ErrPersistence) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		text = "Context compaction failed."
	}
	return errors.Join(err, r.api.sendCommandReply(ctx, chatID, text))
}
