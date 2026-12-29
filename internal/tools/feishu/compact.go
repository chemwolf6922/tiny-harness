//go:build linux

package feishu

import (
	"context"
	"errors"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func (r *Receiver) sendCompaction(ctx context.Context, rootID string, runner Runner) error {
	text, err := runner.Compact(ctx, rootID)
	if errors.Is(err, store.ErrPersistence) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		text = "Context compaction failed."
	}
	return errors.Join(err, r.api.replyText(ctx, rootID, text, sdkRequestTimeout))
}
