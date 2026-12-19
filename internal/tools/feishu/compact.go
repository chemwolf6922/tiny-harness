//go:build linux

package feishu

import (
	"context"
	"errors"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type compactRunner interface {
	Compact(context.Context, string) (string, error)
}

func (r *Receiver) sendCompaction(ctx context.Context, chatID string, runner Runner) error {
	compactor, ok := runner.(compactRunner)
	if !ok {
		return errors.New("feishu: agent compaction unavailable")
	}
	text, err := compactor.Compact(ctx, chatID)
	if errors.Is(err, store.ErrPersistence) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		text = "Context compaction failed."
	}
	// Match the SDK bootstrap budget for this one-shot command response.
	send, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return errors.Join(err, r.api.SendMessage(send, chatID, text))
}
