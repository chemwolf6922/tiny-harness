//go:build linux

package feishu

import (
	"context"
	"errors"
	"fmt"

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type Runner interface {
	RunQueued(context.Context, string, string, func(context.Context) (agent.Turn, error)) (string, error)
	Status(context.Context, string) (string, error)
	Compact(context.Context, string) (string, error)
}

// Work processes the FIFO selected by Enqueue or ReadyIntakes. Schedule it
// outside the receive callback and join all workers before closing the store.
// Ordinary assistant text stays private; replies use the agent's send tools.
func (r *Receiver) Work(ctx context.Context, first store.Intake, runner Runner) error {
	for msg := &first; msg != nil; {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := r.runIntake(ctx, *msg, runner)
		// Shutdown leaves unfinished intake durable for the next process.
		// A turn-local failure (including /stop) must not block later intake.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, store.ErrPersistence) {
			return err
		}
		if err != nil {
			r.logger.ErrorContext(ctx, "feishu: turn failed", "chat_id", msg.ChatID, "message_id", msg.MessageID, "error", err)
		}
		msg, err = r.sessions.Finish(msg.ThreadRootID, msg.MessageID)
		if err != nil {
			return fmt.Errorf("feishu: cannot finish intake: %w", err)
		}
	}
	return nil
}

func (r *Receiver) runIntake(parent context.Context, msg store.Intake, runner Runner) error {
	ctx, cancel := context.WithCancel(context.WithValue(parent, recipientKey{}, msg.SenderOpenID))
	defer cancel()
	r.active.Store(msg.ThreadRootID, cancel)
	defer r.active.Delete(msg.ThreadRootID)
	if msg.MessageType == "text" {
		body, err := r.parse(msg.MessageType, msg.RawContent, msg.Mentions)
		if err == nil && body.text == "/compact" {
			return r.sendCompaction(ctx, msg.ThreadRootID, runner)
		}
	}
	defer r.thinking(ctx, msg)()
	_, err := runner.RunQueued(ctx, msg.ThreadRootID, msg.MessageID, func(ctx context.Context) (agent.Turn, error) {
		return r.Prepare(ctx, msg)
	})
	return err
}
