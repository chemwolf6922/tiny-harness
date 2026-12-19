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
	Run(context.Context, agent.Turn) (string, error)
}

// Work processes the FIFO selected by Enqueue or ReadyIntakes. Schedule it
// outside the receive callback and join all workers before closing the store.
// Ordinary assistant text stays private; replies use the agent's send tools.
func (r *Receiver) Work(ctx context.Context, first store.Intake, runner Runner) error {
	if runner == nil {
		return errors.New("feishu: missing agent runner")
	}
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
		msg, err = r.sessions.Finish(msg.ChatID, msg.MessageID)
		if err != nil {
			return fmt.Errorf("feishu: cannot finish intake: %w", err)
		}
	}
	return nil
}

func (r *Receiver) runIntake(parent context.Context, msg store.Intake, runner Runner) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	r.active.Store(msg.ChatID, cancel)
	defer r.active.Delete(msg.ChatID)
	defer r.thinking(ctx, msg)()
	if msg.MessageType == "text" {
		body, err := r.parse(msg.MessageType, msg.RawContent, msg.Mentions)
		if err == nil && body.text == "/compact" {
			return r.sendCompaction(ctx, msg.ChatID, runner)
		}
	}
	turn, err := r.workerTurn(ctx, msg)
	if err != nil {
		return err
	}
	_, err = runner.Run(ctx, turn)
	return err
}

func (r *Receiver) workerTurn(ctx context.Context, msg store.Intake) (agent.Turn, error) {
	var turn agent.Turn
	err := r.sessions.Replay(msg.ChatID, func(rec store.Record) error {
		if rec.TurnID == msg.MessageID && rec.Role == "user" {
			turn = agent.Turn{ChatID: msg.ChatID, ID: msg.MessageID, Text: rec.Text, MediaRefs: rec.MediaRefs}
		}
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return agent.Turn{}, ctx.Err()
		}
		return agent.Turn{}, fmt.Errorf("%w: replay: %w", store.ErrPersistence, err)
	}
	if turn.ID != "" {
		return turn, nil
	}
	return r.Prepare(ctx, msg)
}
