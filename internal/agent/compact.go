//go:build linux

package agent

import (
	"context"
	"errors"
	"fmt"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func (a *Agent) prepare(ctx context.Context, chatID string, history *store.History) (*llm.Request, error) {
	if len(history.Completed()) == 0 {
		return a.client.Prepare(chatID, history.Active)
	}
	req, err := a.client.PrepareFull(chatID, history.Active)
	if errors.Is(err, llm.ErrContextLength) {
		return a.compact(ctx, chatID, history)
	}
	return req, err
}

// Compact runs on the same per-thread worker as ordinary turns.
func (a *Agent) Compact(ctx context.Context, chatID string) (string, error) {
	ctx, finish, err := a.begin(ctx, chatID)
	if err != nil {
		return "", err
	}
	defer finish()
	saved, err := a.sessions.History(ctx, chatID)
	if err != nil {
		return "", err
	}
	if len(saved.Completed()) == 0 {
		return "No completed turns to compact.", nil
	}
	if _, err := a.compact(ctx, chatID, &saved); err != nil {
		return "", err
	}
	return "Context compacted.", nil
}

func (a *Agent) compact(ctx context.Context, chatID string, history *store.History) (*llm.Request, error) {
	summary, err := a.client.Summarize(ctx, chatID, history.Completed())
	if err != nil {
		return nil, fmt.Errorf("agent: compaction failed: %w", err)
	}
	cp := history.ReplaceCompleted(*summary)
	var req *llm.Request
	if len(history.Active) == 1 {
		err = a.client.CheckBudget(history.Active)
	} else {
		req, err = a.client.PrepareFull(chatID, history.Active)
	}
	if err != nil {
		return nil, fmt.Errorf("agent: compacted context: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := a.sessions.Compact(chatID, cp); err != nil {
		return nil, fmt.Errorf("%w: compaction: %w", store.ErrPersistence, err)
	}
	return req, nil
}
