//go:build linux

package agent

import (
	"context"
	"errors"
	"fmt"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func messages(records []store.Record) []store.Message {
	result := make([]store.Message, len(records))
	for i, rec := range records {
		result[i] = rec.Message
	}
	return result
}

func (a *Agent) prepare(ctx context.Context, chatID string, history *[]store.Message, records *[]store.Record) (*llm.Request, error) {
	needed, err := a.client.NeedsCompaction(*history)
	if err != nil {
		return nil, err
	}
	if !needed {
		return a.client.Prepare(chatID, *history)
	}
	return a.compact(ctx, chatID, history, records)
}

func completedBoundary(records []store.Record) int {
	boundary := -1
	for i, rec := range records {
		if rec.Seq != 0 && rec.Role == "assistant" && len(rec.ToolCalls) == 0 {
			boundary = i
		}
	}
	return boundary
}

// Compact runs on the same per-chat worker as ordinary turns.
func (a *Agent) Compact(ctx context.Context, chatID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, busy := a.active.LoadOrStore(chatID, cancel); busy {
		return "", errors.New("agent: chat already has an active turn")
	}
	defer a.active.Delete(chatID)
	saved, err := a.sessions.History(ctx, chatID)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("%w: compaction replay: %w", store.ErrPersistence, err)
	}
	if completedBoundary(saved.Active) < 0 {
		return "No completed turns to compact.", nil
	}
	history := messages(saved.Active)
	if _, err := a.compact(ctx, chatID, &history, &saved.Active); err != nil {
		return "", err
	}
	return "Context compacted.", nil
}

func (a *Agent) compact(ctx context.Context, chatID string, history *[]store.Message, records *[]store.Record) (*llm.Request, error) {
	boundary := completedBoundary(*records)
	if boundary < 0 {
		return a.client.Prepare(chatID, *history)
	}
	prefix := messages((*records)[:boundary+1])
	summary, err := a.client.Summarize(ctx, chatID, prefix)
	if err != nil {
		return nil, fmt.Errorf("agent: compaction failed: %w", err)
	}
	// Keep any unfinished turn intact, including every parallel tool result.
	tail := append([]store.Message(nil), (*history)[len(prefix):]...)
	for i := range tail {
		tail[i].Unanchored = true
	}
	next := append([]store.Message{{Role: "user", Text: "Conversation checkpoint:\n" + summary.Text}}, tail...)
	var req *llm.Request
	if len(tail) != 0 {
		req, err = a.client.Prepare(chatID, next)
		if err != nil {
			return nil, err
		}
	}
	stillNeeded, err := a.client.NeedsCompaction(next)
	if err != nil {
		return nil, err
	}
	if stillNeeded {
		return nil, fmt.Errorf("%w: compaction did not restore the configured input budget", llm.ErrContextLength)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cp := store.Checkpoint{ThroughSeq: (*records)[boundary].Seq, Summary: summary.Text, Model: summary.Model, Usage: summary.Usage}
	if err := a.sessions.Compact(chatID, cp); err != nil {
		return nil, fmt.Errorf("%w: compaction: %w", store.ErrPersistence, err)
	}
	*history = next
	*records = append([]store.Record{{Message: next[0]}}, (*records)[boundary+1:]...)
	for i := 1; i < len(*records); i++ {
		(*records)[i].Unanchored = true
	}
	return req, nil
}
