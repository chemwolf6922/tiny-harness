//go:build linux

package agent

import (
	"context"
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
	boundary := -1
	for i, rec := range *records {
		if rec.Seq != 0 && rec.Role == "assistant" && len(rec.ToolCalls) == 0 {
			boundary = i
		}
	}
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
	req, err := a.client.Prepare(chatID, next)
	if err != nil {
		return nil, err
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
