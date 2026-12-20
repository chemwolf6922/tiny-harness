//go:build linux

package store

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
)

// Checkpoint replaces a completed conversation prefix only in model input.
// Original messages and frozen media remain in the private store.
type Checkpoint struct {
	ThroughSeq uint64         `json:"through_seq"`
	Summary    string         `json:"summary_text"`
	Model      string         `json:"model"`
	Usage      jsontext.Value `json:"usage"`
}

type checkpointRecord struct {
	recordHeader
	Checkpoint
}

func (c Checkpoint) valid() bool {
	return c.ThroughSeq != 0 && strings.TrimSpace(c.Summary) != "" && c.Model != "" && c.Usage.Kind() == '{'
}

func (s *Store) Compact(chatID string, checkpoint Checkpoint) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, err := s.journal(chatID)
	if err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	if !checkpoint.valid() || checkpoint.ThroughSeq != j.completed || j.round.Pending() {
		return errors.New("invalid compaction boundary or checkpoint")
	}
	if err := j.write(s.dir, chatID, checkpointRecord{j.header("compaction"), checkpoint}); err != nil {
		return err
	}
	j.completed = 0
	return nil
}

// History reads one fixed journal prefix. Usage retains token accounting from
// all model calls without keeping archived conversation content in memory.
type History struct {
	Active     []Message
	Usage      []jsontext.Value
	completed  int
	throughSeq uint64
}

func (h History) Completed() []Message {
	return h.Active[:h.completed]
}

func (h *History) ReplaceCompleted(summary Message) Checkpoint {
	cp := Checkpoint{ThroughSeq: h.throughSeq, Summary: summary.Text, Model: summary.Model, Usage: summary.Usage}
	h.apply(cp)
	return cp
}

func (h *History) apply(cp Checkpoint) {
	tail := h.Active[h.completed:]
	for index := range tail {
		tail[index].Unanchored = true
	}
	h.Active = append([]Message{{Role: "user", Text: "Conversation checkpoint:\n" + cp.Summary}}, tail...)
	h.Usage = append(h.Usage, cp.Usage)
	h.completed, h.throughSeq = 0, 0
}

func (s *Store) History(ctx context.Context, chatID string) (History, error) {
	var history History
	if err := ctx.Err(); err != nil {
		return history, err
	}
	err := s.replay(chatID, func(rec Record) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if cp := rec.Checkpoint; cp != nil {
			history.apply(*cp)
			return nil
		}
		history.Active = append(history.Active, rec.Message)
		if rec.CompletesTurn() {
			history.completed, history.throughSeq = len(history.Active), rec.Seq
		}
		if rec.Role == "assistant" && rec.Usage != nil {
			history.Usage = append(history.Usage, rec.Usage)
		}
		return nil
	})
	if err != nil && !errors.Is(err, ctx.Err()) {
		return History{}, fmt.Errorf("%w: replay: %w", ErrPersistence, err)
	}
	return history, ctx.Err()
}
