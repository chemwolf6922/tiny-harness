//go:build linux

package store

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"slices"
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
	if !checkpoint.valid() || checkpoint.ThroughSeq != j.completed || checkpoint.ThroughSeq <= j.through ||
		j.round.Pending() {
		return errors.New("invalid compaction boundary or checkpoint")
	}
	if err := j.write(s.dir, chatID, checkpointRecord{j.header("compaction"), checkpoint}); err != nil {
		return err
	}
	j.through = checkpoint.ThroughSeq
	return nil
}

// History reads one fixed journal prefix. Usage retains token accounting from
// all model calls without keeping archived conversation content in memory.
type History struct {
	Active []Record
	Usage  []Message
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
			history.Usage = append(history.Usage, Message{Role: "assistant", Model: cp.Model, Usage: cp.Usage})
			tail := slices.DeleteFunc(history.Active, func(rec Record) bool { return rec.Seq <= cp.ThroughSeq })
			for i := range tail {
				tail[i].Unanchored = true
			}
			summary := Record{Message: Message{Role: "user", Text: "Conversation checkpoint:\n" + cp.Summary}}
			history.Active = append([]Record{summary}, tail...)
		} else {
			if rec.Role == "assistant" && rec.Usage != nil {
				history.Usage = append(history.Usage, Message{Role: rec.Role, Model: rec.Model, Usage: rec.Usage})
			}
			history.Active = append(history.Active, rec)
		}
		return nil
	})
	return history, err
}
