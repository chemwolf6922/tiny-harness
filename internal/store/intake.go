//go:build linux

package store

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"time"
)

// ChatIDs lists saved sessions, not every chat the bot has joined. Empty
// journals created by a read or rejected input are not saved sessions.
func (s *Store) ChatIDs(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return nil, os.ErrClosed
	}
	ids := []string{}
	s.journals.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		j := value.(*journal)
		j.mu.Lock()
		saved := j.size != 0
		j.mu.Unlock()
		if saved {
			ids = append(ids, key.(string))
		}
		return true
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.Sort(ids)
	return ids, nil
}

// Intake is the part of a Feishu receive event needed to process it after
// restart. MessageID, not the delivery's event ID, is also the agent turn ID.
type Intake struct {
	ChatID       string    `json:"chat_id"`
	MessageID    string    `json:"message_id"`
	ChatType     string    `json:"chat_type,omitempty"`
	SenderOpenID string    `json:"sender_open_id,omitempty"`
	MessageType  string    `json:"message_type,omitempty"`
	RawContent   string    `json:"raw_content,omitempty"`
	Mentions     []Mention `json:"mentions,omitempty"`
	ParentID     string    `json:"parent_id,omitempty"`
	RootID       string    `json:"root_id,omitempty"`
}

type Mention struct {
	Key    string `json:"key"`
	OpenID string `json:"open_id"`
	Name   string `json:"name"`
}

func (m Intake) clone() Intake {
	m.Mentions = slices.Clone(m.Mentions)
	return m
}

type intakeRecord struct {
	recordHeader
	TurnID string `json:"turn_id"`
	Status string `json:"status"`
	Intake
}

func (r intakeRecord) valid(chatID string) bool {
	if r.ChatID != chatID || r.MessageID == "" || r.TurnID != r.MessageID {
		return false
	}
	switch r.Status {
	case "queued":
		return (r.ChatType == "p2p" || r.ChatType == "group") && r.SenderOpenID != "" &&
			r.MessageType != "" && r.RawContent != ""
	case "done", "command":
		return r.ChatType == "" && r.SenderOpenID == "" && r.MessageType == "" &&
			r.RawContent == "" && len(r.Mentions) == 0 && r.ParentID == "" && r.RootID == ""
	}
	return false
}

type inbox struct {
	queue     []Intake
	seen      map[string]int64 // zero while queued, completion timestamp otherwise
	lastSweep int64
}

// Feishu retries after 15s, 5m, 1h and 6h. Round the cumulative 7h05m15s
// up to the next hour for delivery delays. Unfinished turns never expire.
// https://open.feishu.cn/document/server-docs/event-subscription-guide/overview
const retryWindow = 8 * time.Hour

func expired(done, now int64) bool {
	return done != 0 && now-done >= int64(retryWindow/time.Second)
}

var errDuplicate = errors.New("duplicate intake")

func (q *inbox) check(rec intakeRecord) error {
	if rec.Status == "queued" || rec.Status == "command" {
		if done, ok := q.seen[rec.MessageID]; ok && !expired(done, rec.TS) {
			return errDuplicate
		}
	} else if len(q.queue) == 0 || q.queue[0].MessageID != rec.MessageID {
		return errors.New("completion does not match the active intake")
	}
	return nil
}

func (q *inbox) commit(rec intakeRecord) {
	// Sweep once per retry window, using only committed timestamps so a
	// clock correction after startup or a failed write cannot change replay.
	if rec.TS-q.lastSweep >= int64(retryWindow/time.Second) {
		maps.DeleteFunc(q.seen, func(_ string, done int64) bool { return expired(done, rec.TS) })
		q.lastSweep = rec.TS
	}
	if q.seen == nil {
		q.seen = make(map[string]int64)
	}
	if rec.Status == "command" {
		q.seen[rec.MessageID] = rec.TS
		return
	}
	if rec.Status == "queued" {
		q.seen[rec.MessageID] = 0
		q.queue = append(q.queue, rec.Intake.clone())
		return
	}
	q.queue[0] = Intake{}
	q.queue = q.queue[1:]
	q.seen[rec.MessageID] = rec.TS
}

// Enqueue syncs the accepted event before the caller can acknowledge it.
// Start a worker only for a non-nil result. Duplicates and messages queued
// behind an existing worker both return nil without starting another one.
func (s *Store) Enqueue(msg Intake) (*Intake, error) {
	return s.recordIntake("queued", msg)
}

// Finish syncs completion and returns the next turn for this chat's worker,
// or nil if it should exit. Enqueue and Finish cannot lose a worker wakeup.
func (s *Store) Finish(chatID, messageID string) (*Intake, error) {
	return s.recordIntake("done", Intake{ChatID: chatID, MessageID: messageID})
}

// MarkCommand syncs command deduplication without changing the chat FIFO.
// Commands are one-shot control signals, not work to replay after restart.
func (s *Store) MarkCommand(chatID, messageID string) (bool, error) {
	msg, err := s.recordIntake("command", Intake{ChatID: chatID, MessageID: messageID})
	return msg != nil, err
}

func (s *Store) recordIntake(status string, msg Intake) (*Intake, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, err := s.journal(msg.ChatID)
	if err != nil {
		return nil, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return nil, j.err
	}
	rec := intakeRecord{recordHeader: j.header("turn_intake"), TurnID: msg.MessageID, Status: status, Intake: msg}
	if !rec.valid(msg.ChatID) {
		return nil, errors.New("invalid intake")
	}
	q := &j.inbox
	if err := q.check(rec); err != nil {
		if err == errDuplicate {
			return nil, nil
		}
		return nil, err
	}
	if err := j.write(s.dir, msg.ChatID, rec); err != nil {
		return nil, err
	}
	q.commit(rec)
	if status == "command" {
		return &msg, nil
	}
	if len(q.queue) == 0 || (status == "queued" && len(q.queue) > 1) {
		return nil, nil
	}
	next := q.queue[0].clone()
	return &next, nil
}

// ReadyIntakes returns one worker start per nonempty chat at startup. Call
// before accepting live events; Finish advances each worker through its FIFO.
func (s *Store) ReadyIntakes() ([]Intake, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.lock == nil {
		return nil, os.ErrClosed
	}
	var ready []Intake
	var err error
	s.journals.Range(func(_, value any) bool {
		j := value.(*journal)
		j.mu.Lock()
		defer j.mu.Unlock()
		if j.err != nil {
			err = j.err
			return false
		}
		if len(j.inbox.queue) != 0 {
			ready = append(ready, j.inbox.queue[0].clone())
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return ready, nil
}
