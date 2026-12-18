//go:build linux

// Package feishu admits Feishu and Lark messages and prepares queued turns.
package feishu

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

// MemberCounts returns the string fields user_count and bot_count from Get Chat.
type MemberCounts func(ctx context.Context, chatID string) (users, bots string, err error)

type Receiver struct {
	sessions  *store.Store
	botOpenID string
	startedMS int64
	counts    MemberCounts
	logger    *slog.Logger
	groups    sync.Map // chat ID -> *group
}

type group struct {
	mu      sync.Mutex
	pair    bool
	expires time.Time
}

func NewReceiver(sessions *store.Store, botOpenID string, counts MemberCounts, logger *slog.Logger) (*Receiver, error) {
	if sessions == nil || botOpenID == "" || counts == nil || logger == nil {
		return nil, errors.New("feishu: missing store, bot identity, member lookup or logger")
	}
	return &Receiver{
		sessions: sessions, botOpenID: botOpenID, startedMS: time.Now().UnixMilli(),
		counts: counts, logger: logger,
	}, nil
}

type identity struct {
	OpenID string `json:"open_id"`
}

type receiveEvent struct {
	Schema string `json:"schema"`
	Header struct {
		EventType string `json:"event_type"`
	} `json:"header"`
	Event struct {
		Sender struct {
			Type string   `json:"sender_type"`
			ID   identity `json:"sender_id"`
		} `json:"sender"`
		Message struct {
			ChatID      string `json:"chat_id"`
			MessageID   string `json:"message_id"`
			CreateTime  string `json:"create_time"`
			ChatType    string `json:"chat_type"`
			MessageType string `json:"message_type"`
			Content     string `json:"content"`
			ParentID    string `json:"parent_id"`
			RootID      string `json:"root_id"`
			Mentions    []struct {
				Key  string   `json:"key"`
				ID   identity `json:"id"`
				Name string   `json:"name"`
			} `json:"mentions"`
		} `json:"message"`
	} `json:"event"`
}

// Receive handles the SDK's raw im.message.receive_v1 payload. A nil error
// permits acknowledgement; only a non-nil intake needs a new chat worker.
func (r *Receiver) Receive(ctx context.Context, payload []byte) (*store.Intake, error) {
	received := time.Now()
	var e receiveEvent
	if json.Unmarshal(payload, &e) != nil || e.Schema != "2.0" || e.Header.EventType != "im.message.receive_v1" {
		return nil, errors.New("feishu: invalid receive event")
	}
	sender, m := e.Event.Sender, e.Event.Message
	if sender.Type == "bot" {
		return nil, nil
	}
	if sender.Type != "user" || sender.ID.OpenID == "" || protocol.ValidateChatID(m.ChatID) != nil {
		return nil, errors.New("feishu: invalid sender or chat")
	}
	createdMS, err := strconv.ParseInt(m.CreateTime, 10, 64)
	if err != nil || createdMS <= 0 {
		return nil, errors.New("feishu: invalid message creation time")
	}
	// Acknowledge delayed deliveries without creating a startup backlog.
	// Previously accepted messages resume from the journal, not this path.
	if createdMS < r.startedMS {
		return nil, nil
	}
	msg := store.Intake{
		ChatID: m.ChatID, MessageID: m.MessageID, ChatType: m.ChatType, SenderOpenID: sender.ID.OpenID,
		MessageType: m.MessageType, RawContent: m.Content, ParentID: m.ParentID, RootID: m.RootID,
	}
	mentioned := false
	for _, mention := range m.Mentions {
		mentioned = mentioned || mention.ID.OpenID == r.botOpenID
		msg.Mentions = append(msg.Mentions, store.Mention{Key: mention.Key, OpenID: mention.ID.OpenID, Name: mention.Name})
	}
	if msg.ChatType == "group" {
		// Keep a later mention from overtaking a message waiting on Get Chat.
		value, _ := r.groups.LoadOrStore(msg.ChatID, new(group))
		g := value.(*group)
		g.mu.Lock()
		defer g.mu.Unlock()
		if !mentioned && !r.isPair(ctx, msg.ChatID, g, received) {
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.sessions.Enqueue(msg)
}

func (r *Receiver) isPair(ctx context.Context, chatID string, g *group, received time.Time) bool {
	if received.Before(g.expires) {
		return g.pair
	}
	// Feishu expects an ACK within three seconds. Leave the last second
	// for syncing the journal and sending the acknowledgement.
	lookup, cancel := context.WithDeadline(ctx, received.Add(2*time.Second))
	defer cancel()
	users, bots, err := r.counts(lookup, chatID)
	u, userErr := strconv.ParseUint(users, 10, 64)
	b, botErr := strconv.ParseUint(bots, 10, 64)
	if err != nil || lookup.Err() != nil || userErr != nil || botErr != nil {
		// Share a failed lookup with callers already waiting for it, but
		// allow the next new arrival to retry.
		g.pair = false
		g.expires = time.Now()
		r.logger.WarnContext(ctx, "feishu: cannot verify group size; requiring a bot mention")
		return false
	}
	g.pair = u == 1 && b == 1
	// Reuse a lookup across a burst of files, but recheck membership after
	// five minutes so a formerly two-member group cannot stay on auto-reply.
	g.expires = time.Now().Add(5 * time.Minute)
	return g.pair
}
