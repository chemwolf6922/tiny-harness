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
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// MemberCounts returns the string fields user_count and bot_count from Get Chat.
type MemberCounts func(ctx context.Context, chatID string) (users, bots string, err error)

type Receiver struct {
	sessions  *store.Store
	botOpenID string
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
	return &Receiver{sessions: sessions, botOpenID: botOpenID, counts: counts, logger: logger}, nil
}

// Receive handles the SDK's raw im.message.receive_v1 payload. A nil error
// permits acknowledgement; only a non-nil intake needs a new chat worker.
func (r *Receiver) Receive(ctx context.Context, payload []byte) (*store.Intake, error) {
	received := time.Now()
	var e larkim.P2MessageReceiveV1
	if json.Unmarshal(payload, &e) != nil || e.EventV2Base == nil || e.Schema != "2.0" ||
		e.EventV2Base.Header == nil || e.EventV2Base.Header.EventType != "im.message.receive_v1" ||
		e.Event == nil || e.Event.Sender == nil || e.Event.Message == nil {
		return nil, errors.New("feishu: invalid receive event")
	}
	sender, m := e.Event.Sender, e.Event.Message
	if larkcore.StringValue(sender.SenderType) == "bot" {
		return nil, nil
	}
	if larkcore.StringValue(sender.SenderType) != "user" || sender.SenderId == nil ||
		larkcore.StringValue(sender.SenderId.OpenId) == "" || protocol.ValidateChatID(larkcore.StringValue(m.ChatId)) != nil {
		return nil, errors.New("feishu: invalid sender or chat")
	}
	msg := store.Intake{
		ChatID: larkcore.StringValue(m.ChatId), MessageID: larkcore.StringValue(m.MessageId),
		ChatType: larkcore.StringValue(m.ChatType), SenderOpenID: larkcore.StringValue(sender.SenderId.OpenId),
		MessageType: larkcore.StringValue(m.MessageType), RawContent: larkcore.StringValue(m.Content),
		ParentID: larkcore.StringValue(m.ParentId), RootID: larkcore.StringValue(m.RootId),
	}
	mentioned := false
	for _, mention := range m.Mentions {
		if mention == nil || mention.Id == nil {
			return nil, errors.New("feishu: invalid mention")
		}
		id := larkcore.StringValue(mention.Id.OpenId)
		mentioned = mentioned || id == r.botOpenID
		msg.Mentions = append(msg.Mentions, store.Mention{
			Key: larkcore.StringValue(mention.Key), OpenID: id, Name: larkcore.StringValue(mention.Name),
		})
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
