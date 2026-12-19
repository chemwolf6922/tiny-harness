//go:build linux

// Package feishu admits Feishu and Lark messages, prepares turns and sends replies.
package feishu

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type Receiver struct {
	sessions  *store.Store
	botOpenID string
	api       *Client
	upload    Upload
	logger    *slog.Logger
	health    func(context.Context) (*protocol.HealthResponse, error)
	groups    sync.Map // chat ID -> *group
	active    sync.Map // chat ID -> context.CancelFunc for the current intake
}

type group struct {
	mu      sync.Mutex
	pair    bool
	expires time.Time
}

func NewReceiver(sessions *store.Store, botOpenID string, api *Client, upload Upload, health func(context.Context) (*protocol.HealthResponse, error), logger *slog.Logger) (*Receiver, error) {
	if sessions == nil || botOpenID == "" || api == nil || upload == nil || health == nil || logger == nil {
		return nil, errors.New("feishu: missing store, bot identity, client, upload, health or logger")
	}
	return &Receiver{sessions: sessions, botOpenID: botOpenID, api: api, upload: upload, health: health, logger: logger}, nil
}

// Dispatcher is for the SDK's trusted WebSocket connection. start schedules
// a chat worker after durable intake; it must not run the turn inline.
// fail stops the listener on persistence failure, not on malformed events.
func (r *Receiver) Dispatcher(start func(store.Intake), fail func(error)) *dispatcher.EventDispatcher {
	return r.dispatcher(start, nil, fail)
}

func (r *Receiver) dispatcher(start func(store.Intake), status func(string), fail func(error)) *dispatcher.EventDispatcher {
	d := dispatcher.NewEventDispatcher("", "")
	d.InitConfig(larkevent.WithLogger(sdkLogger{r.logger}))
	return d.OnP2MessageReceiveV1(func(ctx context.Context, event *larkim.P2MessageReceiveV1) error {
		work, err := r.receive(ctx, event, status)
		if errors.Is(err, errPersistIntake) {
			fail(err)
		}
		if work != nil {
			start(*work)
		}
		return err
	})
}

var errPersistIntake = errors.New("feishu: cannot persist intake")

func (r *Receiver) receive(ctx context.Context, e *larkim.P2MessageReceiveV1, status func(string)) (*store.Intake, error) {
	received := time.Now()
	if e.EventV2Base == nil || e.Schema != "2.0" || e.EventV2Base.Header == nil ||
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
	if msg.MessageID == "" || msg.MessageType == "" || msg.RawContent == "" ||
		(msg.ChatType != "p2p" && msg.ChatType != "group") {
		return nil, errors.New("feishu: invalid message")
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
	if msg.MessageType == "text" {
		body, err := r.parse(msg.MessageType, msg.RawContent, msg.Mentions)
		if err != nil {
			return nil, err
		}
		if body.text == "/stop" {
			stop := r.stopTarget(msg.ChatID)
			fresh, err := r.sessions.MarkCommand(msg.ChatID, msg.MessageID)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", errPersistIntake, err)
			}
			if fresh {
				if stop != nil {
					stop()
				}
				r.logger.InfoContext(ctx, "feishu: stop command", "chat_id", msg.ChatID, "stopped", stop != nil)
			}
			return nil, nil
		}
		if body.text == "/status" {
			if status == nil {
				return nil, errors.New("feishu: status handler unavailable")
			}
			fresh, err := r.sessions.MarkCommand(msg.ChatID, msg.MessageID)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", errPersistIntake, err)
			}
			if fresh {
				status(msg.ChatID)
			}
			return nil, nil
		}
	}
	work, err := r.sessions.Enqueue(msg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errPersistIntake, err)
	}
	return work, nil
}

// Capture before syncing the command: a worker handoff during persistence must
// not redirect this command to a later intake.
func (r *Receiver) stopTarget(chatID string) context.CancelFunc {
	if cancel, ok := r.active.Load(chatID); ok {
		return cancel.(context.CancelFunc)
	}
	return nil
}

func (r *Receiver) isPair(ctx context.Context, chatID string, g *group, received time.Time) bool {
	if received.Before(g.expires) {
		return g.pair
	}
	// Feishu expects an ACK within three seconds. Leave the last second
	// for syncing the journal and sending the acknowledgement.
	lookup, cancel := context.WithDeadline(ctx, received.Add(2*time.Second))
	defer cancel()
	users, bots, err := r.api.memberCounts(lookup, chatID)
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
