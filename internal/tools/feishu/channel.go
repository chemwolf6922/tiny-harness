//go:build linux

// Package feishu admits Feishu and Lark messages, prepares turns and sends replies.
package feishu

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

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
	active    sync.Map // thread root ID -> context.CancelFunc for the current intake
}

func NewReceiver(sessions *store.Store, botOpenID string, api *Client, upload Upload, health func(context.Context) (*protocol.HealthResponse, error), logger *slog.Logger) (*Receiver, error) {
	if sessions == nil || botOpenID == "" || api == nil || upload == nil || health == nil || logger == nil {
		return nil, errors.New("feishu: missing store, bot identity, client, upload, health or logger")
	}
	return &Receiver{sessions: sessions, botOpenID: botOpenID, api: api, upload: upload, health: health, logger: logger}, nil
}

// Dispatcher is for the SDK's trusted WebSocket connection. start schedules
// a thread worker after durable intake; it must not run the turn inline.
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
	if e.EventV2Base == nil || e.Schema != "2.0" || e.EventV2Base.Header == nil ||
		e.Event == nil || e.Event.Sender == nil || e.Event.Message == nil {
		return nil, errors.New("feishu: invalid receive event")
	}
	sender, m := e.Event.Sender, e.Event.Message
	if larkcore.StringValue(m.ChatType) == "group" || larkcore.StringValue(sender.SenderType) == "bot" {
		return nil, nil
	}
	if larkcore.StringValue(sender.SenderType) != "user" || sender.SenderId == nil ||
		larkcore.StringValue(sender.SenderId.OpenId) == "" || protocol.ValidateChatID(larkcore.StringValue(m.ChatId)) != nil {
		return nil, errors.New("feishu: invalid sender or chat")
	}
	msg := store.Intake{
		ChatID: larkcore.StringValue(m.ChatId), MessageID: larkcore.StringValue(m.MessageId),
		SenderOpenID: larkcore.StringValue(sender.SenderId.OpenId),
		MessageType:  larkcore.StringValue(m.MessageType), RawContent: larkcore.StringValue(m.Content),
	}
	root, parent := larkcore.StringValue(m.RootId), larkcore.StringValue(m.ParentId)
	if larkcore.StringValue(m.ThreadId) == "" {
		msg.ThreadRootID = msg.MessageID
		msg.QuoteID = cmp.Or(parent, root)
	} else {
		msg.ThreadRootID = cmp.Or(root, parent, msg.MessageID)
		if parent != msg.ThreadRootID {
			msg.QuoteID = parent
		}
	}
	if larkcore.StringValue(m.ChatType) != "p2p" || msg.MessageType == "" || msg.RawContent == "" ||
		protocol.ValidateChatID(msg.MessageID) != nil || protocol.ValidateChatID(msg.ThreadRootID) != nil {
		return nil, errors.New("feishu: invalid message")
	}
	for _, mention := range m.Mentions {
		if mention == nil || mention.Id == nil {
			return nil, errors.New("feishu: invalid mention")
		}
		msg.Mentions = append(msg.Mentions, store.Mention{
			Key: larkcore.StringValue(mention.Key), OpenID: larkcore.StringValue(mention.Id.OpenId), Name: larkcore.StringValue(mention.Name),
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if msg.MessageType == "text" {
		body, err := r.parse(msg.MessageType, msg.RawContent, msg.Mentions)
		if err != nil {
			return nil, err
		}
		switch body.text {
		case "/stop":
			stop := r.stopTarget(msg.ThreadRootID)
			return nil, r.commandOnce(msg, func() {
				if stop != nil {
					stop()
				}
				r.logger.InfoContext(ctx, "feishu: stop command", "thread_root_id", msg.ThreadRootID, "stopped", stop != nil)
			})
		case "/status":
			if status == nil {
				return nil, errors.New("feishu: status handler unavailable")
			}
			return nil, r.commandOnce(msg, func() { status(msg.ThreadRootID) })
		}
	}
	work, err := r.sessions.Enqueue(msg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errPersistIntake, err)
	}
	return work, nil
}

func (r *Receiver) commandOnce(msg store.Intake, run func()) error {
	fresh, err := r.sessions.MarkCommand(msg.ThreadRootID, msg.MessageID)
	if err != nil {
		return fmt.Errorf("%w: %w", errPersistIntake, err)
	}
	if fresh {
		run()
	}
	return nil
}

// Capture before syncing the command: a worker handoff during persistence must
// not redirect this command to a later intake.
func (r *Receiver) stopTarget(rootID string) context.CancelFunc {
	if cancel, ok := r.active.Load(rootID); ok {
		return cancel.(context.CancelFunc)
	}
	return nil
}
