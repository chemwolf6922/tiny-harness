//go:build linux

// Package agent runs journal-backed model and tool turns in the harness.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/tools"
)

const instructions = "See /workspace/AGENTS.md for workspace instructions."

type Agent struct {
	sessions *store.Store
	model    string
	client   llm.Client
	tools    *tools.Registry

	mu     sync.Mutex
	queues map[string][]*slot
}

type slot struct {
	ready  chan struct{}
	cancel context.CancelFunc
}

// Turn contains only user input and references to already frozen images.
type Turn struct {
	ChatID    string
	ID        string
	Text      string
	MediaRefs []string
}

// New fixes the model, instructions and tools for the lifetime of the agent.
// Share one agent across all chats in the store.
func New(cfg config.LLM, sessions *store.Store, sandbox tools.Sandbox, logger *slog.Logger) (*Agent, error) {
	registry, err := tools.New(sandbox, sessions)
	if err != nil {
		return nil, err
	}
	client, err := llm.NewOpenAI(cfg, instructions, tools.Definitions(), sessions.ReadMedia, logger)
	if err != nil {
		return nil, err
	}
	return &Agent{
		sessions: sessions, model: cfg.Model, client: client, tools: registry,
		queues: make(map[string][]*slot),
	}, nil
}

// Run queues a turn in arrival order within its chat. It returns only the
// final answer, or any partial text alongside llm.ErrOutputLimit.
func (a *Agent) Run(ctx context.Context, turn Turn) (string, error) {
	if err := protocol.ValidateChatID(turn.ChatID); err != nil {
		return "", err
	}
	if turn.ID == "" || (turn.Text == "" && len(turn.MediaRefs) == 0) {
		return "", errors.New("agent: missing turn ID or user content")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	current := &slot{ready: make(chan struct{}), cancel: cancel}
	a.mu.Lock()
	queue := a.queues[turn.ChatID]
	a.queues[turn.ChatID] = append(queue, current)
	a.mu.Unlock()
	defer a.leave(turn.ChatID, current)

	if len(queue) != 0 {
		select {
		case <-current.ready:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return a.run(ctx, turn)
}

func (a *Agent) leave(chatID string, current *slot) {
	a.mu.Lock()
	defer a.mu.Unlock()
	queue := a.queues[chatID]
	switch {
	case queue[0] != current: // Canceled while waiting.
		i := slices.Index(queue, current)
		a.queues[chatID] = slices.Delete(queue, i, i+1)
	case len(queue) == 1:
		delete(a.queues, chatID)
	default:
		queue[0] = nil
		a.queues[chatID] = queue[1:]
		close(queue[1].ready)
	}
}

// Stop bypasses the queue and cancels only the active turn in this chat.
func (a *Agent) Stop(chatID string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	queue := a.queues[chatID]
	if len(queue) == 0 {
		return false
	}
	queue[0].cancel()
	return true
}

func (a *Agent) run(ctx context.Context, turn Turn) (string, error) {
	var history []store.Message
	err := a.sessions.Replay(turn.ChatID, a.model, func(rec store.Record) error {
		history = append(history, rec.Message)
		return ctx.Err()
	})
	if err != nil {
		return "", err
	}
	// A missing image must not make every subsequent turn unreplayable.
	for _, ref := range turn.MediaRefs {
		if _, err := a.sessions.ReadMedia(ref); err != nil {
			return "", errors.New("agent: cannot read input image")
		}
	}
	user := store.Message{Role: "user", TurnID: turn.ID, Text: turn.Text, MediaRefs: turn.MediaRefs}
	// TODO(M5): Handle local and provider context overflow with compaction so
	// an oversized user message or tool result cannot block later turns on replay.
	req, err := a.client.Prepare(turn.ChatID, append(history, user))
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if _, err := a.sessions.Append(turn.ChatID, user); err != nil {
		return "", err
	}

	for {
		resp, err := a.client.Respond(ctx, req)
		if err != nil && (!errors.Is(err, llm.ErrOutputLimit) || resp == nil || resp.Message.Text == "") {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		step := resp.Message
		if _, saveErr := a.sessions.Append(turn.ChatID, step); saveErr != nil {
			return "", saveErr
		}
		if err != nil || len(step.ToolCalls) == 0 {
			return step.Text, err
		}

		// Commit the whole reply even on cancellation so no call is left open.
		reply, runErr := a.tools.Run(ctx, turn.ChatID, step)
		if len(reply.ToolResults) != 0 {
			if _, err := a.sessions.Append(turn.ChatID, reply); err != nil {
				return "", fmt.Errorf("agent: tools may have run but saving their results failed: %w", err)
			}
		}
		if runErr != nil {
			return "", runErr
		}
		req, err = a.client.Prepare(turn.ChatID, append(req.Messages, step, reply))
		if err != nil {
			return "", err
		}
	}
}
