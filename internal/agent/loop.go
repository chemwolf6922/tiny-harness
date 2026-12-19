//go:build linux

// Package agent runs journal-backed model and tool turns in the harness.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/tools"
)

const instructions = "See /workspace/AGENTS.md for workspace instructions."

type Agent struct {
	sessions *store.Store
	client   llm.Client
	tools    *tools.Registry
	status   func([]store.Message) (string, error)

	active sync.Map // chat ID -> context.CancelFunc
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
func New(cfg config.Config, sessions *store.Store, sandbox tools.Sandbox, sender tools.Sender, logger *slog.Logger) (*Agent, error) {
	registry, err := tools.New(cfg.Search, sandbox, sender, sessions)
	if err != nil {
		return nil, err
	}
	client, err := llm.NewOpenAI(cfg.LLM, instructions, tools.Definitions(cfg.Search), sessions.ReadMedia, logger)
	if err != nil {
		return nil, err
	}
	return &Agent{sessions: sessions, client: client, tools: registry, status: client.Status}, nil
}

// Status reads only saved messages; it never calls the model or replays tools.
func (a *Agent) Status(ctx context.Context, chatID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var history []store.Message
	err := a.sessions.Replay(chatID, func(rec store.Record) error {
		history = append(history, rec.Message)
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("%w: status replay: %w", store.ErrPersistence, err)
	}
	text, err := a.status(history)
	if err != nil {
		return "", err
	}
	_, active := a.active.Load(chatID)
	return fmt.Sprintf("Chat/session: %s\nAgent turn active: %t\n%s", chatID, active, text), nil
}

// Run is called by the one worker selected by Store.Enqueue or ReadyIntakes.
// A recovered turn resumes from saved messages, never by rerunning saved calls.
func (a *Agent) Run(ctx context.Context, turn Turn) (string, error) {
	if turn.ID == "" || (turn.Text == "" && len(turn.MediaRefs) == 0) {
		return "", errors.New("agent: missing turn ID or user content")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, busy := a.active.LoadOrStore(turn.ChatID, cancel); busy {
		return "", errors.New("agent: chat already has an active turn")
	}
	defer a.active.Delete(turn.ChatID)

	var history []store.Message
	resuming := false
	err := a.sessions.Replay(turn.ChatID, func(rec store.Record) error {
		history = append(history, rec.Message)
		if rec.TurnID == turn.ID && rec.Role == "user" {
			resuming = true
		}
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("%w: replay: %w", store.ErrPersistence, err)
	}
	if resuming {
		last := history[len(history)-1]
		if last.TurnID != turn.ID {
			return "", errors.New("agent: cannot resume a turn behind later history")
		}
		if last.Role == "assistant" && len(last.ToolCalls) == 0 {
			return last.Text, nil
		}
	} else {
		history = append(history, store.Message{Role: "user", TurnID: turn.ID, Text: turn.Text, MediaRefs: turn.MediaRefs})
	}
	// TODO(M5): Handle local and provider context overflow with compaction so
	// an oversized user message or tool result cannot block later turns on replay.
	req, err := a.client.Prepare(turn.ChatID, history)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !resuming {
		if _, err := a.sessions.Append(turn.ChatID, history[len(history)-1]); err != nil {
			return "", fmt.Errorf("%w: %w", store.ErrPersistence, err)
		}
	}

	for {
		step, err := a.client.Respond(ctx, req)
		if err != nil && (!errors.Is(err, llm.ErrOutputLimit) || step == nil || step.Text == "") {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if _, saveErr := a.sessions.Append(turn.ChatID, *step); saveErr != nil {
			return "", fmt.Errorf("%w: %w", store.ErrPersistence, saveErr)
		}
		if err != nil || len(step.ToolCalls) == 0 {
			return step.Text, err
		}

		// Commit the whole reply even on cancellation so no call is left open.
		reply, runErr := a.tools.Run(ctx, turn.ChatID, *step)
		if _, err := a.sessions.Append(turn.ChatID, reply); err != nil {
			return "", fmt.Errorf("%w: tools may have run but saving their results failed: %w", store.ErrPersistence, err)
		}
		if runErr != nil {
			return "", runErr
		}
		history = append(history, *step, reply)
		req, err = a.client.Prepare(turn.ChatID, history)
		if err != nil {
			return "", err
		}
	}
}

// Stop leaves queued intake untouched.
func (a *Agent) Stop(chatID string) bool {
	cancel, ok := a.active.Load(chatID)
	if ok {
		cancel.(context.CancelFunc)()
	}
	return ok
}
