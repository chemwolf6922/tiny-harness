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
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/tools"
)

type Agent struct {
	sessions *store.Store
	client   *llm.OpenAI
	tools    *tools.Registry

	active sync.Map // thread root ID -> context.CancelFunc
}

// Turn contains only user input and references to already frozen images.
type Turn struct {
	ChatID    string
	ID        string
	Text      string
	MediaRefs []string
}

// New fixes the model, instructions and tools for the lifetime of the agent.
// Share one agent across all threads in the store.
func New(cfg config.Config, sessions *store.Store, sandbox tools.Sandbox, sender tools.Sender, logger *slog.Logger) (*Agent, error) {
	registry, err := tools.New(cfg.Search, cfg.ImageGen, sandbox, sender, sessions)
	if err != nil {
		return nil, err
	}
	instructions := "See /workspace/AGENTS.md for workspace instructions."
	if extra := cfg.LLM.AdditionalInstructions; extra != "" {
		instructions += "\n\n" + extra
	}
	client, err := llm.NewOpenAI(cfg.LLM, instructions, registry.Definitions(), sessions.ReadMedia, logger)
	if err != nil {
		return nil, err
	}
	return &Agent{sessions: sessions, client: client, tools: registry}, nil
}

// Status reads only saved messages; it never calls the model or replays tools.
func (a *Agent) Status(ctx context.Context, chatID string) (string, error) {
	history, err := a.sessions.History(ctx, chatID)
	if err != nil {
		return "", err
	}
	text, err := a.client.Status(history)
	if err != nil {
		return "", err
	}
	_, active := a.active.Load(chatID)
	return fmt.Sprintf("Thread root: %s\nAgent turn active: %t\n%s", chatID, active, text), nil
}

func (a *Agent) begin(ctx context.Context, chatID string) (context.Context, func(), error) {
	ctx, cancel := context.WithCancel(ctx)
	if _, busy := a.active.LoadOrStore(chatID, cancel); busy {
		cancel()
		return nil, nil, errors.New("agent: thread already has an active turn")
	}
	return ctx, func() {
		a.active.Delete(chatID)
		cancel()
	}, nil
}

func (a *Agent) Run(ctx context.Context, turn Turn) (string, error) {
	return a.RunQueued(ctx, turn.ChatID, turn.ID, func(context.Context) (Turn, error) { return turn, nil })
}

// A recovered turn resumes from saved messages, never by rerunning saved calls.
func (a *Agent) RunQueued(ctx context.Context, chatID, turnID string, prepare func(context.Context) (Turn, error)) (string, error) {
	if turnID == "" {
		return "", errors.New("agent: missing turn ID")
	}
	ctx, finish, err := a.begin(ctx, chatID)
	if err != nil {
		return "", err
	}
	defer finish()

	history, err := a.sessions.History(ctx, chatID)
	if err != nil {
		return "", err
	}
	resuming := slices.ContainsFunc(history.Active, func(msg store.Message) bool {
		return msg.TurnID == turnID && msg.Role == "user"
	})
	if resuming {
		last := history.Active[len(history.Active)-1]
		if last.TurnID != turnID {
			return "", errors.New("agent: cannot resume a turn behind later history")
		}
		if last.CompletesTurn() {
			return last.Text, nil
		}
	} else {
		turn, err := prepare(ctx)
		if err != nil {
			return "", err
		}
		if turn.Text == "" && len(turn.MediaRefs) == 0 {
			return "", errors.New("agent: missing user content")
		}
		history.Active = append(history.Active, store.Message{Role: "user", TurnID: turnID, Text: turn.Text, MediaRefs: turn.MediaRefs})
	}
	req, err := a.prepare(ctx, chatID, &history)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !resuming {
		msg := history.Active[len(history.Active)-1]
		if _, err := a.sessions.Append(chatID, msg); err != nil {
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
		if _, saveErr := a.sessions.Append(chatID, *step); saveErr != nil {
			return "", fmt.Errorf("%w: %w", store.ErrPersistence, saveErr)
		}
		if err != nil || len(step.ToolCalls) == 0 {
			return step.Text, err
		}

		// Commit the whole reply even on cancellation so no call is left open.
		reply, runErr := a.tools.Run(ctx, chatID, *step)
		if _, err := a.sessions.Append(chatID, reply); err != nil {
			return "", fmt.Errorf("%w: tools may have run but saving their results failed: %w", store.ErrPersistence, err)
		}
		if runErr != nil {
			return "", runErr
		}
		history.Active = append(history.Active, *step, reply)
		req, err = a.prepare(ctx, chatID, &history)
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
