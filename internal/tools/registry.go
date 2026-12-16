//go:build linux

// Package tools turns a completed assistant step into journal-ready tool results.
package tools

import (
	"context"
	"encoding/json/v2"
	"errors"
	"sync"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type Registry struct {
	sandbox Sandbox
	media   *store.Store
}

func New(sandbox Sandbox, media *store.Store) (*Registry, error) {
	if sandbox == nil || media == nil {
		return nil, errors.New("tools: sandbox and media store are required")
	}
	return &Registry{sandbox: sandbox, media: media}, nil
}

type result struct {
	output   string
	mediaRef string
}

func encode(value any, mediaRef string) result {
	data, err := json.Marshal(value)
	if err != nil {
		return result{output: `{"error":"cannot encode tool result"}`}
	}
	return result{output: string(data), mediaRef: mediaRef}
}

func failure(message string) result {
	return encode(struct {
		Error string `json:"error"`
	}{message}, "")
}

// Run preserves call order regardless of completion order. A valid step always
// returns one result per call; journal the reply even if the context was canceled.
func (r *Registry) Run(ctx context.Context, chatID string, step store.Message) (store.Message, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return store.Message{}, err
	}
	if step.Role != "assistant" || step.TurnID == "" || len(step.ToolCalls) == 0 {
		return store.Message{}, errors.New("tools: expected an assistant step with tool calls")
	}
	seen := make(map[string]bool)
	for _, call := range step.ToolCalls {
		if call.CallID == "" || seen[call.CallID] {
			return store.Message{}, errors.New("tools: missing or duplicate call ID")
		}
		seen[call.CallID] = true
	}

	results := make([]result, len(step.ToolCalls))
	var wg sync.WaitGroup
	// Input, EOF and kill for the same session must not race one another.
	sessions := make(map[string][]func())
	for i, call := range step.ToolCalls {
		sessionID, run := r.prepare(ctx, chatID, call)
		execute := func() {
			if err := ctx.Err(); err != nil {
				results[i] = failure(err.Error())
				return
			}
			results[i] = run()
		}
		if sessionID == "" {
			wg.Go(execute)
		} else {
			sessions[sessionID] = append(sessions[sessionID], execute)
		}
	}
	for _, group := range sessions {
		wg.Go(func() {
			for _, execute := range group {
				execute()
			}
		})
	}
	wg.Wait()

	reply := store.Message{TurnID: step.TurnID, Role: "tool"}
	for i, res := range results {
		reply.ToolResults = append(reply.ToolResults, store.ToolResult{CallID: step.ToolCalls[i].CallID, Output: res.output})
		if res.mediaRef != "" {
			reply.MediaRefs = append(reply.MediaRefs, res.mediaRef)
		}
	}
	return reply, ctx.Err()
}
