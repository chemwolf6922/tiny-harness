//go:build linux

// Package tools turns a completed assistant step into journal-ready tool results.
package tools

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"sync"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type Registry struct {
	sandbox   Sandbox
	sender    Sender
	media     *store.Store
	search    config.Search
	imageGen  config.ImageGen
	transport http.RoundTripper
}

func New(search config.Search, imageGen *config.ImageGen, sandbox Sandbox, sender Sender, media *store.Store) (*Registry, error) {
	if sandbox == nil || sender == nil || media == nil {
		return nil, errors.New("tools: sandbox, sender and media store are required")
	}
	r := &Registry{sandbox: sandbox, sender: sender, media: media, search: search, transport: http.DefaultTransport}
	if imageGen != nil {
		r.imageGen = *imageGen
		if err := r.imageGen.Validate(); err != nil {
			return nil, err
		}
	}
	return r, nil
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

// Run dispatches a step already validated and committed by Store.Append.
// Return one result per call in order, even if the context was canceled.
func (r *Registry) Run(ctx context.Context, chatID string, step store.Message) (store.Message, error) {
	results := make([]result, len(step.ToolCalls))
	var wg sync.WaitGroup
	// Preserve chat delivery order and serialize input, EOF and kill within
	// each shell session. Unrelated calls can still run concurrently.
	groups := make(map[string][]func())
	for i, call := range step.ToolCalls {
		group, run := r.prepare(ctx, chatID, call)
		execute := func() {
			if err := ctx.Err(); err != nil {
				results[i] = failure(err.Error())
				return
			}
			results[i] = run()
		}
		if group == "" {
			wg.Go(execute)
		} else {
			groups[group] = append(groups[group], execute)
		}
	}
	for _, group := range groups {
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
