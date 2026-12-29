//go:build linux

package feishu

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// Listen resumes saved intake before accepting live events. The SDK joins its
// callbacks before Start returns; join our workers before the caller closes storage.
func (r *Receiver) Listen(ctx context.Context, runner Runner) error {
	return r.listen(ctx, runner, func(ctx context.Context, events *dispatcher.EventDispatcher) error {
		return r.webSocket(events).Start(ctx)
	})
}

func (r *Receiver) webSocket(events *dispatcher.EventDispatcher) *larkws.Client {
	return larkws.NewClient(r.api.credentials.AppID, r.api.credentials.AppSecret,
		larkws.WithDomain(r.api.domain),
		// Preserve the SDK's bootstrap-only HTTP timeout, including body
		// reads, without bounding the long-lived WebSocket connection.
		larkws.WithHttpClient(&http.Client{Transport: sdkHTTP{r.api}, Timeout: sdkRequestTimeout}),
		larkws.WithLogger(sdkLogger{r.logger}),
		larkws.WithLogLevel(larkcore.LogLevelWarn),
		larkws.WithEventHandler(events),
		larkws.WithOnReady(func() { r.logger.Info("feishu connected") }),
	)
}

func (r *Receiver) listen(parent context.Context, runner Runner, connect func(context.Context, *dispatcher.EventDispatcher) error) error {
	if runner == nil {
		return errors.New("feishu: missing agent runner")
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var workers sync.WaitGroup
	start := func(msg store.Intake) {
		workers.Go(func() {
			if err := r.Work(ctx, msg, runner); err != nil {
				cancel(err)
			}
		})
	}
	status := func(msg store.Intake) {
		workers.Go(func() {
			if err := r.sendStatus(ctx, msg, runner); err != nil {
				if errors.Is(err, store.ErrPersistence) {
					cancel(err)
				}
				r.logger.ErrorContext(ctx, "feishu: status failed", "thread_root_id", msg.ThreadRootID, "error", err)
			}
		})
	}
	for _, msg := range ready {
		start(msg)
	}
	if ctx.Err() == nil {
		// SDK errors can contain credential-bearing URLs or upstream bodies.
		// Keep them out of startup errors as well as the SDK logger.
		if err := connect(ctx, r.dispatcher(start, status, cancel)); err != nil {
			cancel(errors.New("feishu: websocket connection failed"))
		} else {
			cancel(errors.New("feishu: websocket connection ended"))
		}
	}
	workers.Wait()
	if parent.Err() != nil {
		return nil
	}
	return context.Cause(ctx)
}
