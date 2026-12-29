//go:build linux

package feishu

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/gorilla/websocket"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

func textEvent(id string) []byte {
	return replyEvent(id, "", "", "")
}

func threadEvent(id, rootID string) []byte {
	return replyEvent(id, "omt_"+rootID, rootID, rootID)
}

func replyEvent(id, threadID, rootID, parentID string) []byte {
	var thread string
	if threadID != "" {
		thread = fmt.Sprintf(`"thread_id":%q,`, threadID)
	}
	if rootID != "" || parentID != "" {
		thread += fmt.Sprintf(`"root_id":%q,"parent_id":%q,`, rootID, parentID)
	}
	return []byte(fmt.Sprintf(`{"schema":"2.0","header":{"event_type":"im.message.receive_v1"},
		"event":{"sender":{"sender_type":"user","sender_id":{"open_id":"user"}},
		"message":{%s"chat_type":"p2p","chat_id":"oc_chat","message_id":%q,"message_type":"text","content":"{\"text\":\"hello\"}"}}}`, thread, id))
}

type reportingRunner struct {
	Runner
	status func(context.Context, string) (string, error)
}

func (r reportingRunner) Status(ctx context.Context, chatID string) (string, error) {
	return r.status(ctx, chatID)
}

func TestStatusAdmissionDeduplicationAndPersistence(t *testing.T) {
	for _, test := range []struct {
		name, text           string
		group, mention       bool
		wantStatus, wantWork int
	}{
		{name: "direct", text: " /status ", wantStatus: 1},
		{name: "mentioned group", text: "@_user_1 /status", group: true, mention: true},
		{name: "unmentioned group", text: "/status", group: true},
		{name: "arguments", text: "/status now", wantWork: 1},
		{name: "embedded", text: "please /status", wantWork: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			r := receiver(t, dir)
			count, work := 0, 0
			dispatch := func() *dispatcher.EventDispatcher {
				return r.dispatcher(func(store.Intake) { work++ }, func(msg store.Intake) {
					if msg.ThreadRootID != "status" || msg.SenderOpenID != "user" {
						t.Fatalf("wrong status recipient: %+v", msg)
					}
					count++
				}, func(error) { t.Fatal("unexpected persistence failure") })
			}
			event := strings.Replace(string(textEvent("status")), "hello", test.text, 1)
			if test.group {
				event = strings.Replace(event, `"p2p"`, `"group"`, 1)
			}
			if test.mention {
				event = strings.Replace(event, `"message_type":"text"`,
					`"mentions":[{"key":"@_user_1","id":{"open_id":"ou_bot"},"name":"bot"}],"message_type":"text"`, 1)
			}
			for range 2 {
				if _, err := dispatch().Do(t.Context(), []byte(event)); err != nil {
					t.Fatal(err)
				}
			}
			if count != test.wantStatus || work != test.wantWork {
				t.Fatalf("status=%d, work=%d", count, work)
			}
			if test.wantStatus != 0 {
				if err := r.sessions.Close(); err != nil {
					t.Fatal(err)
				}
				r = receiver(t, dir)
				if _, err := dispatch().Do(t.Context(), []byte(event)); err != nil {
					t.Fatal(err)
				}
				if count != 1 {
					t.Fatal("replayed status after restart")
				}
			}
		})
	}
	r := receiver(t, t.TempDir())
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	var fatal error
	d := r.dispatcher(func(store.Intake) { t.Fatal("queued status") }, func(store.Intake) { t.Fatal("sent before sync") }, func(err error) { fatal = err })
	_, err := d.Do(t.Context(), []byte(strings.Replace(string(textEvent("status")), "hello", "/status", 1)))
	if !errors.Is(err, errPersistIntake) || !errors.Is(fatal, errPersistIntake) {
		t.Fatalf("status persistence failure: %v, %v", err, fatal)
	}
}

func TestStatusBypassesBusyFIFOAndJoinsShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := receiver(t, t.TempDir())
		enqueueText(t, r, "chat", "first", `{"text":"one"}`)
		enqueueText(t, r, "chat", "second", `{"text":"two"}`)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		turnStarted, statusStarted := make(chan struct{}), make(chan struct{})
		joined := false
		runner := reportingRunner{
			Runner: runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
				if turn.ID != "first" {
					t.Error("status advanced FIFO")
				}
				close(turnStarted)
				<-ctx.Done()
				return "", ctx.Err()
			}),
			status: func(ctx context.Context, chatID string) (string, error) {
				if chatID != "chat" {
					t.Error(chatID)
				}
				close(statusStarted)
				<-ctx.Done()
				joined = true
				return "", ctx.Err()
			},
		}
		err := r.listen(ctx, runner, func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			<-turnStarted
			event := []byte(strings.Replace(string(threadEvent("status", "chat")), "hello", "/status", 1))
			if _, err := d.Do(ctx, event); err != nil {
				t.Fatal(err)
			}
			<-statusStarted
			if _, err := d.Do(ctx, event); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			cancel()
			<-ctx.Done()
			return nil
		})
		if err != nil || !joined {
			t.Fatalf("shutdown: %v, joined=%t", err, joined)
		}
		ready, err := r.sessions.ReadyIntakes()
		if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
			t.Fatalf("status disturbed FIFO: %+v, %v", ready, err)
		}
	})
}

func TestStatusTypedHealthAndOneShotDelivery(t *testing.T) {
	for _, healthFails := range []bool{false, true} {
		for _, sendFails := range []bool{false, true} {
			r := receiver(t, t.TempDir())
			r.health = func(ctx context.Context) (*protocol.HealthResponse, error) {
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > 5*time.Second {
					t.Error("missing health deadline")
				}
				if healthFails {
					return nil, errors.New("private-health-error")
				}
				return &protocol.HealthResponse{OK: true, DiskFreeMB: 123, Version: "private-sandbox-version"}, nil
			}
			sends := 0
			r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				sends++
				deadline, ok := req.Context().Deadline()
				if !ok || time.Until(deadline) > 10*time.Second {
					t.Error("missing delivery deadline")
				}
				body, err := io.ReadAll(req.Body)
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(body), "private-") {
					t.Fatal("exposed untrusted health diagnostics")
				}
				want := "Sandbox disk free MB: 123"
				if healthFails {
					want = "Sandbox health: unavailable"
				}
				if req.URL.Path != "/open-apis/im/v1/messages/chat/reply" || !strings.Contains(cardText(t, body), want) {
					t.Fatalf("status missing %q: %s", want, body)
				}
				if !sendFails {
					return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`)), nil
				}
				return response(403, strings.NewReader(`{"code":999,"msg":"private-upstream-error"}`)), nil
			})
			msg := store.Intake{ThreadRootID: "chat", SenderOpenID: "user"}
			err := r.sendStatus(t.Context(), msg, reportingRunner{status: func(context.Context, string) (string, error) { return "report", nil }})
			if (err != nil) != sendFails || (err != nil && strings.Contains(err.Error(), "private-")) || sends != 1 {
				t.Fatalf("delivery not one-shot/sanitized: %v, sends=%d", err, sends)
			}
		}
	}
}

func TestReplyLimitSharedByRecipientAcrossThreads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := receiver(t, t.TempDir())
		original := r.api.transport
		var sends int
		r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(req.URL.Path, "/reply") {
				return original.RoundTrip(req)
			}
			sends++
			return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`)), nil
		})
		start := time.Now()
		for _, root := range []string{"one", "two", "three", "four", "five"} {
			work := enqueueText(t, r, root, root, `{"text":"hello"}`)
			err := r.Work(t.Context(), *work, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
				return "", r.api.SendMessage(ctx, turn.ChatID, "OK")
			}))
			if err != nil {
				t.Fatal(err)
			}
		}
		runner := reportingRunner{status: func(context.Context, string) (string, error) { return "report", nil }}
		msg := store.Intake{ThreadRootID: "six", SenderOpenID: "user"}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- r.sendStatus(ctx, msg, runner) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || sends != 5 {
			t.Fatalf("sixth reply did not wait for capacity: sends=%d, %v", sends, err)
		}
		other := store.Intake{ThreadRootID: "other", SenderOpenID: "another-user"}
		if err := r.sendStatus(t.Context(), other, runner); err != nil || sends != 6 || time.Since(start) != 0 {
			t.Fatalf("delayed another recipient: sends=%d, %v", sends, err)
		}
		if err := r.sendStatus(t.Context(), msg, runner); err != nil || sends != 7 || time.Since(start) != time.Second {
			t.Fatalf("reply did not resume after one second: sends=%d, %v", sends, err)
		}
	})
}

func TestStatusReplayFailureStopsListener(t *testing.T) {
	r := receiver(t, t.TempDir())
	runner := reportingRunner{
		Runner: runTurn(func(context.Context, agent.Turn) (string, error) {
			t.Fatal("status reached model runner")
			return "", nil
		}),
		status: func(context.Context, string) (string, error) { return "", store.ErrPersistence },
	}
	err := r.listen(t.Context(), runner, func(ctx context.Context, d *dispatcher.EventDispatcher) error {
		event := []byte(strings.Replace(string(textEvent("status")), "hello", "/status", 1))
		if _, err := d.Do(ctx, event); err != nil {
			t.Fatal(err)
		}
		<-ctx.Done()
		return nil
	})
	if !errors.Is(err, store.ErrPersistence) {
		t.Fatalf("status replay failure: %v", err)
	}
}

func TestStopBypassesFIFOAndDeduplicates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := receiver(t, t.TempDir())
		first := enqueueText(t, r, "chat", "first", `{"text":"one"}`)
		enqueueText(t, r, "chat", "second", `{"text":"two"}`)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan string, 2)
		done := make(chan error, 1)
		go func() {
			done <- r.Work(ctx, *first, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
				started <- turn.ID
				<-ctx.Done()
				return "", ctx.Err()
			}))
		}()
		if id := <-started; id != "first" {
			t.Fatal(id)
		}
		stop := strings.Replace(string(threadEvent("stop", "chat")), "hello", " /stop ", 1)
		other := strings.Replace(string(threadEvent("stop-other", "other")), "hello", "/stop", 1)
		if work, err := receive(r, t.Context(), other); err != nil || work != nil {
			t.Fatalf("inactive thread command: %+v, %v", work, err)
		}
		synctest.Wait()
		select {
		case id := <-started:
			t.Fatalf("another thread stopped the first turn: %s", id)
		default:
		}
		if work, err := receive(r, t.Context(), stop); err != nil || work != nil {
			t.Fatalf("stop was queued: %+v, %v", work, err)
		}
		if id := <-started; id != "second" {
			t.Fatalf("stop discarded queued intake: %s", id)
		}
		if work, err := receive(r, t.Context(), stop); err != nil || work != nil {
			t.Fatalf("duplicate stop: %+v, %v", work, err)
		}
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("redelivery stopped the next turn: %v", err)
		default:
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		ready, err := r.sessions.ReadyIntakes()
		if err != nil || len(ready) != 1 || ready[0].MessageID != "second" {
			t.Fatalf("shutdown lost the next intake: %+v, %v", ready, err)
		}
		if _, ok := r.active.Load("chat"); ok {
			t.Fatal("worker retained a stale cancellation")
		}
	})
}

func TestStopAdmissionAndExactText(t *testing.T) {
	for _, test := range []struct {
		name, text string
		group      bool
		mention    bool
		wantStop   bool
		wantWork   bool
	}{
		{name: "thread", text: "/stop", wantStop: true},
		{name: "mentioned group", text: "@_user_1 /stop", group: true, mention: true},
		{name: "unmentioned group", text: "/stop", group: true},
		{name: "arguments", text: "/stop now", wantWork: true},
		{name: "embedded", text: "please /stop", wantWork: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r.active.Store("chat", context.CancelFunc(cancel))
			event := strings.Replace(string(threadEvent("command", "chat")), "hello", test.text, 1)
			if test.group {
				event = strings.Replace(event, `"p2p"`, `"group"`, 1)
			}
			if test.mention {
				event = strings.Replace(event, `"message_type":"text"`,
					`"mentions":[{"key":"@_user_1","id":{"open_id":"ou_bot"},"name":"bot"}],"message_type":"text"`, 1)
			}
			work, err := receive(r, t.Context(), event)
			if err != nil || (work != nil) != test.wantWork || (ctx.Err() != nil) != test.wantStop {
				t.Fatalf("work=%+v, stopped=%v, err=%v", work, ctx.Err(), err)
			}
		})
	}
}

func TestStopTargetSurvivesWorkerHandoff(t *testing.T) {
	r := receiver(t, t.TempDir())
	first := enqueueText(t, r, "chat", "first", `{"text":"one"}`)
	enqueueText(t, r, "chat", "second", `{"text":"two"}`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, finishFirst := make(chan string, 2), make(chan struct{})
	nextContext := make(chan context.Context, 1)
	done := make(chan error, 1)
	go func() {
		done <- r.Work(ctx, *first, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
			started <- turn.ID
			if turn.ID == "first" {
				<-finishFirst
				return "", nil
			}
			nextContext <- ctx
			<-ctx.Done()
			return "", ctx.Err()
		}))
	}()
	<-started
	stop := r.stopTarget("chat")
	if stop == nil {
		t.Fatal("no active stop target")
	}
	if fresh, err := r.sessions.MarkCommand("chat", "stop"); err != nil || !fresh {
		t.Fatalf("command persistence: %v, %v", fresh, err)
	}
	close(finishFirst)
	if id := <-started; id != "second" {
		t.Fatalf("worker did not advance: %s", id)
	}
	next := <-nextContext
	stop()
	if next.Err() != nil {
		t.Fatalf("captured stop canceled the next intake: %v", next.Err())
	}
	idle := r.stopTarget("other")
	other, cancelOther := context.WithCancel(t.Context())
	defer cancelOther()
	r.active.Store("other", context.CancelFunc(cancelOther))
	if idle != nil || other.Err() != nil {
		t.Fatal("idle command acquired a newly started target")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "second" {
		t.Fatalf("handoff lost queued intake: %+v, %v", ready, err)
	}
}

func TestStopPersistenceFailureStopsListener(t *testing.T) {
	r := receiver(t, t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.active.Store("chat", context.CancelFunc(cancel))
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	var failed error
	d := r.Dispatcher(func(store.Intake) { t.Error("queued stop command") }, func(err error) { failed = err })
	_, err := d.Do(t.Context(), []byte(strings.Replace(string(threadEvent("stop", "chat")), "hello", "/stop", 1)))
	if !errors.Is(err, errPersistIntake) || !errors.Is(failed, errPersistIntake) || ctx.Err() != nil {
		t.Fatalf("stop was acknowledged or executed without persistence: %v, %v, %v", err, failed, ctx.Err())
	}
}

func TestStopCancelsAttachmentPreparation(t *testing.T) {
	r := receiver(t, t.TempDir())
	first, err := r.sessions.Enqueue(store.Intake{
		ThreadRootID: "chat", MessageID: "file", ChatID: "oc_chat", SenderOpenID: "user",
		MessageType: "file", RawContent: `{"file_key":"key","file_name":"report.csv"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	enqueueText(t, r, "chat", "second", `{"text":"next"}`)
	preparing := make(chan struct{})
	transport := r.api.transport
	r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Path, "/reactions") {
			return transport.RoundTrip(req)
		}
		if req.URL.Path != "/open-apis/im/v1/messages/file/resources/key" {
			t.Error("unexpected resource request")
		}
		close(preparing)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	done := make(chan error, 1)
	go func() {
		done <- r.Work(t.Context(), *first, runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
			if turn.ID != "second" {
				t.Error("canceled attachment reached the model")
			}
			return "", nil
		}))
	}()
	<-preparing
	stop := strings.Replace(string(threadEvent("stop", "chat")), "hello", "/stop", 1)
	if work, err := receive(r, t.Context(), stop); err != nil || work != nil {
		t.Fatalf("stop during preparation: %+v, %v", work, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if ready, err := r.sessions.ReadyIntakes(); err != nil || len(ready) != 0 {
		t.Fatalf("canceled preparation blocked queued intake: %+v, %v", ready, err)
	}
}

func TestListenRecoversAndJoinsWorkers(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.listen(ctx, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
			if turn.ID != "first" {
				t.Error("ran a second worker for the same thread")
			}
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return "", ctx.Err()
		}), func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			<-started
			for _, id := range []string{"first", "second"} {
				if _, err := d.Do(ctx, threadEvent(id, "chat")); err != nil {
					t.Error(err)
				}
			}
			cancel()
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-canceled
	select {
	case err := <-done:
		t.Fatalf("returned before joining workers: %v", err)
	default:
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "first" {
		t.Fatalf("lost recovered intake: %+v, %v", ready, err)
	}
	var ran []string
	err = r.Work(t.Context(), ready[0], runTurn(func(_ context.Context, turn agent.Turn) (string, error) {
		ran = append(ran, turn.ID)
		return "", nil
	}))
	if err != nil || strings.Join(ran, ",") != "first,second" {
		t.Fatalf("lost or duplicated queued intake: %v, %v", ran, err)
	}
}

func TestListenFatalFailures(t *testing.T) {
	t.Run("intake", func(t *testing.T) {
		dir := t.TempDir()
		r := receiver(t, dir)
		err := r.listen(t.Context(), runTurn(func(context.Context, agent.Turn) (string, error) {
			t.Error("ran a worker without durable intake")
			return "", nil
		}), func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			for _, invalid := range [][]byte{
				[]byte(`{}`),
				textEvent(""),
				textEvent("../invalid"),
				threadEvent("reply", "../invalid"),
				[]byte(strings.Replace(string(textEvent("bad")), `"p2p"`, `"unknown"`, 1)),
				[]byte(strings.Replace(string(textEvent("bad")), `"message_type":"text"`, `"message_type":""`, 1)),
				[]byte(strings.Replace(string(textEvent("bad")), `"content":"{\"text\":\"hello\"}"`, `"content":""`, 1)),
			} {
				if _, err := d.Do(ctx, invalid); err == nil || ctx.Err() != nil {
					t.Error("malformed event was accepted or stopped the listener")
				}
			}
			path := filepath.Join(dir, "sessions", "first.jsonl")
			if err := os.WriteFile(path, []byte("unexpected journal contents"), 0o600); err != nil {
				t.Error(err)
			}
			if _, err := d.Do(ctx, textEvent("first")); !errors.Is(err, errPersistIntake) || ctx.Err() == nil {
				t.Errorf("intake persistence failure did not stop the listener: %v", err)
			}
			return ctx.Err()
		})
		if !errors.Is(err, errPersistIntake) {
			t.Fatalf("lost fatal intake error: %v", err)
		}
	})
	t.Run("worker", func(t *testing.T) {
		r := receiver(t, t.TempDir())
		err := r.listen(t.Context(), runTurn(func(context.Context, agent.Turn) (string, error) {
			return "", r.sessions.Close()
		}), func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			if _, err := d.Do(ctx, textEvent("first")); err != nil {
				t.Error(err)
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("lost fatal worker error: %v", err)
		}
	})
	for _, connectionErr := range []error{nil, errors.New("private-secret signed-url")} {
		t.Run(fmt.Sprint(connectionErr == nil), func(t *testing.T) {
			r := receiver(t, t.TempDir())
			err := r.listen(t.Context(), runTurn(func(context.Context, agent.Turn) (string, error) {
				t.Error("unexpected turn")
				return "", nil
			}), func(context.Context, *dispatcher.EventDispatcher) error { return connectionErr })
			if err == nil || strings.Contains(err.Error(), "private-") {
				t.Fatalf("missing or unsafe connection error: %v", err)
			}
		})
	}
}

func TestStartupRequestTimeouts(t *testing.T) {
	for _, stage := range []string{"identity token headers", "identity bot body", "bootstrap headers", "bootstrap body"} {
		t.Run(stage, func(t *testing.T) {
			r := receiver(t, t.TempDir())
			var client *larkws.Client
			if strings.HasPrefix(stage, "bootstrap") {
				client = r.webSocket(dispatcher.NewEventDispatcher("", ""))
			}
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := time.Now()
				r.api.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
					deadline, ok := req.Context().Deadline()
					if !ok || time.Until(deadline) > 10*time.Second {
						t.Error("startup request has no ten-second deadline")
						cancel()
						return nil, errors.New("missing startup request deadline")
					}
					if stage == "identity bot body" && strings.Contains(req.URL.Path, "tenant_access_token") {
						return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"private-token","expire":7200}`)), nil
					}
					if strings.HasSuffix(stage, "body") {
						reader, writer := io.Pipe()
						context.AfterFunc(req.Context(), func() {
							writer.CloseWithError(req.Context().Err())
							if client != nil {
								cancel()
							}
						})
						return response(200, reader), nil
					}
					<-req.Context().Done()
					if client != nil {
						cancel()
					}
					return nil, req.Context().Err()
				})
				if client == nil {
					if _, err := r.api.BotOpenID(ctx); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("identity timeout: %v", err)
					}
				} else if err := client.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
					t.Fatalf("bootstrap shutdown: %v", err)
				}
				if elapsed := time.Since(started); elapsed != 10*time.Second {
					t.Fatalf("did not preserve SDK's ten-second request budget: %s", elapsed)
				}
			})
		})
	}
}

func TestListenSDKWebSocketAcknowledgesBeforeTurnFinishes(t *testing.T) {
	r := receiver(t, t.TempDir())
	// Allow one SDK bootstrap budget for this local protocol exchange.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := make(chan struct{})
	ack := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, req, nil)
		if err != nil {
			ack <- err
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		defer stop()
		frame := larkws.Frame{Method: int32(larkws.FrameTypeData), Headers: []larkws.Header{
			{Key: larkws.HeaderType, Value: "event"}, {Key: larkws.HeaderMessageID, Value: "delivery"},
			{Key: larkws.HeaderSum, Value: "1"}, {Key: larkws.HeaderSeq, Value: "0"},
		}, Payload: textEvent("live")}
		data, err := frame.Marshal()
		if err == nil {
			err = conn.WriteMessage(websocket.BinaryMessage, data)
		}
		for err == nil {
			_, data, readErr := conn.ReadMessage()
			if readErr != nil {
				err = readErr
				break
			}
			if err = frame.Unmarshal(data); err != nil || frame.Method != int32(larkws.FrameTypeData) {
				continue
			}
			var resp struct {
				Code int `json:"code"`
			}
			if err = json.Unmarshal(frame.Payload, &resp); err == nil && resp.Code != 200 {
				err = fmt.Errorf("ACK code %d", resp.Code)
			}
			break
		}
		ack <- err
		<-ctx.Done()
	}))
	defer server.Close()
	transport := r.api.transport
	r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Path, "/reactions") {
			return transport.RoundTrip(req)
		}
		if req.URL.String() != "https://open.feishu.cn"+larkws.GenEndpointUri {
			t.Errorf("unexpected bootstrap destination: %s", req.URL.Host)
		}
		var credentials struct {
			AppID     string `json:"AppID"`
			AppSecret string `json:"AppSecret"`
		}
		if err := json.UnmarshalRead(req.Body, &credentials); err != nil ||
			credentials.AppID != "test-app" || credentials.AppSecret != "private-secret" {
			t.Error("missing SDK bootstrap credentials")
		}
		return response(200, strings.NewReader(fmt.Sprintf(`{"code":0,"data":{"URL":%q,
			"ClientConfig":{"PingInterval":60,"ReconnectCount":0}}}`,
			"ws"+strings.TrimPrefix(server.URL, "http")+"?device_id=device&service_id=1"))), nil
	})
	done := make(chan struct{})
	var listenErr error
	go func() {
		defer close(done)
		listenErr = r.Listen(ctx, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
			if turn.ID != "live" || turn.Text != "hello" {
				t.Errorf("wrong live turn: %+v", turn)
			}
			close(started)
			<-ctx.Done()
			return "", ctx.Err()
		}))
	}()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case err := <-ack:
		if err != nil {
			t.Fatal(err)
		}
	case <-done:
		t.Fatalf("listener exited before ACK: %v", listenErr)
	case <-ctx.Done():
		t.Fatal("timed out waiting for ACK")
	}
	select {
	case <-started:
	case <-done:
		t.Fatalf("listener exited before starting a worker: %v", listenErr)
	case <-ctx.Done():
		t.Fatal("timed out waiting for a worker")
	}
	cancel()
	<-done
	if listenErr != nil {
		t.Fatal(listenErr)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != "live" {
		t.Fatalf("ACK was not durable: %+v, %v", ready, err)
	}
}

func TestBotOpenID(t *testing.T) {
	for _, domain := range []string{"feishu", "lark"} {
		t.Run(domain, func(t *testing.T) {
			c := testClient(t, domain, func(path string) *http.Response {
				if path != "/open-apis/bot/v3/info" {
					t.Errorf("wrong bot identity endpoint: %s", path)
				}
				return response(200, strings.NewReader(`{"code":0,"bot":{"open_id":"ou_bot"}}`))
			})
			if id, err := c.BotOpenID(t.Context()); err != nil || id != "ou_bot" {
				t.Fatalf("bot identity: %q, %v", id, err)
			}
		})
	}
	for _, raw := range []string{`{"code":99991663,"msg":"private-secret"}`, `{`, `{"code":0}`, `{"code":0,"bot":{"open_id":" "}}`} {
		c := testClient(t, "feishu", func(string) *http.Response {
			return response(200, strings.NewReader(raw))
		})
		id, err := c.BotOpenID(t.Context())
		if err == nil || id != "" || strings.Contains(err.Error(), "private-") {
			t.Fatalf("accepted invalid identity or leaked response: %q, %v", id, err)
		}
		if strings.Contains(raw, "99991663") && c.token.Load() != nil {
			t.Fatal("kept rejected token")
		}
	}
}
