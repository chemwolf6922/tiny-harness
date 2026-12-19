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
	"github.com/gorilla/websocket"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

func textEvent(id string) []byte {
	return []byte(fmt.Sprintf(`{"schema":"2.0","header":{"event_type":"im.message.receive_v1"},
		"event":{"sender":{"sender_type":"user","sender_id":{"open_id":"user"}},
		"message":{"chat_type":"p2p","chat_id":"chat","message_id":%q,"message_type":"text","content":"{\"text\":\"hello\"}"}}}`, id))
}

func TestListenRecoversAndJoinsWorkers(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir, noLookup)
	enqueueText(t, r, "chat", "first", `{"text":"hello"}`)
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir, noLookup)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.listen(ctx, runTurn(func(ctx context.Context, turn agent.Turn) (string, error) {
			if turn.ID != "first" {
				t.Error("ran a second worker for the same chat")
			}
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return "", ctx.Err()
		}), func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			<-started
			for _, id := range []string{"first", "second"} {
				if _, err := d.Do(ctx, textEvent(id)); err != nil {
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
		r := receiver(t, dir, noLookup)
		err := r.listen(t.Context(), runTurn(func(context.Context, agent.Turn) (string, error) {
			t.Error("ran a worker without durable intake")
			return "", nil
		}), func(ctx context.Context, d *dispatcher.EventDispatcher) error {
			for _, invalid := range [][]byte{
				[]byte(`{}`),
				textEvent(""),
				[]byte(strings.Replace(string(textEvent("bad")), `"p2p"`, `"unknown"`, 1)),
				[]byte(strings.Replace(string(textEvent("bad")), `"message_type":"text"`, `"message_type":""`, 1)),
				[]byte(strings.Replace(string(textEvent("bad")), `"content":"{\"text\":\"hello\"}"`, `"content":""`, 1)),
			} {
				if _, err := d.Do(ctx, invalid); err == nil || ctx.Err() != nil {
					t.Error("malformed event was accepted or stopped the listener")
				}
			}
			path := filepath.Join(dir, "sessions", "chat.jsonl")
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
		r := receiver(t, t.TempDir(), noLookup)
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
			r := receiver(t, t.TempDir(), noLookup)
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
			check := func(t *testing.T) {
				r := receiver(t, t.TempDir(), noLookup)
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
							if strings.HasPrefix(stage, "bootstrap") {
								cancel()
							}
						})
						return response(200, reader), nil
					}
					<-req.Context().Done()
					if strings.HasPrefix(stage, "bootstrap") {
						cancel()
					}
					return nil, req.Context().Err()
				})
				if strings.HasPrefix(stage, "identity") {
					if _, err := r.api.BotOpenID(ctx); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("identity timeout: %v", err)
					}
				} else {
					if err := r.Listen(ctx, runTurn(func(context.Context, agent.Turn) (string, error) {
						t.Error("unexpected turn")
						return "", nil
					})); err != nil {
						t.Fatalf("bootstrap shutdown: %v", err)
					}
				}
				if elapsed := time.Since(started); strings.HasPrefix(stage, "identity") && elapsed != 10*time.Second {
					t.Fatalf("did not preserve SDK's ten-second request budget: %s", elapsed)
				}
			}
			if strings.HasPrefix(stage, "identity") {
				synctest.Test(t, check)
			} else {
				check(t)
			}
		})
	}
}

func TestListenSDKWebSocketAcknowledgesBeforeTurnFinishes(t *testing.T) {
	r := receiver(t, t.TempDir(), noLookup)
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
	r.api.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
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
