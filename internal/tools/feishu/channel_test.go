//go:build linux

package feishu

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

const fileEvent = `{
	"schema":"2.0",
	"header":{"event_type":"im.message.receive_v1","event_id":"delivery-1","token":"private-token"},
	"event":{
		"sender":{"sender_type":"user","sender_id":{"open_id":"ou_sender"},"tenant_key":"private-tenant"},
		"message":{
			"chat_type":"p2p","chat_id":"oc_chat","message_id":"om_file","message_type":"file",
			"parent_id":"om_parent","root_id":"om_root",
			"content":"{\"file_key\":\"file_1\",\"file_name\":\"report.xlsx\"}",
			"mentions":[{"key":"@_user_1","id":{"open_id":"ou_other"},"name":"bot"}]
		}
	}
}`

func receiver(t *testing.T, dir string) *Receiver {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
		if strings.Contains(logs.String(), "private-") {
			t.Error("logged private event data")
		}
	})
	api := testClient(t, "feishu", nil)
	api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/reactions") && req.Method == http.MethodPost {
			return response(200, strings.NewReader(`{"code":0,"data":{"reaction_id":"reaction"}}`)), nil
		}
		if strings.HasSuffix(req.URL.Path, "/reactions/reaction") && req.Method == http.MethodDelete {
			return response(200, strings.NewReader(`{"code":0}`)), nil
		}
		t.Errorf("unexpected Feishu request: %s %s", req.Method, req.URL.Path)
		return nil, errors.New("unexpected Feishu request")
	})
	r, err := NewReceiver(s, "ou_bot", api, noUpload, func(context.Context) (*protocol.HealthResponse, error) {
		return &protocol.HealthResponse{OK: true}, nil
	}, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func receive(r *Receiver, ctx context.Context, payload string) (*store.Intake, error) {
	var work *store.Intake
	d := r.Dispatcher(func(msg store.Intake) { work = &msg }, func(error) {})
	_, err := d.Do(ctx, []byte(payload))
	return work, err
}

func TestReceiveIncompleteSDKEvent(t *testing.T) {
	r := receiver(t, t.TempDir())
	for _, payload := range []string{
		`null`,
		`{"schema":"2.0","header":{"event_type":"im.message.receive_v1"}}`,
		strings.Replace(fileEvent, `"sender_id":{"open_id":"ou_sender"}`, `"sender_id":null`, 1),
		strings.Replace(fileEvent, `{"key":"@_user_1","id":{"open_id":"ou_other"},"name":"bot"}`, `null`, 1),
	} {
		if _, err := receive(r, t.Context(), payload); err == nil {
			t.Fatal("accepted incomplete event")
		}
	}
}

func TestDirectMessageAcknowledgement(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	want := store.Intake{
		ThreadRootID: "om_file", MessageID: "om_file", ChatID: "oc_chat", SenderOpenID: "ou_sender", MessageType: "file",
		RawContent: `{"file_key":"file_1","file_name":"report.xlsx"}`, QuoteID: "om_parent",
		Mentions: []store.Mention{{Key: "@_user_1", OpenID: "ou_other", Name: "bot"}},
	}
	got, err := receive(r, t.Context(), fileEvent)
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Fatalf("wrong normalized event: %+v, %v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "sessions", "om_file.jsonl"))
	if err != nil || !bytes.HasSuffix(data, []byte("\n")) || bytes.Contains(data, []byte("private-")) {
		t.Fatalf("missing event or persisted envelope credentials: %v", err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := receive(r, t.Context(), fileEvent); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("acknowledged without a writable store: %v", err)
	}

	r = receiver(t, dir)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || !reflect.DeepEqual(ready, []store.Intake{want}) {
		t.Fatalf("lost acknowledged file: %+v, %v", ready, err)
	}
	retry := strings.Replace(fileEvent, "delivery-1", "delivery-2", 1)
	if got, err := receive(r, t.Context(), retry); err != nil || got != nil {
		t.Fatalf("started a second worker for a retry: %+v, %v", got, err)
	}
	if next, err := r.sessions.Finish("om_file", "om_file"); err != nil || next != nil {
		t.Fatalf("deduplication depended on event_id: %+v, %v", next, err)
	}
}

func TestIgnoreGroups(t *testing.T) {
	r := receiver(t, t.TempDir())
	group := strings.Replace(fileEvent, `"p2p"`, `"group"`, 1)
	for _, body := range []string{group, strings.Replace(group, "ou_other", "ou_bot", 1)} {
		if work, err := receive(r, t.Context(), body); err != nil || work != nil {
			t.Fatalf("group message: %+v, %v", work, err)
		}
	}
	if ready, err := r.sessions.ReadyIntakes(); err != nil || len(ready) != 0 {
		t.Fatalf("queued group messages: %+v, %v", ready, err)
	}
}

func TestUnusableEvent(t *testing.T) {
	r := receiver(t, t.TempDir())
	for _, body := range []string{
		`{"private-content":`, strings.Replace(fileEvent, "oc_chat", "../outside", 1),
		strings.Replace(fileEvent, "im.message.receive_v1", "other", 1),
	} {
		if _, err := receive(r, t.Context(), body); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatalf("expected sanitized event rejection: %v", err)
		}
	}
	bot := strings.Replace(fileEvent, `"sender_type":"user"`, `"sender_type":"bot"`, 1)
	if start, err := receive(r, t.Context(), bot); err != nil || start != nil {
		t.Fatalf("bot message: %+v, %v", start, err)
	}
}
