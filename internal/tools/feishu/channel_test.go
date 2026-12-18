//go:build linux

package feishu

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func fileEvent() string {
	return fmt.Sprintf(`{
	"schema":"2.0",
	"header":{"event_type":"im.message.receive_v1","event_id":"delivery-1","token":"private-token"},
	"event":{
		"sender":{"sender_type":"user","sender_id":{"open_id":"ou_sender"},"tenant_key":"private-tenant"},
		"message":{
			"chat_type":"group","chat_id":"oc_chat","message_id":"om_file","message_type":"file",
			"create_time":"%d",
			"parent_id":"om_parent","root_id":"om_root",
			"content":"{\"file_key\":\"file_1\",\"file_name\":\"report.xlsx\"}",
			"mentions":[{"key":"@_user_1","id":{"open_id":"ou_other"},"name":"bot"}]
		}
	}
}`, time.Now().UnixMilli())
}

func receiver(t *testing.T, dir string, counts MemberCounts) *Receiver {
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
			t.Error("logged private event or lookup data")
		}
	})
	r, err := NewReceiver(s, "ou_bot", counts, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestDropMessagesSentDuringDowntime(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		old := fileEvent()
		time.Sleep(time.Millisecond)
		r := receiver(t, dir, func(context.Context, string) (string, string, error) {
			t.Fatal("looked up membership for a pre-start message")
			return "", "", nil
		})
		for _, event := range []string{old, strings.Replace(old, `"group"`, `"p2p"`, 1)} {
			if start, err := r.Receive(t.Context(), []byte(event)); err != nil || start != nil {
				t.Fatalf("expected ACK without a worker: %+v, %v", start, err)
			}
		}
		if _, err := os.Stat(filepath.Join(dir, "sessions", "oc_chat.jsonl")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("a delayed message entered the journal")
		}
		fresh := strings.Replace(fileEvent(), `"group"`, `"p2p"`, 1)
		if start, err := r.Receive(t.Context(), []byte(fresh)); err != nil || start == nil {
			t.Fatalf("dropped a message at the startup boundary: %+v, %v", start, err)
		}
	})
}

func TestDirectMessageAcknowledgement(t *testing.T) {
	dir := t.TempDir()
	noLookup := func(context.Context, string) (string, string, error) {
		t.Fatal("looked up a direct message")
		return "", "", nil
	}
	r := receiver(t, dir, noLookup)
	direct := strings.Replace(fileEvent(), `"group"`, `"p2p"`, 1)
	want := store.Intake{
		ChatID: "oc_chat", MessageID: "om_file", ChatType: "p2p", SenderOpenID: "ou_sender", MessageType: "file",
		RawContent: `{"file_key":"file_1","file_name":"report.xlsx"}`, ParentID: "om_parent", RootID: "om_root",
		Mentions: []store.Mention{{Key: "@_user_1", OpenID: "ou_other", Name: "bot"}},
	}
	got, err := r.Receive(t.Context(), []byte(direct))
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Fatalf("wrong normalized event: %+v, %v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "sessions", "oc_chat.jsonl"))
	if err != nil || !bytes.HasSuffix(data, []byte("\n")) || bytes.Contains(data, []byte("private-")) {
		t.Fatalf("missing event or persisted envelope credentials: %v", err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Receive(t.Context(), []byte(direct)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("acknowledged without a writable store: %v", err)
	}

	r = receiver(t, dir, noLookup)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || !reflect.DeepEqual(ready, []store.Intake{want}) {
		t.Fatalf("lost acknowledged file: %+v, %v", ready, err)
	}
	retry := strings.Replace(direct, "delivery-1", "delivery-2", 1)
	if got, err := r.Receive(t.Context(), []byte(retry)); err != nil || got != nil {
		t.Fatalf("started a second worker for a retry: %+v, %v", got, err)
	}
	if next, err := r.sessions.Finish("oc_chat", "om_file"); err != nil || next != nil {
		t.Fatalf("deduplication depended on event_id: %+v, %v", next, err)
	}
}

func TestGroupTriggers(t *testing.T) {
	for _, test := range []struct {
		name, users, bots string
		err               error
		mention, want     bool
	}{
		{name: "one human one bot", users: "1", bots: "1", want: true},
		{name: "extra human", users: "2", bots: "1"},
		{name: "extra bot", users: "1", bots: "2"},
		{name: "missing count", users: "1"},
		{name: "malformed count", users: "1.0", bots: "1"},
		{name: "lookup failure", users: "1", bots: "1", err: errors.New("private-upstream")},
		{name: "verified bot mention", mention: true, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			r := receiver(t, dir, func(_ context.Context, chat string) (string, string, error) {
				if chat != "oc_chat" || test.mention {
					t.Fatal("unnecessary or wrong chat lookup")
				}
				return test.users, test.bots, test.err
			})
			body := fileEvent()
			if test.mention {
				body = strings.Replace(body, "ou_other", "ou_bot", 1)
			}
			start, err := r.Receive(t.Context(), []byte(body))
			if err != nil || (start != nil) != test.want {
				t.Fatalf("start=%+v, err=%v", start, err)
			}
			if !test.want {
				_, err := os.Stat(filepath.Join(dir, "sessions", "oc_chat.jsonl"))
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatal("ignored message left a journal")
				}
			}
		})
	}
}

func TestGroupMembershipRefresh(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		var lookups int
		r := receiver(t, dir, func(context.Context, string) (string, string, error) {
			lookups++
			if lookups == 1 {
				return "1", "1", nil
			}
			return "2", "1", nil
		})
		for i, id := range []string{"first", "second"} {
			if i == 1 {
				time.Sleep(5*time.Minute - time.Second)
			}
			body := strings.Replace(fileEvent(), "om_file", id, 1)
			start, err := r.Receive(t.Context(), []byte(body))
			if err != nil || start == nil || lookups != 1 {
				t.Fatalf("did not reuse group lookup: %+v, %v, lookups=%d", start, err, lookups)
			}
			if _, err := r.sessions.Finish("oc_chat", id); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		if start, err := r.Receive(t.Context(), []byte(fileEvent())); err != nil || start != nil || lookups != 2 {
			t.Fatalf("did not recheck larger group after five minutes: %+v, %v", start, err)
		}
	})
}

func TestConcurrentMessagesShareLookupTimeout(t *testing.T) {
	started := make(chan struct{})
	var lookups int
	r := receiver(t, t.TempDir(), func(ctx context.Context, _ string) (string, string, error) {
		lookups++
		if lookups == 1 {
			close(started)
		}
		<-ctx.Done()
		return "", "", ctx.Err()
	})
	before := time.Now()
	first := make(chan error, 1)
	go func() {
		start, err := r.Receive(t.Context(), []byte(fileEvent()))
		if start != nil {
			t.Error("unverified group started a worker")
		}
		first <- err
	}()
	<-started
	second := strings.Replace(fileEvent(), "om_file", "om_second", 1)
	start, err := r.Receive(t.Context(), []byte(second))
	if err := errors.Join(err, <-first); err != nil || start != nil || lookups != 1 || time.Since(before) >= 3*time.Second {
		t.Fatalf("missed ACK deadline or retried in-flight lookup: %+v, %v, lookups=%d", start, err, lookups)
	}
	mention := strings.Replace(fileEvent(), "ou_other", "ou_bot", 1)
	if start, err := r.Receive(t.Context(), []byte(mention)); err != nil || start == nil {
		t.Fatalf("dropped verified mention: %+v, %v", start, err)
	}
}

func TestUnusableEvent(t *testing.T) {
	r := receiver(t, t.TempDir(), func(context.Context, string) (string, string, error) {
		t.Fatal("invalid event reached Get Chat")
		return "", "", nil
	})
	for _, body := range []string{
		`{"private-content":`, strings.Replace(fileEvent(), "oc_chat", "../outside", 1),
		strings.Replace(fileEvent(), "im.message.receive_v1", "other", 1),
		strings.Replace(fileEvent(), "create_time", "missing", 1),
		strings.Replace(fileEvent(), `"create_time":"`, `"create_time":"private-`, 1),
	} {
		if _, err := r.Receive(t.Context(), []byte(body)); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatalf("expected sanitized event rejection: %v", err)
		}
	}
	bot := strings.Replace(fileEvent(), `"sender_type":"user"`, `"sender_type":"bot"`, 1)
	if start, err := r.Receive(t.Context(), []byte(bot)); err != nil || start != nil {
		t.Fatalf("bot message: %+v, %v", start, err)
	}
}
