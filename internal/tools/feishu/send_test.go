//go:build linux

package feishu

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

func cardText(t *testing.T, data []byte) string {
	t.Helper()
	var request struct {
		ReceiveID string `json:"receive_id"`
		Type      string `json:"msg_type"`
		Content   string `json:"content"`
	}
	if err := json.Unmarshal(data, &request, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	var card struct {
		Schema string `json:"schema"`
		Body   struct {
			Elements []struct {
				Tag     string `json:"tag"`
				Content string `json:"content"`
			} `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal([]byte(request.Content), &card, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if request.ReceiveID != "oc_chat" || request.Type != "interactive" || card.Schema != "2.0" ||
		len(card.Body.Elements) != 1 || card.Body.Elements[0].Tag != "markdown" {
		t.Fatalf("unexpected message: %s", data)
	}
	return card.Body.Elements[0].Content
}

func TestSendMessage(t *testing.T) {
	for _, domain := range []string{"feishu", "lark"} {
		for _, text := range []string{
			"# Result\n\n[Source](https://example.org)\n\"quoted\" \\ 中文",
			strings.Repeat("```go\n\"中文\"\\\n```\n", 20000),
			"",
		} {
			c := testClient(t, domain, nil)
			calls := 0
			c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				calls++
				host := "open.feishu.cn"
				if domain == "lark" {
					host = "open.larksuite.com"
				}
				if req.Method != "POST" || req.URL.Scheme != "https" || req.URL.Host != host ||
					req.URL.RequestURI() != "/open-apis/im/v1/messages?receive_id_type=chat_id" ||
					req.Header.Get("Authorization") != "Bearer private-token" ||
					!strings.HasPrefix(req.Header.Get("Content-Type"), "application/json") {
					t.Fatal("unexpected SDK send request")
				}
				data, err := io.ReadAll(req.Body)
				if err != nil || cardText(t, data) != text {
					t.Fatalf("message changed: %v", err)
				}
				return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`)), nil
			})
			if err := c.SendMessage(t.Context(), "oc_chat", text); err != nil || calls != 1 {
				t.Fatalf("send: %v, calls=%d", err, calls)
			}
		}
	}
}

func TestSDKTenantTokenReusedUntilRejection(t *testing.T) {
	c := testClient(t, "lark", nil)
	var auth, sends int
	c.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPost || req.URL.Host != "open.larksuite.com" {
			t.Fatal("wrong Lark API region")
		}
		if req.URL.Path == larkcore.TenantAccessTokenInternalUrlPath {
			auth++
			var body larkcore.SelfBuiltTenantAccessTokenReq
			if json.UnmarshalRead(req.Body, &body) != nil || body.AppID == "" || body.AppSecret != "private-secret" {
				t.Fatal("missing tenant credentials")
			}
			if auth == 1 {
				return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"private-token","expire":7200}`)), nil
			}
			return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"private-fresh","expire":7200}`)), nil
		}
		sends++
		want := "Bearer private-token"
		if sends == 3 {
			want = "Bearer private-fresh"
		}
		if req.Header.Get("Authorization") != want {
			t.Fatal("did not use the SDK token")
		}
		if sends == 2 {
			return response(200, strings.NewReader(`{"code":99991663}`)), nil
		}
		return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`)), nil
	})
	if err := c.SendMessage(t.Context(), "oc_chat", "first"); err != nil {
		t.Fatal(err)
	}
	if err := c.SendMessage(t.Context(), "oc_chat", "second"); err == nil || auth != 1 || sends != 2 {
		t.Fatalf("expected one failed send with cached token: %v, token requests=%d sends=%d", err, auth, sends)
	}
	if err := c.SendMessage(t.Context(), "oc_chat", "third"); err != nil || auth != 2 || sends != 3 {
		t.Fatalf("next independent send did not refresh: %v, token requests=%d sends=%d", err, auth, sends)
	}
}

func TestConcurrentTokenMissAndRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := testClient(t, "feishu", nil)
		var auth, sends atomic.Int32
		release, reject := make(chan struct{}), make(chan struct{})
		c.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == larkcore.TenantAccessTokenInternalUrlPath {
				auth.Add(1)
				<-release
				return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"shared","expire":7200}`)), nil
			}
			if sends.Add(1) == 1 {
				<-reject
				return response(200, strings.NewReader(`{"code":99991663}`)), nil
			}
			return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"sent"}}`)), nil
		})
		results := make(chan error, 2)
		for _, chat := range []string{"one", "two"} {
			go func() { results <- c.SendMessage(t.Context(), chat, "hello") }()
		}
		synctest.Wait()
		close(release)
		synctest.Wait()
		close(reject)
		if err := <-results; err != nil {
			t.Fatal(err)
		}
		if err := <-results; err == nil || auth.Load() != 1 || sends.Load() != 2 {
			t.Fatalf("independent sends: %v, auth=%d sends=%d", err, auth.Load(), sends.Load())
		}
		if err := c.SendMessage(t.Context(), "three", "next"); err != nil || auth.Load() != 2 || sends.Load() != 3 {
			t.Fatalf("rejected credential not invalidated: %v, auth=%d sends=%d", err, auth.Load(), sends.Load())
		}
	})
}

func TestSendStopsWithoutRetry(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		err    error
		want   string
	}{
		{"oversized message", 400, `{"code":230025,"msg":"private-body"}`, nil, "230025"},
		{"rate limit", 429, `{"code":230020,"msg":"private-body"}`, nil, "429"},
		{"server failure", 503, "private-body", nil, "503"},
		{"provider failure", 200, `{"code":230099,"msg":"private-body"}`, nil, "230099"},
		{"expired token", 200, `{"code":99991663,"msg":"private-body"}`, nil, "99991663"},
		{"redirect", 302, "private-body", nil, "302"},
		{"invalid response", 200, "private-body", nil, "SDK request failed"},
		{"missing status", 200, `{}`, nil, "invalid send response"},
		{"truncated response", 200, `{"code":0`, nil, "SDK request failed"},
		{"trailing data", 200, `{"code":0} private-body`, nil, "SDK request failed"},
		{"transport failure", 0, "", errors.New("private-transport"), "SDK request failed"},
		{"dial failure", 0, "", &url.Error{Op: "Post", URL: "https://private-url",
			Err: &net.OpError{Op: "dial", Err: errors.New("private-dial")}}, "SDK request failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := testClient(t, "feishu", nil)
			calls := 0
			c.transport = withTenantToken(func(*http.Request) (*http.Response, error) {
				calls++
				if test.err != nil {
					return nil, test.err
				}
				resp := response(test.status, strings.NewReader(test.body))
				resp.Header.Set("Location", "https://example.org/private-location")
				return resp, nil
			})
			err := c.SendMessage(t.Context(), "oc_chat", strings.Repeat("x", 200000))
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "private-") || calls != 1 {
				t.Fatalf("expected one-shot failure: %v, calls=%d", err, calls)
			}
		})
	}
}

func TestSendReadFailure(t *testing.T) {
	c := testClient(t, "feishu", nil)
	calls := 0
	c.transport = withTenantToken(func(*http.Request) (*http.Response, error) {
		calls++
		return response(200, io.MultiReader(strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`),
			iotest.ErrReader(errors.New("private-read-error")))), nil
	})
	err := c.SendMessage(t.Context(), "oc_chat", "Hello")
	if err == nil || strings.Contains(err.Error(), "private-") || calls != 1 {
		t.Fatalf("read failure: %v, calls=%d", err, calls)
	}
}

func TestSendValidationAndCancellation(t *testing.T) {
	c := testClient(t, "feishu", nil)
	c.transport = roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("unexpected send")
		return nil, nil
	})
	if err := c.SendMessage(t.Context(), "../private-chat", "Hello"); err == nil {
		t.Fatal("expected invalid local chat identity")
	}
	for _, body := range []string{`{"code":230099,"msg":"private-token-error"}`, `{"code":0}`} {
		c.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path != larkcore.TenantAccessTokenInternalUrlPath {
				t.Fatal("sent message after failed token request")
			}
			return response(200, strings.NewReader(body)), nil
		})
		if err := c.SendMessage(t.Context(), "oc_chat", "Hello"); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatalf("token failure: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.SendMessage(ctx, "oc_chat", "Hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation: %v", err)
	}
	c = testClient(t, "lark", nil)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		calls++
		cancel()
		return nil, req.Context().Err()
	})
	err := c.SendMessage(ctx, "oc_chat", "Hello")
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("canceled send: %v, calls=%d", err, calls)
	}
}

func TestSDKLoggingDoesNotExposeDiagnostics(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	_, err := NewClient(config.Feishu{AppID: "test-app", AppSecret: "private-secret", Domain: "feishu"}, logger)
	if err != nil {
		t.Fatal(err)
	}
	safe := sdkLogger{logger}
	safe.Debug(t.Context(), "private-header")
	safe.Info(t.Context(), "private-body")
	safe.Warn(t.Context(), "private-key")
	safe.Error(t.Context(), errors.New("private-transport"))
	if strings.Contains(logs.String(), "private-") || !strings.Contains(logs.String(), "SDK error") {
		t.Fatalf("unsafe or missing SDK logs: %s", logs.String())
	}
}
