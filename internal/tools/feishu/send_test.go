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
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/tools"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

var _ tools.Sender = (*Client)(nil)

func messageContent(t *testing.T, data []byte, kind string) string {
	t.Helper()
	var request struct {
		ReplyInThread bool   `json:"reply_in_thread"`
		Type          string `json:"msg_type"`
		Content       string `json:"content"`
	}
	if err := json.Unmarshal(data, &request, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if !request.ReplyInThread || request.Type != kind {
		t.Fatalf("unexpected message: %s", data)
	}
	return request.Content
}

func cardText(t *testing.T, data []byte) string {
	t.Helper()
	var card struct {
		Schema string `json:"schema"`
		Body   struct {
			Elements []struct {
				Tag     string `json:"tag"`
				Content string `json:"content"`
			} `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal([]byte(messageContent(t, data, "interactive")), &card, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if card.Schema != "2.0" || len(card.Body.Elements) != 1 || card.Body.Elements[0].Tag != "markdown" {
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
					req.URL.RequestURI() != "/open-apis/im/v1/messages/om_root/reply" ||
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
			if err := c.SendMessage(t.Context(), "om_root", text); err != nil || calls != 1 {
				t.Fatalf("send: %v, calls=%d", err, calls)
			}
		}
	}
}

func TestSendFile(t *testing.T) {
	for _, test := range []struct {
		name, data, kind, uploadType string
	}{
		{"plot.pdf", "\x89PNG\r\n\x1a\nbinary", "image", "message"},
		{"photo", "\xff\xd8\xffbinary", "image", "message"},
		{"chart.webp", "RIFF....WEBPVP8 binary", "image", "message"},
		{"animation.gif", "GIF89abinary", "image", "message"},
		{"paper.jpg", "%PDF-1.5", "file", "pdf"},
		{"results.XLS", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "file", "xls"},
		{"meeting notes.doc", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "file", "doc"},
		{"slides.ppt", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "file", "ppt"},
		{"clip.mp4", "\x00\x00\x00\x0cftypmp42", "file", "stream"},
		{"clip.xls", "\x00\x00\x00\x0cftypmp42", "file", "stream"},
		{"audio.opus", "OggS\x00", "file", "stream"},
		{"table.csv", "a,b\n1,2\n", "file", "stream"},
		{"not-an-image.png", "PK\x03\x04binary", "file", "stream"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := testClient(t, "lark", nil)
			calls := 0
			content := `{"` + test.kind + `_key":"uploaded"}`
			c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.Method != "POST" || req.URL.Host != "open.larksuite.com" || req.Header.Get("Authorization") != "Bearer private-token" {
					t.Fatal("unexpected Lark upload or send")
				}
				if calls == 1 {
					if req.URL.RequestURI() != "/open-apis/im/v1/"+test.kind+"s" {
						t.Fatalf("wrong upload endpoint: %s", req.URL.Path)
					}
					if err := req.ParseMultipartForm(int64(len(test.data))); err != nil {
						t.Fatal(err)
					}
					defer req.MultipartForm.RemoveAll()
					if req.FormValue(test.kind+"_type") != test.uploadType ||
						test.kind == "file" && req.FormValue("file_name") != test.name {
						t.Fatalf("wrong upload fields: %+v", req.MultipartForm.Value)
					}
					f, _, err := req.FormFile(test.kind)
					if err != nil {
						t.Fatal(err)
					}
					defer f.Close()
					if data, err := io.ReadAll(f); err != nil || string(data) != test.data {
						t.Fatalf("changed upload: %v", err)
					}
					return response(200, strings.NewReader(`{"code":0,"data":`+content+`}`)), nil
				}
				data, err := io.ReadAll(req.Body)
				if err != nil || req.URL.RequestURI() != "/open-apis/im/v1/messages/om_root/reply" ||
					messageContent(t, data, test.kind) != content {
					t.Fatalf("wrong attachment message: %v", err)
				}
				return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"om_sent"}}`)), nil
			})
			filename := "/workspace/shared/" + test.name
			if test.name == "results.XLS" {
				filename += "/."
			}
			err := c.SendFile(t.Context(), "om_root", filename, []byte(test.data))
			if err != nil || calls != 2 {
				t.Fatalf("attachment: %v, calls=%d", err, calls)
			}
		})
	}
}

func TestUploadStopsWithoutSending(t *testing.T) {
	for _, test := range []struct {
		name, endpoint, body, want string
		status                     int
	}{
		{"file rejected", "files", `{"code":234006,"msg":"private-body"}`, "234006", 400},
		{"image rejected", "images", `{"code":234006,"msg":"private-body"}`, "234006", 200},
		{"missing file key", "files", `{"code":0,"data":{}}`, "missing file key", 200},
		{"empty image key", "images", `{"code":0,"data":{"image_key":""}}`, "missing image key", 200},
		{"invalid response", "files", `private-body`, "SDK request failed", 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := []byte("data")
			if test.endpoint == "images" {
				data = []byte("GIF89a")
			}
			if test.name == "image rejected" {
				// Exceed Lark's documented 10 MiB limit; only Lark decides whether to reject it.
				data = append(data, make([]byte, 10<<20)...)
			}
			c := testClient(t, "feishu", nil)
			calls := 0
			c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.URL.Path != "/open-apis/im/v1/"+test.endpoint {
					t.Fatal("sent or rerouted an unsuccessful upload")
				}
				return response(test.status, strings.NewReader(test.body)), nil
			})
			err := c.SendFile(t.Context(), "oc_chat", "file", data)
			if err == nil || !strings.Contains(err.Error(), "upload failed") || !strings.Contains(err.Error(), test.want) ||
				strings.Contains(err.Error(), "private-") || calls != 1 {
				t.Fatalf("upload failure: %v, calls=%d", err, calls)
			}
		})
	}
}

func TestFileDeliveryAfterUpload(t *testing.T) {
	for _, test := range []struct {
		name, body, want string
		status           int
	}{
		{"lost response", "", "delivery unconfirmed", 0},
		{"server error", "private-body", "delivery unconfirmed", 503},
		{"missing ID", `{"code":0,"data":{}}`, "delivery unconfirmed", 200},
		{"HTTP rejection", `{"code":230055,"msg":"private-body"}`, "message rejected", 400},
		{"API rejection", `{"code":230055,"msg":"private-body"}`, "message rejected", 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := testClient(t, "feishu", nil)
			calls := 0
			c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.URL.Path == "/open-apis/im/v1/files" {
					return response(200, strings.NewReader(`{"code":0,"data":{"file_key":"private-key"}}`)), nil
				}
				if test.status == 0 {
					return nil, errors.New("private-transport")
				}
				return response(test.status, strings.NewReader(test.body)), nil
			})
			err := c.SendFile(t.Context(), "oc_chat", "file", []byte("data"))
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "private-") || calls != 2 {
				t.Fatalf("delivery after upload: %v, calls=%d", err, calls)
			}
		})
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

func TestQueuedReplyChecksTokenAfterWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := testClient(t, "feishu", nil)
		var auth, sends int
		client.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == larkcore.TenantAccessTokenInternalUrlPath {
				auth++
				switch auth {
				case 1:
					return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"initial","expire":1}`)), nil
				case 2:
					return response(503, strings.NewReader(`{}`)), nil
				default:
					return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"fresh","expire":7200}`)), nil
				}
			}
			sends++
			if sends > 5 && req.Header.Get("Authorization") != "Bearer fresh" {
				t.Fatal("reused a token that expired in the reply queue")
			}
			return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"sent"}}`)), nil
		})
		batch := func() {
			for range 5 {
				if err := client.SendMessage(t.Context(), "om_root", "reply"); err != nil {
					t.Fatal(err)
				}
			}
		}
		start := time.Now()
		batch()
		if err := client.SendMessage(t.Context(), "om_root", "queued"); err == nil || auth != 2 || sends != 5 {
			t.Fatalf("expired token after queueing: auth=%d sends=%d err=%v", auth, sends, err)
		}
		batch()
		if auth != 3 || sends != 10 || time.Since(start) != time.Second {
			t.Fatalf("token failure consumed reply capacity: auth=%d sends=%d elapsed=%s", auth, sends, time.Since(start))
		}
	})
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

func TestSDKDialRetryOnlyForReads(t *testing.T) {
	client := testClient(t, "feishu", nil)
	var reads, writes int
	client.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			reads++
			if reads == 2 {
				return response(200, strings.NewReader(`{"code":0,"data":{"items":[]}}`)), nil
			}
		} else {
			writes++
		}
		return nil, &net.OpError{Op: "dial", Err: errors.New("private-dial")}
	})
	if _, err := client.messages(t.Context(), "root"); err != nil || reads != 2 {
		t.Fatalf("read after dial failure: %v, calls=%d", err, reads)
	}
	if err := client.SendMessage(t.Context(), "root", "hello"); err == nil || strings.Contains(err.Error(), "private") || writes != 1 {
		t.Fatalf("send after dial failure: %v, calls=%d", err, writes)
	}
}

func TestMessageRequestDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := testClient(t, "feishu", nil)
		stall := roundTrip(func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			if !ok || time.Until(deadline) != 30*time.Second {
				t.Fatalf("%s deadline: got %v, want 30s", req.URL.Path, time.Until(deadline))
			}
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		client.transport = stall
		if err := client.SendFile(t.Context(), "root", "file", nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("token refresh: %v", err)
		}
		client.transport = withTenantToken(stall)
		if _, err := client.messages(t.Context(), "root"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lookup: %v", err)
		}
		if err := client.SendMessage(t.Context(), "root", "hello"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("reply: %v", err)
		}
	})
}

func TestTransferKeepsCallerDeadline(t *testing.T) {
	client := testClient(t, "feishu", nil)
	ctx, cancel := context.WithTimeout(t.Context(), 2*messageRequestTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	client.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/reply") {
			return response(200, strings.NewReader(`{"code":0,"data":{"message_id":"sent"}}`)), nil
		}
		if got, ok := req.Context().Deadline(); !ok || !got.Equal(deadline) {
			t.Errorf("%s transfer changed caller deadline: %v", req.Method, got)
		}
		if req.Method == http.MethodGet {
			return response(200, strings.NewReader("file")), nil
		}
		return response(200, strings.NewReader(`{"code":0,"data":{"file_key":"uploaded"}}`)), nil
	})
	data, err := client.resource(ctx, "root", attachment{kind: "file", key: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.SendFile(ctx, "root", "file", data); err != nil {
		t.Fatal(err)
	}
}

func TestDeliveryCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := testClient(t, "feishu", nil)
		calls := 0
		c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
			calls++
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := c.SendFile(ctx, "oc_chat", "file", []byte("data"))
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "upload failed") || calls != 1 {
			t.Fatalf("stalled upload: %v, calls=%d", err, calls)
		}
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		err = c.SendMessage(ctx, "oc_chat", "hello")
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "delivery unconfirmed") || calls != 2 {
			t.Fatalf("stalled send: %v, calls=%d", err, calls)
		}
	})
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
	if err := c.SendFile(t.Context(), "../private-chat", "file", []byte("data")); err == nil {
		t.Fatal("invalid chat allowed upload")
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
