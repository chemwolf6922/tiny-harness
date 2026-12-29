//go:build linux

package feishu

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/chemwolf6922/tiny-harness/internal/agent"
	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandbox"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

type roundTrip func(*http.Request) (*http.Response, error)

func TestSnapshotFailureLeavesIntakePending(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	_, r.upload = inbox(t, "om_image")
	var source bytes.Buffer
	if err := jpeg.Encode(&source, image.NewGray(image.Rect(0, 0, 2, 2)), nil); err != nil {
		t.Fatal(err)
	}
	reactions := r.api.transport
	r.api = testClient(t, "feishu", func(string) *http.Response {
		return response(200, bytes.NewReader(source.Bytes()))
	})
	resources := r.api.transport
	r.api.transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		if strings.Contains(req.URL.Path, "/reactions") {
			return reactions.RoundTrip(req)
		}
		return resources.RoundTrip(req)
	})
	stage := filepath.Join(dir, "media", ".freeze.tmp")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	first, err := r.sessions.Enqueue(store.Intake{
		ThreadRootID: "om_image", MessageID: "om_image", ChatID: "oc_chat", SenderOpenID: "user",
		MessageType: "image", RawContent: `{"image_key":"img_1"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = r.Work(t.Context(), *first, runTurn(func(context.Context, agent.Turn) (string, error) {
		t.Error("ran the agent without a durable snapshot")
		return "", nil
	}))
	if !errors.Is(err, store.ErrPersistence) {
		t.Fatalf("lost local snapshot error: %v", err)
	}
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 || ready[0].MessageID != first.MessageID {
		t.Fatalf("completed intake after failed snapshot: %+v, %v", ready, err)
	}
}

func (f roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func withTenantToken(next roundTrip) roundTrip {
	return func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == larkcore.TenantAccessTokenInternalUrlPath {
			return response(200, strings.NewReader(`{"code":0,"tenant_access_token":"private-token","expire":7200}`)), nil
		}
		return next(req)
	}
}

func testClient(t *testing.T, domain string, get func(string) *http.Response) *Client {
	t.Helper()
	c, err := NewClient(config.Feishu{AppID: "test-app", AppSecret: "private-secret", Domain: domain},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	c.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
		host := "open.feishu.cn"
		if domain == "lark" {
			host = "open.larksuite.com"
		}
		if req.URL.Scheme != "https" || req.URL.Host != host || req.Method != "GET" ||
			req.Header.Get("Authorization") != "Bearer private-token" || get == nil {
			t.Fatal("unexpected Feishu request")
		}
		return get(req.URL.RequestURI()), nil
	})
	return c
}

func response(status int, src io.Reader) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(src)}
}

func inbox(t *testing.T, rootID string) (string, Upload) {
	t.Helper()
	w, err := sandbox.OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return filepath.Join(w.RootDir(), "chats", rootID, "inbox"), func(ctx context.Context, chatID, dest string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
		defer src.Close()
		path, n, err := w.WriteFileAtomic(ctx, chatID, dest, src)
		return &protocol.FileUploadResponse{Path: path, Bytes: n}, err
	}
}

func noUpload(context.Context, string, string, io.ReadCloser) (*protocol.FileUploadResponse, error) {
	return nil, errors.New("unexpected upload")
}

func TestPrepareText(t *testing.T) {
	r := receiver(t, t.TempDir())
	for _, test := range []struct{ name, kind, raw, want string }{
		{"whole mention keys", "text", `{"text":"@_user_1 ask @_user_10 about @_user_11"}`, "ask @Sam about @_user_11"},
		{"flat post", "post", `{"title":"Question","content":[
			[{"tag":"at","user_id":"@_user_1"},{"tag":"text","text":"Ask "},{"tag":"at","user_id":"@_user_10"}],
			[{"tag":"a","text":"Source","href":"https://example.org"}]]}`, "Question\nAsk @Sam\n[Source](https://example.org)"},
		{"post with open IDs", "post", `{"en_us":{"content":[[
			{"tag":"at","user_id":"ou_bot"},{"tag":"at","user_id":"ou_other"}
		]]}}`, "@Sam"},
		{"English before other locales", "post", `{"de_de":{"title":"DE","content":[]},"en_us":{"title":"EN","content":[]}}`, "EN"},
		{"first locale in wire order", "post", `{"fr_fr":{"title":"FR","content":[]},"de_de":{"title":"DE","content":[]}}`, "FR"},
		{"plain card", "interactive", `{"title":"Card","elements":[[{"tag":"text","text":"Update"}]]}`, "Card\nUpdate"},
		{"card with media", "interactive", `{"title":"Card","elements":[[
			{"tag":"text","text":"Update"},{"tag":"img","image_key":"unused"},{"tag":"media","file_key":"unused"}
		]]}`, "Card\nUpdate\n[Attachments omitted. Ask the user to resend them directly if needed.]"},
		{"other summary", "calendar", `{"summary":"Meeting"}`, "Meeting"},
		{"unsupported", "sticker", `{"file_key":"private-key"}`, "[Unsupported Feishu message type]"},
	} {
		t.Run(test.name, func(t *testing.T) {
			msg := store.Intake{
				ThreadRootID: "om_root", ChatID: "oc_chat", MessageID: "om_text", MessageType: test.kind, RawContent: test.raw,
				Mentions: []store.Mention{{Key: "@_user_1", OpenID: "ou_bot"}, {Key: "@_user_10", OpenID: "ou_other", Name: "Sam"}},
			}
			turn, err := r.Prepare(t.Context(), msg)
			if err != nil || turn.ChatID != msg.ThreadRootID || turn.ID != msg.MessageID || turn.Text != test.want || len(turn.MediaRefs) != 0 {
				t.Fatalf("prepared turn: %+v, %v", turn, err)
			}
		})
	}
}

func TestQuoteResolvesOpenIDWithoutPlaceholder(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_reply", ChatID: "oc_chat", MessageID: "om_reply", MessageType: "text", RawContent: `{"text":"Yes"}`, QuoteID: "om_post"}
	r.api = testClient(t, "feishu", func(string) *http.Response {
		return response(200, strings.NewReader(`{"code":0,"data":{"items":[{
			"message_id":"om_post","chat_id":"oc_chat","msg_type":"post",
			"body":{"content":"{\"content\":[[{\"tag\":\"at\",\"user_id\":\"ou_other\"}]]}"},
			"mentions":[{"id":"ou_other","name":"Sam"}]
		}]}}`))
	})
	turn, err := r.Prepare(t.Context(), msg)
	if err != nil || turn.Text != "[Replying to: @Sam]\nYes" {
		t.Fatalf("quoted post: %+v, %v", turn, err)
	}
}

func TestFileWaitsForMediaSlotOnlyAfterAdmission(t *testing.T) {
	r := receiver(t, t.TempDir())
	for range 2 {
		release, err := store.AcquireMediaSlot(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	event := strings.Replace(fileEvent, `"parent_id":"om_parent","root_id":"om_root",`, "", 1)
	work, err := receive(r, t.Context(), event)
	if err != nil || work == nil {
		t.Fatalf("admit file: %+v, %v", work, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := r.Prepare(ctx, *work); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("file did not wait for a free media slot: %v", err)
	}
}

func TestAttachmentTransferDeadline(t *testing.T) {
	for _, stage := range []string{"download", "save"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := receiver(t, t.TempDir())
				start := time.Now()
				r.api.transport = withTenantToken(func(req *http.Request) (*http.Response, error) {
					if stage == "download" {
						<-req.Context().Done()
						return nil, req.Context().Err()
					}
					return response(200, strings.NewReader("file")), nil
				})
				r.upload = func(ctx context.Context, _, _ string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
					defer src.Close()
					<-ctx.Done()
					return nil, ctx.Err()
				}
				msg := store.Intake{ThreadRootID: "om_root", MessageID: "om_file", MessageType: "file", RawContent: `{"file_key":"key"}`}
				_, err := r.Prepare(t.Context(), msg)
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != protocol.FileTransferTimeout {
					t.Fatalf("stalled %s: %v after %s", stage, err, time.Since(start))
				}
			})
		})
	}
}

func TestPrepareRecoveredFile(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	if start, err := receive(r, t.Context(), fileEvent); err != nil || start == nil {
		t.Fatalf("intake: %+v, %v", start, err)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	ready, err := r.sessions.ReadyIntakes()
	if err != nil || len(ready) != 1 {
		t.Fatalf("recover: %+v, %v", ready, err)
	}

	data := bytes.Repeat([]byte{0, 255, 17, 23}, 4096)
	source := bytes.NewReader(data)
	api := testClient(t, "lark", func(path string) *http.Response {
		switch path {
		case "/open-apis/im/v1/messages/om_parent":
			return response(200, strings.NewReader(`{"code":0,"data":{"items":[{
				"message_id":"om_parent","chat_id":"oc_chat","msg_type":"text",
				"body":{"content":"{\"text\":\"@_user_1 send it\"}"},"mentions":[{"id":"ou_bot","key":"@_user_1"}]
			}]}}`))
		case "/open-apis/im/v1/messages/om_file/resources/file_1?type=file":
			return response(200, source)
		default:
			t.Fatalf("unexpected request: %s", path)
			return nil
		}
	})
	folder, upload := inbox(t, "om_file")
	r.api, r.upload = api, upload
	turn, err := r.Prepare(t.Context(), ready[0])
	want := "[Replying to: send it]\n[User sent a file with no accompanying text]\n" +
		"[File attached by user: saved at inbox/om_file.1_report.xlsx (16384 bytes, detected: application/octet-stream)]"
	if err != nil || turn.Text != want || turn.ChatID != "om_file" || turn.ID != "om_file" || len(turn.MediaRefs) != 0 {
		t.Fatalf("recovered turn: %+v, %v", turn, err)
	}
	saved, err := os.ReadFile(filepath.Join(folder, "om_file.1_report.xlsx"))
	if err != nil || !bytes.Equal(saved, data) {
		t.Fatalf("original file lost: %v", err)
	}
}

func TestPreparePostImages(t *testing.T) {
	dir := t.TempDir()
	r := receiver(t, dir)
	folder, upload := inbox(t, "om_root")
	msg := store.Intake{ThreadRootID: "om_root", ChatID: "oc_chat", MessageID: "om_post", MessageType: "post", RawContent: `{
		"en_us":{"content":[[{"tag":"img","image_key":"unused"}]]},
		"zh_cn":{"title":"Charts","content":[[{"tag":"img","image_key":"img_one"},{"tag":"img","image_key":"img_two"}]]}
	}`}
	var images [2]bytes.Buffer
	for i := range images {
		if err := png.Encode(&images[i], image.NewGray(image.Rect(0, 0, i+2, 3))); err != nil {
			t.Fatal(err)
		}
	}
	var paths []string
	api := testClient(t, "feishu", func(path string) *http.Response {
		if len(paths) == len(images) {
			t.Fatalf("unexpected additional image: %s", path)
		}
		paths = append(paths, path)
		return response(200, bytes.NewReader(images[len(paths)-1].Bytes()))
	})
	r.api, r.upload = api, upload
	turn, err := r.Prepare(t.Context(), msg)
	if err != nil || !strings.HasPrefix(turn.Text, "Charts\n") || len(turn.MediaRefs) != 2 || !slices.Equal(paths, []string{
		"/open-apis/im/v1/messages/om_post/resources/img_one?type=image",
		"/open-apis/im/v1/messages/om_post/resources/img_two?type=image",
	}) {
		t.Fatalf("post: %+v, %v, requests %v", turn, err, paths)
	}
	if err := r.sessions.Close(); err != nil {
		t.Fatal(err)
	}
	r = receiver(t, dir)
	for i, name := range []string{"om_post.1_image.png", "om_post.2_image.png"} {
		saved, err := os.ReadFile(filepath.Join(folder, name))
		if err != nil || !bytes.Equal(saved, images[i].Bytes()) || !strings.Contains(turn.Text, "inbox/"+name) {
			t.Fatalf("missing original %s: %v", name, err)
		}
		frozen, err := r.sessions.ReadMedia(turn.MediaRefs[i])
		cfg, decodeErr := jpeg.DecodeConfig(bytes.NewReader(frozen))
		if err != nil || decodeErr != nil || cfg.Width != i+2 || cfg.Height != 3 {
			t.Fatalf("lost ordered full-resolution preview %d: %+v, %v, %v", i, cfg, err, decodeErr)
		}
	}
}

func TestPrepareForwardAndQuote(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_forward", ChatID: "oc_chat", MessageID: "om_forward", MessageType: "merge_forward", QuoteID: "om_root"}
	r.api = testClient(t, "feishu", func(path string) *http.Response {
		switch path {
		case "/open-apis/im/v1/messages/om_root":
			return response(200, strings.NewReader(`{"code":0,"data":{"items":[
				{"message_id":"om_root","chat_id":"oc_other","msg_type":"text","body":{"content":"{\"text\":\"private-quote\"}"}}
			]}}`))
		case "/open-apis/im/v1/messages/om_forward":
			return response(200, strings.NewReader(`{"code":0,"data":{"items":[
				{"message_id":"om_forward","chat_id":"oc_chat","msg_type":"merge_forward"},
				{"msg_type":"text","body":{"content":"{\"text\":\"Look\"}"}},
				{"msg_type":"post","body":{"content":"{\"title\":\"Here\",\"content\":[[{\"tag\":\"img\",\"image_key\":\"unused\"}]]}"}},
				{"msg_type":"file"},
				{"msg_type":"text","deleted":true}
			]}}`))
		default:
			t.Fatalf("unexpected resource request: %s", path)
			return nil
		}
	})
	turn, err := r.Prepare(t.Context(), msg)
	want := "[Replying to: original message unavailable]\n[Forwarded messages]\nLook\nHere\n" +
		"[Attachments omitted. Ask the user to resend them directly if needed.]"
	if err != nil || turn.Text != want {
		t.Fatalf("forwarded text: %+v, %v", turn, err)
	}
}

func TestForwardRetainsSiblingsAndNotesCardImages(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_forward", ChatID: "oc_chat", MessageID: "om_forward", MessageType: "merge_forward"}
	r.api = testClient(t, "lark", func(string) *http.Response {
		return response(200, strings.NewReader(`{"code":0,"data":{"items":[
			{"message_id":"om_forward","chat_id":"oc_chat","msg_type":"merge_forward"},
			{"msg_type":"calendar","body":{"content":"{\"text\":{},\"summary\":\"Meeting\",\"elements\":[{}]}"}},
			{"msg_type":"post","body":{"content":"private-unreadable"}},
			{"msg_type":"interactive","body":{"content":"{\"title\":\"Agenda\",\"elements\":[[{\"tag\":\"img\",\"image_key\":\"unused\"}]]}"}}
		]}}`))
	})
	turn, err := r.Prepare(t.Context(), msg)
	want := "[Forwarded messages]\nMeeting\n[Forwarded message content unavailable]\nAgenda\n" +
		"[Attachments omitted. Ask the user to resend them directly if needed.]"
	if err != nil || turn.Text != want {
		t.Fatalf("forwarded card: %+v, %v", turn, err)
	}
}

func TestPrepareAttachmentNames(t *testing.T) {
	r := receiver(t, t.TempDir())
	folder, upload := inbox(t, "om_root")
	r.upload = upload
	r.api = testClient(t, "feishu", func(path string) *http.Response {
		if !strings.HasSuffix(path, "/resources/file_key?type=file") {
			t.Fatalf("wrong resource: %s", path)
		}
		return response(200, strings.NewReader("data"))
	})
	for _, msg := range []store.Intake{
		{MessageID: "om_one", MessageType: "media", RawContent: `{"file_key":"file_key","image_key":"cover","file_name":"C:\\tmp\\..\\re\u0000port\n.mp4"}`},
		{MessageID: "om_two", MessageType: "file", RawContent: `{"file_key":"file_key","file_name":"../../report.mp4"}`},
		{MessageID: "om_three", MessageType: "file", RawContent: `{"file_key":"file_key","file_name":"` + strings.Repeat("文", 110) + `.txt"}`},
		{MessageID: "om_four", MessageType: "audio", RawContent: `{"file_key":"file_key"}`},
	} {
		msg.ThreadRootID, msg.ChatID = "om_root", "oc_chat"
		if _, err := r.Prepare(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
	}
	files, err := os.ReadDir(folder)
	if err != nil || len(files) != 4 {
		t.Fatalf("lost attachment: %v, %v", files, err)
	}
	for _, file := range files {
		name := file.Name()
		if !utf8.ValidString(name) || len(name) > syscall.NAME_MAX || strings.ContainsAny(name, "\\\n") ||
			!(strings.HasSuffix(name, "_report.mp4") || strings.HasSuffix(name, ".txt") || strings.Contains(name, "audio")) {
			t.Fatalf("unexpected inbox name: %q", name)
		}
	}
}

func TestAttachmentFailureDoesNotPublish(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_file", ChatID: "oc_chat", MessageID: "om_file", MessageType: "file", RawContent: `{"file_key":"file_1"}`}
	for _, test := range []struct {
		name   string
		status int
		src    io.Reader
		want   string
	}{
		{"provider rejection", 400, strings.NewReader(`{"code":234037,"msg":"private-reason"}`), "234037"},
		{"redirect", 302, strings.NewReader("private-location"), "302"},
		{"early read", 200, iotest.ErrReader(errors.New("private-error")), "SDK request failed"},
		{"interrupted stream", 200, io.MultiReader(strings.NewReader(strings.Repeat("x", 4096)), iotest.ErrReader(errors.New("private-error"))), "SDK request failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			folder, upload := inbox(t, "om_file")
			api := testClient(t, "feishu", func(string) *http.Response {
				resp := response(test.status, test.src)
				resp.Header = http.Header{"Location": {"https://example.org/private-location"}}
				return resp
			})
			r.api, r.upload = api, upload
			turn, err := r.Prepare(t.Context(), msg)
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "private-") || turn.Text != "" {
				t.Fatalf("expected sanitized failure: %+v, %v", turn, err)
			}
			if files, err := os.ReadDir(folder); (err != nil && !errors.Is(err, os.ErrNotExist)) || len(files) != 0 {
				t.Fatalf("published incomplete download: %v, %v", files, err)
			}
		})
	}
}

func TestProviderControlsAttachmentSize(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_large", ChatID: "oc_chat", MessageID: "om_large", MessageType: "file", RawContent: `{"file_key":"file_1"}`}
	// A successful response one byte over Lark's documented 100 MB limit.
	const size = (100 << 20) + 1
	r.api = testClient(t, "feishu", func(string) *http.Response {
		resp := response(200, io.LimitReader(rand.NewChaCha8([32]byte{}), size))
		resp.ContentLength = size
		return resp
	})
	var transferred int64
	r.upload = func(_ context.Context, chat, dest string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
		defer src.Close()
		n, err := io.Copy(io.Discard, src)
		transferred = n
		return &protocol.FileUploadResponse{Path: "chats/" + chat + "/" + dest, Bytes: n}, err
	}
	_, err := r.Prepare(t.Context(), msg)
	if err != nil || transferred != size {
		t.Fatalf("attachment rejected or truncated at %d bytes: %v", transferred, err)
	}
}

func TestPrepareFailureAndCancellation(t *testing.T) {
	r := receiver(t, t.TempDir())
	msg := store.Intake{ThreadRootID: "om_file", ChatID: "oc_chat", MessageID: "om_file", MessageType: "file"}
	for _, raw := range []string{`{"private-data"`, `{}`, `{"file_key":""}`} {
		msg.RawContent = raw
		if _, err := r.Prepare(t.Context(), msg); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatalf("expected sanitized input failure: %v", err)
		}
	}
	msg.RawContent = `{"file_key":"file_1"}`
	r.api.transport = roundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("private-provider-error") })
	if _, err := r.Prepare(t.Context(), msg); err == nil || strings.Contains(err.Error(), "private-") {
		t.Fatalf("expected sanitized token failure: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.api = testClient(t, "feishu", func(string) *http.Response { return response(200, strings.NewReader("data")) })
	r.upload = func(ctx context.Context, _, _ string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
		defer src.Close()
		cancel()
		return nil, ctx.Err()
	}
	turn, err := r.Prepare(ctx, msg)
	if !errors.Is(err, context.Canceled) || turn.Text != "" {
		t.Fatalf("canceled upload: %+v, %v", turn, err)
	}
}

func TestUnavailablePreviewKeepsOriginal(t *testing.T) {
	r := receiver(t, t.TempDir())
	folder, upload := inbox(t, "om_image")
	msg := store.Intake{ThreadRootID: "om_image", ChatID: "oc_chat", MessageID: "om_image", MessageType: "image", RawContent: `{"image_key":"img_1"}`}
	api := testClient(t, "feishu", func(string) *http.Response {
		return response(200, strings.NewReader("unsupported data"))
	})
	r.api, r.upload = api, upload
	turn, err := r.Prepare(t.Context(), msg)
	if err != nil || len(turn.MediaRefs) != 0 || !strings.Contains(turn.Text, "preview unavailable") {
		t.Fatalf("missing preview notice: %+v, %v", turn, err)
	}
	if data, err := os.ReadFile(filepath.Join(folder, "om_image.1_image.bin")); err != nil || string(data) != "unsupported data" {
		t.Fatalf("lost original: %v", err)
	}
}
