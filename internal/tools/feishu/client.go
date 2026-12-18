//go:build linux

package feishu

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type Client struct {
	sdk       *lark.Client
	token     func(context.Context) (string, error)
	transport http.RoundTripper
}

// NewClient uses the official SDK with a current tenant token supplied by the
// caller. Token refresh must not cause the SDK to replay a send.
func NewClient(cfg config.Feishu, token func(context.Context) (string, error), logger *slog.Logger) (*Client, error) {
	if strings.TrimSpace(cfg.AppID) == "" || token == nil || logger == nil {
		return nil, errors.New("feishu: missing app ID, tenant token provider or logger")
	}
	var baseURL string
	switch cfg.Domain {
	case "feishu":
		baseURL = lark.FeishuBaseUrl
	case "lark":
		baseURL = lark.LarkBaseUrl
	default:
		return nil, errors.New("feishu: invalid domain")
	}
	c := &Client{token: token, transport: http.DefaultTransport}
	c.sdk = lark.NewClient(cfg.AppID, string(cfg.AppSecret),
		lark.WithOpenBaseUrl(baseURL),
		lark.WithEnableTokenCache(false),
		lark.WithHttpClient(sdkHTTP{c}),
		lark.WithLogger(sdkLogger{logger}),
	)
	return c, nil
}

type HTTPError struct {
	StatusCode int
	Code       int
}

func (e *HTTPError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("feishu: HTTP %d (code %d)", e.StatusCode, e.Code)
	}
	return fmt.Sprintf("feishu: HTTP %d", e.StatusCode)
}

func (c *Client) accessToken(ctx context.Context) (larkcore.RequestOptionFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	token, err := c.token(ctx)
	if err != nil || strings.TrimSpace(token) == "" {
		return nil, cmp.Or(ctx.Err(), errors.New("feishu: cannot obtain tenant token"))
	}
	return larkcore.WithTenantAccessToken(token), nil
}

func sdkError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var status *HTTPError
	if errors.As(err, &status) {
		return status
	}
	return errors.New("feishu: SDK request failed")
}

func (c *Client) resource(ctx context.Context, messageID string, file attachment) (io.ReadCloser, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	kind := "file"
	if file.kind == "image" {
		kind = "image"
	}
	resp, err := c.sdk.Im.MessageResource.Get(ctx,
		larkim.NewGetMessageResourceReqBuilder().MessageId(messageID).FileKey(file.key).Type(kind).Build(),
		token, larkcore.WithFileDownload())
	if err != nil {
		return nil, sdkError(ctx, err)
	}
	if !resp.Success() {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code}
	}
	return io.NopCloser(resp.File), nil
}

func (c *Client) messages(ctx context.Context, id string) ([]*larkim.Message, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := c.sdk.Im.Message.Get(ctx, larkim.NewGetMessageReqBuilder().MessageId(id).Build(), token)
	if err != nil {
		return nil, sdkError(ctx, err)
	}
	if !resp.Success() {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code}
	}
	if resp.Data == nil {
		return nil, errors.New("feishu: invalid message response")
	}
	return resp.Data.Items, nil
}

type sdkHTTP struct{ client *Client }

func (h sdkHTTP) Do(req *http.Request) (*http.Response, error) {
	// RoundTrip rejects redirects. Sanitizing transport errors here also
	// prevents the SDK from recognizing dial errors and retrying a send.
	resp, err := h.client.transport.RoundTrip(req)
	if err != nil {
		return nil, cmp.Or(req.Context().Err(), errors.New("feishu: transport failure"))
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer resp.Body.Close()
	status := &HTTPError{StatusCode: resp.StatusCode}
	var body larkcore.CodeError
	if resp.StatusCode/100 == 4 && json.UnmarshalRead(resp.Body, &body) == nil {
		status.Code = body.Code
	}
	return nil, status
}

// SDK diagnostics may include request headers or raw upstream bodies.
type sdkLogger struct{ logger *slog.Logger }

func (l sdkLogger) Debug(ctx context.Context, _ ...any) {
	l.logger.DebugContext(ctx, "feishu: SDK diagnostic")
}
func (l sdkLogger) Info(ctx context.Context, _ ...any) {
	l.logger.InfoContext(ctx, "feishu: SDK event")
}
func (l sdkLogger) Warn(ctx context.Context, _ ...any) {
	l.logger.WarnContext(ctx, "feishu: SDK warning")
}
func (l sdkLogger) Error(ctx context.Context, _ ...any) {
	l.logger.ErrorContext(ctx, "feishu: SDK error")
}
