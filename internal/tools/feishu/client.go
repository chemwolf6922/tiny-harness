//go:build linux

package feishu

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type Client struct {
	sdk         *lark.Client
	domain      string
	transport   http.RoundTripper
	credentials larkcore.SelfBuiltTenantAccessTokenReq
	token       atomic.Pointer[tenantToken]
	refresh     chan struct{}
}

type tenantToken struct {
	use     larkcore.RequestOptionFunc
	expires time.Time
}

// The SDK's global token cache also enables automatic send retries and
// provides no way to evict a rejected token. Keep only this client's token.
func NewClient(cfg config.Feishu, logger *slog.Logger) (*Client, error) {
	if strings.TrimSpace(cfg.AppID) == "" || cfg.AppSecret == "" || logger == nil {
		return nil, errors.New("feishu: missing app credentials or logger")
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
	c := &Client{
		domain:      baseURL,
		transport:   http.DefaultTransport,
		credentials: larkcore.SelfBuiltTenantAccessTokenReq{AppID: cfg.AppID, AppSecret: string(cfg.AppSecret)},
		refresh:     make(chan struct{}, 1),
	}
	c.sdk = lark.NewClient(cfg.AppID, string(cfg.AppSecret),
		lark.WithOpenBaseUrl(baseURL),
		lark.WithEnableTokenCache(false),
		lark.WithHttpClient(sdkHTTP{c}),
		lark.WithLogLevel(larkcore.LogLevelWarn),
		lark.WithLogger(sdkLogger{logger}),
	)
	return c, nil
}

func (c *Client) BotOpenID(ctx context.Context) (string, error) {
	// Match the SDK's ten-second bootstrap budget for startup identity,
	// including token acquisition and reading both response bodies.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	token, err := c.accessToken(ctx)
	if err != nil {
		return "", err
	}
	resp, err := c.sdk.Get(ctx, "/open-apis/bot/v3/info", nil, larkcore.AccessTokenTypeTenant, token.use)
	if err != nil {
		return "", c.rejected(token, sdkError(ctx, err))
	}
	var body struct {
		larkcore.CodeError
		Bot struct {
			OpenID string `json:"open_id"`
		} `json:"bot"`
	}
	if err := json.Unmarshal(resp.RawBody, &body); err != nil {
		return "", errors.New("feishu: invalid bot identity response")
	}
	if body.Code != 0 {
		return "", c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: body.Code})
	}
	if strings.TrimSpace(body.Bot.OpenID) == "" {
		return "", errors.New("feishu: missing bot identity")
	}
	return body.Bot.OpenID, nil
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

func (c *Client) accessToken(ctx context.Context) (*tenantToken, error) {
	// Concurrent misses must share one token identity for rejection to
	// invalidate it. A short-lived chat lookup can cancel while waiting.
	select {
	case c.refresh <- struct{}{}:
		defer func() { <-c.refresh }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	if token := c.token.Load(); token != nil && now.Before(token.expires) {
		return token, nil
	}
	resp, err := c.sdk.GetTenantAccessTokenBySelfBuiltApp(ctx, &c.credentials)
	if err != nil {
		return nil, sdkError(ctx, err)
	}
	if !resp.Success() {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code}
	}
	if strings.TrimSpace(resp.TenantAccessToken) == "" {
		return nil, errors.New("feishu: missing tenant token")
	}
	token := &tenantToken{
		use:     larkcore.WithTenantAccessToken(resp.TenantAccessToken),
		expires: now.Add(time.Duration(resp.Expire) * time.Second),
	}
	c.token.Store(token)
	return token, nil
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

func (c *Client) rejected(token *tenantToken, err error) error {
	// The SDK's invalid tenant, app and access token codes. Refresh on the
	// next independent operation, never by retrying the current operation.
	if status, ok := errors.AsType[*HTTPError](err); ok && (status.StatusCode == http.StatusUnauthorized ||
		status.Code == 99991663 || status.Code == 99991664 || status.Code == 99991671) {
		c.token.CompareAndSwap(token, nil)
	}
	return err
}

func (c *Client) memberCounts(ctx context.Context, chatID string) (string, string, error) {
	data, err := c.chat(ctx, chatID)
	if err != nil {
		return "", "", err
	}
	return larkcore.StringValue(data.UserCount), larkcore.StringValue(data.BotCount), nil
}

// ChatName uses the same SDK Get Chat operation as group admission.
func (c *Client) ChatName(ctx context.Context, chatID string) (string, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return "", err
	}
	// Match the SDK bootstrap budget, including token and response bodies.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	data, err := c.chat(ctx, chatID)
	if err != nil {
		return "", err
	}
	name := larkcore.StringValue(data.Name)
	if strings.TrimSpace(name) == "" {
		return "", errors.New("feishu: chat title unavailable")
	}
	return name, nil
}

func (c *Client) chat(ctx context.Context, chatID string) (*larkim.GetChatRespData, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := c.sdk.Im.Chat.Get(ctx, larkim.NewGetChatReqBuilder().ChatId(chatID).Build(), token.use)
	if err != nil {
		return nil, c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return nil, c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	if resp.Data == nil {
		return nil, errors.New("feishu: invalid chat response")
	}
	return resp.Data, nil
}

func (c *Client) resource(ctx context.Context, messageID string, file attachment) ([]byte, error) {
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
		token.use, larkcore.WithFileDownload())
	if err != nil {
		return nil, c.rejected(token, sdkError(ctx, err))
	}
	return resp.RawBody, nil
}

func (c *Client) messages(ctx context.Context, id string) ([]*larkim.Message, error) {
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := c.sdk.Im.Message.Get(ctx, larkim.NewGetMessageReqBuilder().MessageId(id).Build(), token.use)
	if err != nil {
		return nil, c.rejected(token, sdkError(ctx, err))
	}
	if !resp.Success() {
		return nil, c.rejected(token, &HTTPError{StatusCode: resp.StatusCode, Code: resp.Code})
	}
	if resp.Data == nil {
		return nil, errors.New("feishu: invalid message response")
	}
	return resp.Data.Items, nil
}

type sdkHTTP struct{ client *Client }

func (h sdkHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	return h.Do(req)
}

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
