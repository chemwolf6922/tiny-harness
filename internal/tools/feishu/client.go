//go:build linux

package feishu

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
)

type Client struct {
	baseURL   string
	token     func(context.Context) (string, error)
	transport http.RoundTripper
}

// NewClient uses the configured region and asks the SDK for a current tenant
// token per request. Resource bodies must bypass the SDK's response buffering.
func NewClient(domain string, token func(context.Context) (string, error)) (*Client, error) {
	if token == nil {
		return nil, errors.New("feishu: missing tenant token provider")
	}
	c := &Client{token: token, transport: http.DefaultTransport}
	switch domain {
	case "feishu":
		c.baseURL = "https://open.feishu.cn/open-apis"
	case "lark":
		c.baseURL = "https://open.larksuite.com/open-apis"
	default:
		return nil, errors.New("feishu: invalid domain")
	}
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

var remoteID = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func (c *Client) get(ctx context.Context, messageID string, file *attachment) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !remoteID.MatchString(messageID) {
		return nil, errors.New("feishu: invalid message ID")
	}
	endpoint := c.baseURL + "/im/v1/messages/" + messageID
	if file != nil {
		if !remoteID.MatchString(file.key) {
			return nil, errors.New("feishu: invalid resource key")
		}
		kind := "file"
		if file.kind == "image" {
			kind = "image"
		}
		endpoint += "/resources/" + file.key + "?type=" + kind
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, errors.New("feishu: invalid request")
	}
	token, err := c.token(ctx)
	if err != nil || strings.TrimSpace(token) == "" {
		return nil, cmp.Or(ctx.Err(), errors.New("feishu: cannot obtain tenant token"))
	}
	req.Header.Set("Authorization", "Bearer "+token)
	// One RoundTrip never follows a redirect, even on the same host.
	resp, err := c.transport.RoundTrip(req)
	if err != nil {
		return nil, cmp.Or(ctx.Err(), errors.New("feishu: transport failure"))
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	defer resp.Body.Close()
	status := &HTTPError{StatusCode: resp.StatusCode}
	var body struct {
		Code int `json:"code"`
	}
	if resp.StatusCode/100 == 4 && json.UnmarshalRead(resp.Body, &body) == nil {
		status.Code = body.Code
	}
	return nil, cmp.Or(ctx.Err(), error(status))
}

type messageItem struct {
	ID      string `json:"message_id"`
	ChatID  string `json:"chat_id"`
	Type    string `json:"msg_type"`
	Deleted bool   `json:"deleted"`
	Body    struct {
		Content string `json:"content"`
	} `json:"body"`
	Mentions []struct {
		Key  string `json:"key"`
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"mentions"`
}

func (c *Client) messages(ctx context.Context, id string) ([]messageItem, error) {
	src, err := c.get(ctx, id, nil)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	var body struct {
		Code *int `json:"code"`
		Data struct {
			Items []messageItem `json:"items"`
		} `json:"data"`
	}
	if json.UnmarshalRead(src, &body) != nil || body.Code == nil {
		return nil, cmp.Or(ctx.Err(), errors.New("feishu: invalid message response"))
	}
	if *body.Code != 0 {
		return nil, &HTTPError{StatusCode: http.StatusOK, Code: *body.Code}
	}
	return body.Data.Items, nil
}
