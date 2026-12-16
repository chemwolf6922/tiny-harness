// Package sandboxclient implements the harness side of the sandboxd RPC protocol.
package sandboxclient

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

var (
	ErrTooLarge        = errors.New("sandbox: size limit exceeded")
	ErrInvalidRequest  = errors.New("sandbox: invalid request")
	ErrInvalidResponse = errors.New("sandbox: invalid response")
	ErrTransport       = errors.New("sandbox: transport failure")
)

// HTTPError exposes the status without including untrusted headers or body text.
type HTTPError struct {
	StatusCode int
}

func (err *HTTPError) Error() string {
	return fmt.Sprintf("sandbox: HTTP %d", err.StatusCode)
}

func (err *HTTPError) Is(target error) bool {
	return target == ErrTooLarge && err.StatusCode == http.StatusRequestEntityTooLarge
}

type Client struct {
	baseURL   string
	transport *http.Transport
}

// New returns a reusable, direct client for Container B. RoundTrip sends a
// single request without following redirects. Callers set operation deadlines.
func New() *Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	return &Client{
		baseURL: protocol.DefaultSandboxURL,
		transport: &http.Transport{
			DialContext:            dialer.DialContext,
			IdleConnTimeout:        90 * time.Second,
			MaxResponseHeaderBytes: 64 << 10,
			DisableCompression:     true,
		},
	}
}

func (client *Client) Health(ctx context.Context) (*protocol.HealthResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.baseURL+"/health", nil)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	return requestJSON[protocol.HealthResponse](client.transport, req)
}

func (client *Client) Exec(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
	if err := protocol.ValidateCallID(req.CallID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	resp, err := client.postExec(ctx, "/v1/exec", req.ChatID, req)
	if err == nil && resp.Running && !req.TTY && req.YieldMs == 0 {
		return nil, ErrInvalidResponse
	}
	return resp, err
}

func (client *Client) ExecInput(ctx context.Context, req protocol.ExecInputRequest) (*protocol.ExecResponse, error) {
	if err := protocol.ValidateSessionID(req.SessionID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	resp, err := client.postExec(ctx, "/v1/exec/input", req.ChatID, req)
	if err == nil && resp.Running && resp.SessionID != req.SessionID {
		return nil, ErrInvalidResponse
	}
	return resp, err
}

func (client *Client) ExecKill(ctx context.Context, req protocol.ExecKillRequest) (*protocol.ExecResponse, error) {
	if err := protocol.ValidateSessionID(req.SessionID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	resp, err := client.postExec(ctx, "/v1/exec/kill", req.ChatID, req)
	if err == nil && resp.Running {
		return nil, ErrInvalidResponse
	}
	return resp, err
}

func (client *Client) postExec(ctx context.Context, path, chatID string, payload any) (*protocol.ExecResponse, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.baseURL+path, bytes.NewReader(data))
	if err != nil {
		return nil, ErrInvalidRequest
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := requestJSON[protocol.ExecResponse](client.transport, req)
	if err != nil {
		return nil, err
	}
	if resp.Running {
		if resp.ExitCode != nil || resp.TimedOut || protocol.ValidateSessionID(resp.SessionID) != nil {
			return nil, ErrInvalidResponse
		}
	} else if resp.ExitCode == nil || resp.SessionID != "" {
		return nil, ErrInvalidResponse
	}
	return resp, nil
}

func (client *Client) fileRequest(ctx context.Context, method, chatID, path string, body io.Reader) (*http.Request, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if path == "" {
		return nil, ErrInvalidRequest
	}
	query := url.Values{"chat_id": {chatID}, "path": {path}}
	req, err := http.NewRequestWithContext(ctx, method, client.baseURL+"/v1/files?"+query.Encode(), body)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	return req, nil
}

type uploadBody struct {
	reader   io.ReadCloser
	bytes    int64
	once     sync.Once
	complete bool
}

// Closing a blocked reader may itself produce EOF. Only a natural EOF
// before the first close publishes the final byte count.
func (body *uploadBody) finish(complete bool) {
	body.once.Do(func() {
		body.complete = complete
		body.reader.Close()
	})
}

func (body *uploadBody) Read(buf []byte) (int, error) {
	count, err := body.reader.Read(buf)
	body.bytes += int64(count)
	if err == io.EOF {
		body.finish(true)
		if !body.complete {
			// Don't let HTTP terminate a partial upload with a clean final chunk.
			return count, io.ErrClosedPipe
		}
	}
	return count, err
}

// Upload streams a binary file into the sandbox and closes src on return.
// As with http.Request.Body, Close must unblock an outstanding Read.
func (client *Client) Upload(ctx context.Context, chatID, path string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
	if src == nil {
		return nil, ErrInvalidRequest
	}
	body := &uploadBody{reader: src}
	result, err := client.putFile(ctx, chatID, path, body)
	body.finish(false)
	if err != nil {
		return nil, err
	}
	if !body.complete || result.Bytes != body.bytes || result.Path == "" {
		return nil, ErrInvalidResponse
	}
	return result, nil
}

func (client *Client) putFile(ctx context.Context, chatID, path string, body *uploadBody) (*protocol.FileUploadResponse, error) {
	req, err := client.fileRequest(ctx, http.MethodPut, chatID, path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	// Let the server reject a path without draining a still-blocked source.
	req.Close = true

	// HTTP/1 waits for its writer on disconnect. Unblock a stalled source
	// on that specific connection even if the caller's context is still live.
	conn, err := client.transport.NewClientConn(ctx, req.URL.Scheme, req.URL.Host)
	if err != nil {
		return nil, cmp.Or(ctx.Err(), ErrTransport)
	}
	defer conn.Close()
	// Local cancellation can block the transport before its state hook runs.
	stop := context.AfterFunc(ctx, func() { body.finish(false) })
	defer stop()
	conn.SetStateHook(func(conn *http.ClientConn) {
		if conn.Err() != nil {
			body.finish(false)
		}
	})
	return requestJSON[protocol.FileUploadResponse](conn, req)
}

// Download streams the file to dst. Discard partial output on any error.
func (client *Client) Download(ctx context.Context, chatID, path string, dst io.Writer) (int64, error) {
	if dst == nil {
		return 0, ErrInvalidRequest
	}
	req, err := client.fileRequest(ctx, http.MethodGet, chatID, path, nil)
	if err != nil {
		return 0, err
	}
	response, err := request(client.transport, req)
	if err != nil {
		return 0, err
	}
	defer response.Close()
	count, err := io.Copy(dst, response)
	if err != nil {
		return count, cmp.Or(ctx.Err(), ErrTransport)
	}
	return count, nil
}

func request(transport http.RoundTripper, req *http.Request) (io.ReadCloser, error) {
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return nil, cmp.Or(req.Context().Err(), ErrTransport)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, &HTTPError{StatusCode: resp.StatusCode}
	}
	return resp.Body, nil
}

func requestJSON[Result any](transport http.RoundTripper, req *http.Request) (*Result, error) {
	response, err := request(transport, req)
	if err != nil {
		return nil, err
	}
	defer response.Close()
	var result *Result
	if err := jsonv2.UnmarshalRead(response, &result, json.DefaultOptionsV1()); err != nil {
		switch err.(type) {
		case *json.SyntaxError, *json.UnmarshalTypeError:
			return nil, ErrInvalidResponse
		default:
			return nil, cmp.Or(req.Context().Err(), ErrTransport)
		}
	}
	if result == nil {
		return nil, ErrInvalidResponse
	}
	return result, nil
}
