// Package sandboxclient implements the harness side of the sandboxd RPC protocol.
package sandboxclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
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
	baseURL string
	http    *http.Client
}

// New returns a reusable, direct client for Container B. Callers control
// operation deadlines via context, including for long-running commands.
func New() *Client {
	return newClient(protocol.DefaultSandboxURL, nil)
}

func newClient(baseURL string, closeSource func()) *Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		IdleConnTimeout:        90 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
		DisableCompression:     true,
	}
	if closeSource != nil {
		transport.DisableKeepAlives = true
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &uploadConn{Conn: conn, closeSource: closeSource}, nil
		}
	}
	return &Client{
		baseURL: baseURL,
		http: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (client *Client) Health(ctx context.Context) (*protocol.HealthResponse, error) {
	return requestJSON[protocol.HealthResponse](ctx, client, http.MethodGet, "/health", nil)
}

func (client *Client) Exec(ctx context.Context, req protocol.ExecRequest) (*protocol.ExecResponse, error) {
	if int64(len(req.Cmd))+int64(len(req.Cwd)) > protocol.MaxJSONBodyBytes {
		return nil, ErrTooLarge
	}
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
	if int64(len(req.Input)) > protocol.MaxJSONBodyBytes {
		return nil, ErrTooLarge
	}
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
	if int64(len(data)) > protocol.MaxJSONBodyBytes {
		return nil, ErrTooLarge
	}
	resp, err := requestJSON[protocol.ExecResponse](ctx, client, http.MethodPost, path, bytes.NewReader(data))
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

func fileEndpoint(chatID, path string) (string, error) {
	if err := protocol.ValidateChatID(chatID); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if path == "" {
		return "", ErrInvalidRequest
	}
	query := url.Values{"chat_id": {chatID}, "path": {path}}
	return "/v1/files?" + query.Encode(), nil
}

// On disconnect the HTTP/1 transport waits for its writer before returning
// from Do. Give each PUT its own connection so closing it unblocks src.Read
// even if the caller's context is still active.
type uploadConn struct {
	net.Conn
	closeSource func()
}

func (conn *uploadConn) Close() error {
	err := conn.Conn.Close()
	go conn.closeSource()
	return err
}

const (
	uploadReading uint32 = iota
	uploadComplete
	uploadInterrupted
)

// Closing a blocked source can itself produce EOF. Only the first transition
// out of uploadReading determines whether the transfer finished normally.
type uploadBody struct {
	reader io.ReadCloser
	bytes  int64
	state  atomic.Uint32
}

func (body *uploadBody) closeSource() {
	body.state.CompareAndSwap(uploadReading, uploadInterrupted)
	body.reader.Close()
}

func (body *uploadBody) Read(buf []byte) (int, error) {
	count, err := body.reader.Read(buf)
	body.bytes += int64(count)
	if err == io.EOF {
		body.state.CompareAndSwap(uploadReading, uploadComplete)
	}
	return count, err
}

// Upload streams a binary file into the sandbox and closes src on return.
// As with http.Request.Body, Close must unblock an outstanding Read.
func (client *Client) Upload(ctx context.Context, chatID, path string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
	if src == nil {
		return nil, ErrInvalidRequest
	}
	body := &uploadBody{reader: http.MaxBytesReader(nil, src, protocol.MaxFileUploadBytes)}
	closeSource := sync.OnceFunc(body.closeSource)
	defer closeSource()
	endpoint, err := fileEndpoint(chatID, path)
	if err != nil {
		return nil, err
	}
	upload := newClient(client.baseURL, closeSource)
	result, err := requestJSON[protocol.FileUploadResponse](ctx, upload, http.MethodPut, endpoint, body)
	if err != nil {
		return nil, err
	}
	if body.state.Load() != uploadComplete || result.Bytes != body.bytes || result.Path == "" {
		return nil, ErrInvalidResponse
	}
	return result, nil
}

// Download streams at most maxBytes, capped at the protocol ceiling. The
// caller must discard partial output on any error, including ErrTooLarge.
func (client *Client) Download(ctx context.Context, chatID, path string, dst io.Writer, maxBytes int64) (int64, error) {
	if dst == nil || maxBytes < 0 {
		return 0, ErrInvalidRequest
	}
	endpoint, err := fileEndpoint(chatID, path)
	if err != nil {
		return 0, err
	}
	response, err := client.request(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	defer response.Close()
	count, err := io.Copy(dst, http.MaxBytesReader(nil, response, min(maxBytes, protocol.MaxFileDownloadBytes)))
	if err != nil {
		return count, transportError(ctx, err)
	}
	return count, nil
}

func (client *Client) request(ctx context.Context, method, path string, body io.Reader) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, method, client.baseURL+path, body)
	if err != nil {
		return nil, ErrInvalidRequest
	}
	switch method {
	case http.MethodPost:
		req.Header.Set("Content-Type", "application/json")
	case http.MethodPut:
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	resp, err := client.http.Do(req)
	if err != nil {
		return nil, transportError(ctx, err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, &HTTPError{StatusCode: resp.StatusCode}
	}
	return resp.Body, nil
}

func requestJSON[Result any](ctx context.Context, client *Client, method, path string, body io.Reader) (*Result, error) {
	response, err := client.request(ctx, method, path, body)
	if err != nil {
		return nil, err
	}
	defer response.Close()
	data, err := io.ReadAll(http.MaxBytesReader(nil, response, protocol.MaxJSONBodyBytes))
	if err != nil {
		return nil, transportError(ctx, err)
	}
	var result *Result
	if err := json.Unmarshal(data, &result); err != nil || result == nil {
		return nil, ErrInvalidResponse
	}
	return result, nil
}

func transportError(ctx context.Context, cause error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var tooLarge *http.MaxBytesError
	if errors.As(cause, &tooLarge) {
		return ErrTooLarge
	}
	return ErrTransport
}
