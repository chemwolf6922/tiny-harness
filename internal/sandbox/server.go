//go:build linux

package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	defaultJSONWriteTimeout = 30 * time.Second
	defaultFileWriteTimeout = 5 * time.Minute
)

var (
	errPeerForbidden      = errors.New("peer forbidden")
	errRequestBodyTimeout = errors.New("request body read timed out")
)

// ServerOption configures a Server instance.
type ServerOption func(*Server)

// WithAllowSelf allows /v1/* operational requests originating from loopback or
// local host interface IPs. Intended only for local loopback CLI dev mode.
func WithAllowSelf(allow bool) ServerOption {
	return func(s *Server) {
		s.allowSelf = allow
	}
}

// WithLocalAddrsFunc overrides local interface IP enumeration for testing.
func WithLocalAddrsFunc(fn func() ([]netip.Addr, error)) ServerOption {
	return func(s *Server) {
		if fn != nil {
			s.localAddrs = fn
		}
	}
}

// WithLogger configures the structured logger used for server errors.
func WithLogger(logger *slog.Logger) ServerOption {
	return func(s *Server) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// Server exposes Container B's stdlib-only HTTP/1.1 RPC API over a Workspace
// and Runner.
type Server struct {
	ws               *Workspace
	runner           *Runner
	allowSelf        bool
	localAddrs       func() ([]netip.Addr, error)
	logger           *slog.Logger
	maxJSONBodyBytes int64
	maxUploadBytes   int64
	maxDownloadBytes int64
	onAfterOpenRead  func()
}

// NewServer constructs an HTTP RPC Server backed by ws and runner.
func NewServer(ws *Workspace, runner *Runner, opts ...ServerOption) (*Server, error) {
	if ws == nil {
		return nil, fmt.Errorf("%w: workspace is nil", ErrInvalidRequest)
	}
	if runner == nil {
		return nil, fmt.Errorf("%w: runner is nil", ErrInvalidRequest)
	}
	s := &Server{
		ws:               ws,
		runner:           runner,
		localAddrs:       defaultLocalAddrs,
		logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		maxJSONBodyBytes: protocol.MaxJSONBodyBytes,
		maxUploadBytes:   protocol.MaxFileUploadBytes,
		maxDownloadBytes: protocol.MaxFileDownloadBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// ServeHTTP dispatches exact RPC routes without implicit redirects and enforces
// self-origin peer rejection on all non-/health endpoints before reading bodies
// or matching routes.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		s.handleHealth(w, r)
		return
	}

	if s.allowSelf {
		if !isAllowSelfRequestAllowed(r) {
			writeError(w, http.StatusForbidden, "forbidden", "non-loopback Host or browser Origin headers are forbidden in allow-self mode")
			return
		}
	} else {
		if err := s.checkPeerAllowed(r.RemoteAddr); err != nil {
			if errors.Is(err, errPeerForbidden) {
				writeError(w, http.StatusForbidden, "forbidden", "self-originated requests are forbidden")
				return
			}
			s.logger.Error("peer address check failed", "remote_addr", r.RemoteAddr, "err", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
	}

	switch r.URL.Path {
	case "/v1/exec":
		s.handleExec(w, r)
	case "/v1/exec/input":
		s.handleExecInput(w, r)
	case "/v1/exec/kill":
		s.handleExecKill(w, r)
	case "/v1/files":
		s.handleFiles(w, r)
	default:
		writeError(w, http.StatusNotFound, "not_found", "endpoint not found")
	}
}

func (s *Server) checkPeerAllowed(remoteAddr string) error {
	addr, ok := parsePeerAddr(remoteAddr)
	if !ok {
		return errPeerForbidden
	}
	addr = addr.Unmap().WithZone("")
	if addr.IsLoopback() || addr.IsUnspecified() {
		return errPeerForbidden
	}

	localAddrs, err := s.localAddrs()
	if err != nil {
		return fmt.Errorf("list local interface addresses: %w", err)
	}
	for _, local := range localAddrs {
		if !local.IsValid() {
			continue
		}
		if local.Unmap().WithZone("") == addr {
			return errPeerForbidden
		}
	}
	return nil
}

// isAllowSelfRequestAllowed guards loopback dev mode against browser CSRF and
// DNS rebinding by rejecting any Origin header and requiring the Host header to
// name localhost or a loopback IP literal (with optional valid TCP port).
func isAllowSelfRequestAllowed(r *http.Request) bool {
	if len(r.Header.Values("Origin")) > 0 {
		return false
	}
	return isLoopbackHostHeader(r.Host)
}

func isLoopbackHostHeader(hostHeader string) bool {
	if hostHeader == "" {
		return false
	}
	host := hostHeader
	bracketed := false
	if h, port, err := net.SplitHostPort(hostHeader); err == nil {
		p, pErr := strconv.Atoi(port)
		if pErr != nil || p < 1 || p > 65535 {
			return false
		}
		bracketed = strings.HasPrefix(hostHeader, "[")
		host = h
	} else if strings.HasPrefix(hostHeader, "[") && strings.HasSuffix(hostHeader, "]") {
		bracketed = true
		host = hostHeader[1 : len(hostHeader)-1]
	}

	if bracketed {
		ip, err := netip.ParseAddr(host)
		return err == nil && ip.Is6() && ip.Zone() == "" && ip.Unmap().IsLoopback()
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && ip.Unmap().IsLoopback()
}

func parsePeerAddr(remoteAddr string) (netip.Addr, bool) {
	if ap, err := netip.ParseAddrPort(remoteAddr); err == nil && ap.Addr().IsValid() {
		return ap.Addr(), true
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return netip.Addr{}, false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !addr.IsValid() {
		return netip.Addr{}, false
	}
	return addr, true
}

func defaultLocalAddrs() ([]netip.Addr, error) {
	ifAddrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	out := make([]netip.Addr, 0, len(ifAddrs))
	for _, a := range ifAddrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		default:
			continue
		}
		if addr, ok := netip.AddrFromSlice(ip); ok && addr.IsValid() {
			out = append(out, addr.Unmap().WithZone(""))
		}
	}
	return out, nil
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}

	freeMB, err := s.ws.DiskFreeMB()
	if err != nil {
		s.logger.Error("health disk_free_mb failed", "err", err)
		writeJSON(w, http.StatusServiceUnavailable, protocol.HealthResponse{
			OK:         false,
			Version:    protocol.Version,
			DiskFreeMB: 0,
		})
		return
	}

	writeJSON(w, http.StatusOK, protocol.HealthResponse{
		OK:         true,
		Version:    protocol.Version,
		DiskFreeMB: freeMB,
	})
}

func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	if !requirePostJSON(w, r) {
		return
	}
	var req protocol.ExecRequest
	if err := s.decodeJSONBody(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	resp, err := s.runner.Exec(r.Context(), req)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleExecInput(w http.ResponseWriter, r *http.Request) {
	if !requirePostJSON(w, r) {
		return
	}
	var req protocol.ExecInputRequest
	if err := s.decodeJSONBody(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	resp, err := s.runner.ExecInput(r.Context(), req)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleExecKill(w http.ResponseWriter, r *http.Request) {
	if !requirePostJSON(w, r) {
		return
	}
	var req protocol.ExecKillRequest
	if err := s.decodeJSONBody(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	resp, err := s.runner.ExecKill(r.Context(), req)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPut:
		s.handleFilePut(w, r)
	case http.MethodGet:
		s.handleFileGet(w, r)
	default:
		w.Header().Set("Allow", "GET, PUT")
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s *Server) handleFilePut(w http.ResponseWriter, r *http.Request) {
	chatID, rawPath, err := parseFileQuery(r)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if r.ContentLength > s.maxUploadBytes {
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("size limit exceeded: exceeds %d bytes", s.maxUploadBytes))
		return
	}

	relPath, written, err := s.ws.WriteFileAtomic(chatID, rawPath, requestBodyReader{r: r.Body, ctx: r.Context()}, s.maxUploadBytes)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, protocol.FileUploadResponse{
		Path:  relPath,
		Bytes: written,
	})
}

func (s *Server) handleFileGet(w http.ResponseWriter, r *http.Request) {
	chatID, rawPath, err := parseFileQuery(r)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}

	h, err := s.ws.OpenFileForRead(chatID, rawPath, s.maxDownloadBytes)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	defer h.Close()

	if s.onAfterOpenRead != nil {
		s.onAfterOpenRead()
	}

	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(defaultFileWriteTimeout))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	cw := &commitWriter{w: w}
	if _, err := h.CopyTo(cw); err != nil {
		if cw.writeErr != nil {
			// Client connection already failed while streaming response bytes.
			return
		}
		if !cw.committed {
			s.writeMappedError(w, r, err)
			return
		}
		// Headers and partial bytes were already flushed on the chunked stream
		// (e.g., concurrent file growth hit the download byte ceiling). Abort
		// the HTTP/1.1 connection so the caller never mistakes a partial stream
		// for a clean EOF.
		s.logger.Warn("aborting file download stream after source error", "path", h.Path, "err", err)
		panic(http.ErrAbortHandler)
	}
	if !cw.committed {
		w.WriteHeader(http.StatusOK)
	}
}

func requirePostJSON(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	return true
}

func (s *Server) decodeJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return fmt.Errorf("%w: empty request body", ErrInvalidRequest)
	}
	if r.ContentLength > s.maxJSONBodyBytes {
		return fmt.Errorf("%w: request body exceeds %d bytes", ErrTooLarge, s.maxJSONBodyBytes)
	}

	var buf bytes.Buffer
	if _, err := CopyBounded(&buf, requestBodyReader{r: r.Body, ctx: r.Context()}, s.maxJSONBodyBytes); err != nil {
		return err
	}
	if len(bytes.TrimSpace(buf.Bytes())) == 0 {
		return fmt.Errorf("%w: empty request body", ErrInvalidRequest)
	}

	dec := json.NewDecoder(bytes.NewReader(buf.Bytes()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: invalid JSON: %v", ErrInvalidRequest, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("%w: unexpected trailing data after JSON body", ErrInvalidRequest)
	}
	return nil
}

type requestBodyReader struct {
	r   io.Reader
	ctx context.Context
}

func (b requestBodyReader) Read(p []byte) (int, error) {
	if b.r == nil {
		return 0, io.EOF
	}
	n, err := b.r.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return n, fmt.Errorf("%w: %v", errRequestBodyTimeout, err)
	}
	if b.ctx.Err() != nil {
		return n, b.ctx.Err()
	}
	return n, fmt.Errorf("%w: read request body: %v", ErrInvalidRequest, err)
}

func parseFileQuery(r *http.Request) (chatID, rawPath string, err error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", "", fmt.Errorf("%w: malformed query string", ErrInvalidRequest)
	}
	for k := range q {
		if k != "chat_id" && k != "path" {
			return "", "", fmt.Errorf("%w: unknown query parameter %q", ErrInvalidRequest, k)
		}
	}
	chatIDs := q["chat_id"]
	if len(chatIDs) != 1 || chatIDs[0] == "" {
		return "", "", fmt.Errorf("%w: chat_id query parameter is required", ErrInvalidRequest)
	}
	paths := q["path"]
	if len(paths) != 1 || paths[0] == "" {
		return "", "", fmt.Errorf("%w: path query parameter is required", ErrInvalidRequest)
	}
	if err := protocol.ValidateChatID(chatIDs[0]); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	return chatIDs[0], paths[0], nil
}

func (s *Server) writeMappedError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrTooLarge):
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", err.Error())
	case errors.Is(err, ErrInvalidPath):
		writeError(w, http.StatusBadRequest, "invalid_path", err.Error())
	case errors.Is(err, ErrNotRegularFile):
		writeError(w, http.StatusBadRequest, "not_regular_file", err.Error())
	case errors.Is(err, ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, io.ErrUnexpectedEOF):
		writeError(w, http.StatusBadRequest, "invalid_request", "incomplete request body")
	case errors.Is(err, ErrSessionNotFound):
		writeError(w, http.StatusNotFound, "session_not_found", err.Error())
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrTooManySessions):
		writeError(w, http.StatusTooManyRequests, "too_many_sessions", err.Error())
	case errors.Is(err, ErrRunnerClosed):
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", err.Error())
	case errors.Is(err, errRequestBodyTimeout):
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestTimeout, "request_timeout", "request timed out")
	case errors.Is(err, context.Canceled), errors.Is(r.Context().Err(), context.Canceled):
		// Write an explicit non-200 error so a connected client (e.g., during
		// daemon shutdown canceling BaseContext) never receives an implicit empty 200 OK.
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "request canceled")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestTimeout, "request_timeout", "request timed out")
	case errors.Is(err, os.ErrDeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "input_timeout", "timed out writing input to session")
	default:
		s.logger.Error("sandboxd internal error", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, protocol.ErrorResponse{
		Error: msg,
		Code:  code,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(defaultJSONWriteTimeout))
	data, err := json.Marshal(v)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"failed to encode response","code":"internal_error"}` + "\n"))
		return
	}
	data = append(data, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

type commitWriter struct {
	w         http.ResponseWriter
	committed bool
	writeErr  error
}

func (c *commitWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !c.committed {
		c.committed = true
		c.w.WriteHeader(http.StatusOK)
	}
	n, err := c.w.Write(p)
	if err != nil && c.writeErr == nil {
		c.writeErr = err
	}
	return n, err
}
