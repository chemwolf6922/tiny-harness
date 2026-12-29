//go:build linux

package sandbox

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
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
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

const (
	// Headers and small JSON replies should cross the local bridge within
	// one Docker healthcheck interval, even when command execution takes hours.
	ControlTimeout = 10 * time.Second
	// Both directions must accommodate bulk data. Five minutes allows a
	// 100 MB Lark attachment even at about 350 kB/s on a busy volume.
	TransferTimeout = 5 * time.Minute
)

var (
	errPeerForbidden      = errors.New("peer forbidden")
	errRequestBodyTimeout = errors.New("request body read timed out")
)

// Server exposes Container B's stdlib-only HTTP/1.1 RPC API over a Workspace
// and Runner.
type Server struct {
	ws              *Workspace
	runner          *Runner
	localAddrs      func() ([]netip.Addr, error)
	logger          *slog.Logger
	onAfterOpenRead func()
}

func NewServer(runner *Runner, logger *slog.Logger) (*Server, error) {
	if runner == nil || logger == nil {
		return nil, fmt.Errorf("%w: runner and logger are required", ErrInvalidRequest)
	}
	return &Server{ws: runner.ws, runner: runner, localAddrs: defaultLocalAddrs, logger: logger}, nil
}

// ServeHTTP dispatches exact RPC routes without implicit redirects and enforces
// self-origin peer rejection on all non-/health endpoints before reading bodies
// or matching routes.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		s.handleHealth(w, r)
		return
	}

	if err := s.checkPeerAllowed(r.RemoteAddr); err != nil {
		if errors.Is(err, errPeerForbidden) {
			writeError(w, http.StatusForbidden, "forbidden")
		} else {
			s.logger.Error("peer address check failed", "err", err)
			writeError(w, http.StatusInternalServerError, "internal_error")
		}
		return
	}

	switch r.URL.Path {
	case "/v1/exec":
		handleExec(s, w, r, s.runner.Exec)
	case "/v1/exec/input":
		handleExec(s, w, r, s.runner.ExecInput)
	case "/v1/exec/kill":
		handleExec(s, w, r, s.runner.ExecKill)
	case "/v1/files":
		s.handleFiles(w, r)
	default:
		writeError(w, http.StatusNotFound, "not_found")
	}
}

func (s *Server) checkPeerAllowed(remoteAddr string) error {
	peer, err := netip.ParseAddrPort(remoteAddr)
	if err != nil {
		return errPeerForbidden
	}
	addr := peer.Addr().Unmap().WithZone("")
	if addr.IsLoopback() || addr.IsUnspecified() {
		return errPeerForbidden
	}

	localAddrs, err := s.localAddrs()
	if err != nil {
		return fmt.Errorf("list local interface addresses: %w", err)
	}
	for _, local := range localAddrs {
		if local.Unmap().WithZone("") == addr {
			return errPeerForbidden
		}
	}
	return nil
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
		if addr, ok := netip.AddrFromSlice(ip); ok {
			out = append(out, addr.Unmap().WithZone(""))
		}
	}
	return out, nil
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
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

func handleExec[Request any](s *Server, w http.ResponseWriter, r *http.Request, run func(context.Context, Request) (*protocol.ExecResponse, error)) {
	if !requirePostJSON(w, r) {
		return
	}
	var req Request
	body := requestBodyReader{r: r.Body, ctx: r.Context()}
	if err := jsonv2.UnmarshalRead(body, &req, json.DefaultOptionsV1(), jsonv2.RejectUnknownMembers(true)); err != nil {
		if !errors.Is(err, errRequestBodyTimeout) && r.Context().Err() == nil {
			err = fmt.Errorf("%w: invalid JSON", ErrInvalidRequest)
		}
		s.writeMappedError(w, r, err)
		return
	}
	resp, err := run(r.Context(), req)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	launch, initial := any(req).(protocol.ExecRequest)
	if !initial || !resp.Running {
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if err = r.Context().Err(); err != nil {
		s.writeMappedError(w, r, err)
	} else if err = writeJSON(w, http.StatusOK, resp); err == nil {
		err = http.NewResponseController(w).Flush()
		if errors.Is(err, http.ErrNotSupported) {
			err = nil
		}
	}
	if err != nil || r.Context().Err() != nil {
		_, _ = s.runner.ExecKill(context.WithoutCancel(r.Context()), protocol.ExecKillRequest{
			ChatID: launch.ChatID, SessionID: resp.SessionID,
		})
	}
}

func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPut:
		s.handleFilePut(w, r)
	case http.MethodGet:
		s.handleFileGet(w, r)
	default:
		w.Header().Set("Allow", "GET, PUT")
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
	}
}

func (s *Server) handleFilePut(w http.ResponseWriter, r *http.Request) {
	chatID, rawPath, err := parseFileQuery(r)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	body := requestBodyReader{r: r.Body, ctx: r.Context()}
	relPath, written, err := s.ws.WriteFileAtomic(r.Context(), chatID, rawPath, body)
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

	h, err := s.ws.OpenFileForRead(chatID, rawPath)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	defer h.Close()

	if s.onAfterOpenRead != nil {
		s.onAfterOpenRead()
	}

	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(TransferTimeout))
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
		// Abort the chunked response so partial bytes cannot look like a clean EOF.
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
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type")
		return false
	}
	return true
}

type requestBodyReader struct {
	r   io.Reader
	ctx context.Context
}

func (b requestBodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	// The JSON decoder ignores an error accompanying data. A failed body
	// read invalidates the entire request, even if those bytes complete it.
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return 0, fmt.Errorf("%w: %v", errRequestBodyTimeout, err)
	}
	if ctxErr := b.ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	if err == nil || err == io.EOF {
		return n, err
	}
	return 0, fmt.Errorf("%w: read request body: %v", ErrInvalidRequest, err)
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
	return chatIDs[0], paths[0], nil
}

func (s *Server) writeMappedError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrInvalidPath):
		writeError(w, http.StatusBadRequest, "invalid_path")
	case errors.Is(err, ErrNotRegularFile):
		writeError(w, http.StatusBadRequest, "not_regular_file")
	case errors.Is(err, ErrInvalidRequest), errors.Is(err, io.ErrUnexpectedEOF):
		writeError(w, http.StatusBadRequest, "invalid_request")
	case errors.Is(err, ErrSessionNotFound):
		writeError(w, http.StatusNotFound, "session_not_found")
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found")
	case errors.Is(err, errRequestBodyTimeout), errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusRequestTimeout, "request_timeout")
	case errors.Is(err, ErrRunnerClosed), errors.Is(err, context.Canceled), errors.Is(r.Context().Err(), context.Canceled):
		w.Header().Set("Connection", "close")
		writeError(w, http.StatusServiceUnavailable, "service_unavailable")
	case errors.Is(err, os.ErrDeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "input_timeout")
	default:
		s.logger.Error("sandboxd internal error", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error")
	}
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, protocol.ErrorResponse{Error: http.StatusText(status), Code: code})
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(ControlTimeout))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	data, err := json.Marshal(v)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"failed to encode response","code":"internal_error"}` + "\n"))
		return err
	}
	data = append(data, '\n')
	w.WriteHeader(status)
	written, err := w.Write(data)
	if err == nil && written != len(data) {
		return io.ErrShortWrite
	}
	return err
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
