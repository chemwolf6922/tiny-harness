//go:build linux

// Command sandboxd runs Container B's stdlib-only HTTP RPC daemon and provides
// a built-in `sandboxd healthcheck` subcommand for Docker healthchecks.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandbox"
)

const (
	defaultAgentsMDPath       = "/etc/sandbox/AGENTS.md"
	defaultHealthcheckTimeout = 2 * time.Second
	defaultReadHeaderTimeout  = 10 * time.Second
	defaultReadTimeout        = 5 * time.Minute
	defaultIdleTimeout        = 60 * time.Second
	defaultShutdownTimeout    = 5 * time.Second
	defaultMaxHeaderBytes     = 64 << 10
	maxHealthResponseBytes    = 64 << 10
	maxAgentsMDBytes          = 1 << 20
)

type daemonConfig struct {
	addr         string
	workspaceDir string
	allowSelf    bool
	agentsMDPath string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "sandboxd: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "healthcheck" {
		return runHealthcheck(ctx, args[1:], stderr)
	}

	cfg, err := parseDaemonFlags(args, stderr)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	return runDaemon(ctx, cfg, logger, nil)
}

func parseDaemonFlags(args []string, stderr io.Writer) (daemonConfig, error) {
	fs := flag.NewFlagSet("sandboxd", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg daemonConfig
	fs.StringVar(&cfg.addr, "addr", protocol.DefaultSandboxAddr, "TCP listen address")
	fs.StringVar(&cfg.workspaceDir, "workspace", sandbox.DefaultWorkspaceDir, "Workspace root directory")
	fs.BoolVar(&cfg.allowSelf, "allow-self", false, "Allow loopback/self /v1/* requests (local loopback dev mode only)")
	fs.StringVar(&cfg.agentsMDPath, "agents-md", defaultAgentsMDPath, "Optional AGENTS.md template to seed into workspace if missing")

	if err := fs.Parse(args); err != nil {
		return daemonConfig{}, err
	}
	if fs.NArg() > 0 {
		return daemonConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if cfg.allowSelf && !isLoopbackListenAddr(cfg.addr) {
		return daemonConfig{}, fmt.Errorf("-allow-self requires a loopback -addr (e.g. 127.0.0.1:7331), got %q", cfg.addr)
	}
	return cfg, nil
}

func runDaemon(ctx context.Context, cfg daemonConfig, logger *slog.Logger, onReady func(listenAddr string)) error {
	return runDaemonWithListen(ctx, cfg, func(ctx context.Context, addr string) (net.Listener, error) {
		return (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	}, logger, onReady)
}

func runDaemonWithListen(ctx context.Context, cfg daemonConfig, listen func(context.Context, string) (net.Listener, error), logger *slog.Logger, onReady func(listenAddr string)) error {
	ws, err := sandbox.OpenWorkspace(cfg.workspaceDir)
	if err != nil {
		return fmt.Errorf("open workspace: %w", err)
	}
	defer func() {
		if closeErr := ws.Close(); closeErr != nil {
			logger.Error("close workspace failed", "err", closeErr)
		}
	}()

	if err := seedAgentsMD(ws, cfg.agentsMDPath); err != nil {
		return fmt.Errorf("seed AGENTS.md: %w", err)
	}

	runner, err := sandbox.NewRunner(ws)
	if err != nil {
		return fmt.Errorf("create runner: %w", err)
	}
	defer func() {
		if closeErr := runner.Close(); closeErr != nil {
			logger.Error("close runner failed", "err", closeErr)
		}
	}()

	rpcSrv, err := sandbox.NewServer(
		ws,
		runner,
		sandbox.WithAllowSelf(cfg.allowSelf),
		sandbox.WithLogger(logger),
	)
	if err != nil {
		return fmt.Errorf("create rpc server: %w", err)
	}

	ln, err := listen(ctx, cfg.addr)
	if err != nil {
		return fmt.Errorf("listen %q: %w", cfg.addr, err)
	}

	serverCtx, cancelServer := context.WithCancel(ctx)
	defer cancelServer()

	var gate handlerGate
	trackedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !gate.Enter() {
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(defaultShutdownTimeout))
			w.Header().Set("Connection", "close")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"server shutting down","code":"service_unavailable"}` + "\n"))
			return
		}
		defer gate.Leave()
		rpcSrv.ServeHTTP(w, r)
	})

	// WriteTimeout is intentionally left unset so long-running /v1/exec calls
	// with no timeout_sec are not aborted mid-execution; per-response write
	// deadlines are enforced right before writing via http.ResponseController.
	httpSrv := &http.Server{
		Handler:           trackedHandler,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		ReadTimeout:       defaultReadTimeout,
		IdleTimeout:       defaultIdleTimeout,
		MaxHeaderBytes:    defaultMaxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return serverCtx },
	}

	serveErr := make(chan error, 1)
	go func() {
		err := httpSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			serveErr <- nil
			return
		}
		serveErr <- err
	}()

	logger.Info("sandboxd listening", "addr", ln.Addr().String(), "workspace", ws.RootDir(), "allow_self", cfg.allowSelf)
	if onReady != nil {
		onReady(ln.Addr().String())
	}

	select {
	case err := <-serveErr:
		gate.Close()
		cancelServer()
		_ = httpSrv.Close()
		gate.Wait()
		return err
	case <-ctx.Done():
		gate.Close()
		cancelServer()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		shutdownErr := httpSrv.Shutdown(shutdownCtx)
		if shutdownErr != nil {
			_ = httpSrv.Close()
		}
		// Wait for Serve and all admitted in-flight handlers (including file
		// upload cleanup) to finish before closing runner and workspace.
		srvErr := <-serveErr
		gate.Wait()
		if shutdownErr != nil {
			return fmt.Errorf("shutdown http server: %w", shutdownErr)
		}
		return srvErr
	}
}

type handlerGate struct {
	mu      sync.Mutex
	closing bool
	wg      sync.WaitGroup
}

func (g *handlerGate) Enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closing {
		return false
	}
	g.wg.Add(1)
	return true
}

func (g *handlerGate) Leave() {
	g.wg.Done()
}

func (g *handlerGate) Close() {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()
}

func (g *handlerGate) Wait() {
	g.wg.Wait()
}

func seedAgentsMD(ws *sandbox.Workspace, srcPath string) error {
	if srcPath == "" {
		return nil
	}
	f, err := os.Open(srcPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	_, err = ws.SeedFileIfMissing("AGENTS.md", f, maxAgentsMDBytes)
	return err
}

func runHealthcheck(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var addr string
	var timeout time.Duration
	fs.StringVar(&addr, "addr", protocol.DefaultSandboxAddr, "sandboxd listen address to probe")
	fs.DurationVar(&timeout, "timeout", defaultHealthcheckTimeout, "healthcheck HTTP timeout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if timeout <= 0 {
		return fmt.Errorf("timeout must be positive, got %v", timeout)
	}

	targetURL, err := healthcheckURL(addr)
	if err != nil {
		return err
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return fmt.Errorf("build healthcheck request: %w", err)
	}

	client := &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects are not allowed")
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("healthcheck request failed: %w", err)
	}
	defer resp.Body.Close()

	var body bytes.Buffer
	if _, err := sandbox.CopyBounded(&body, resp.Body, maxHealthResponseBytes); err != nil {
		return fmt.Errorf("read healthcheck body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unhealthy HTTP status %d", resp.StatusCode)
	}

	var hr protocol.HealthResponse
	if err := json.Unmarshal(body.Bytes(), &hr); err != nil {
		return fmt.Errorf("decode healthcheck response: %w", err)
	}
	if !hr.OK {
		return errors.New("sandboxd reported ok=false")
	}
	return nil
}

func healthcheckURL(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid -addr %q: %w", addr, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return "", fmt.Errorf("invalid port in -addr %q", addr)
	}
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	u := &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, port),
		Path:   "/health",
	}
	return u.String(), nil
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Unmap().IsLoopback()
}
