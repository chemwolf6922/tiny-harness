package sandboxclient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandbox"
)

func sandboxClient(t *testing.T) *Client {
	t.Helper()
	workspace, err := sandbox.OpenWorkspace(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { workspace.Close() })
	runner, err := sandbox.NewRunner(workspace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { runner.Close() })
	server, err := sandbox.NewServer(runner, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return testClient(t, func(w http.ResponseWriter, req *http.Request) {
		req.RemoteAddr = "192.0.2.1:1234"
		server.ServeHTTP(w, req)
	})
}

func TestSandboxRejectsInvalidRequests(t *testing.T) {
	client := sandboxClient(t)
	ctx := t.Context()
	_, call := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "!", Cmd: "true"})
	_, chat := client.Exec(ctx, protocol.ExecRequest{ChatID: "!", CallID: "call", Cmd: "true"})
	_, blank := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: " "})
	_, yield := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: "true", YieldMs: -1})
	_, rows := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: "true", Rows: -1})
	_, cols := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: "true", Cols: -1})
	_, input := client.ExecInput(ctx, protocol.ExecInputRequest{ChatID: "chat", SessionID: "!"})
	_, kill := client.ExecKill(ctx, protocol.ExecKillRequest{ChatID: "chat", SessionID: "!"})
	_, file := client.Download(ctx, "!", "file", io.Discard)
	for name, err := range map[string]error{
		"call": call, "chat": chat, "blank": blank, "yield": yield, "rows": rows, "cols": cols,
		"input": input, "kill": kill, "file": file,
	} {
		if status, ok := errors.AsType[*HTTPError](err); !ok || status.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got %v, want HTTP 400", name, err)
		}
	}
}

func TestExecRoundTrip(t *testing.T) {
	client := sandboxClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	result, err := client.Exec(ctx, protocol.ExecRequest{
		ChatID: "chat", CallID: "one", Cmd: "printf test >&2; exit 42",
	})
	if err != nil || result.Running || result.ExitCode == nil || *result.ExitCode != 42 || result.Stderr != "test" {
		t.Fatalf("nonzero exit: %+v, %v", result, err)
	}
	live, err := client.Exec(ctx, protocol.ExecRequest{
		ChatID: "chat", CallID: "two", Cmd: "cat", YieldMs: 10,
	})
	if err != nil || !live.Running || live.SessionID == "" {
		t.Fatalf("start: %+v, %v", live, err)
	}
	input := protocol.ExecInputRequest{ChatID: "other", SessionID: live.SessionID, Input: "hello\n", YieldMs: 100}
	var status *HTTPError
	if _, err := client.ExecInput(ctx, input); !errors.As(err, &status) || status.StatusCode != http.StatusNotFound {
		t.Fatalf("wrong chat: %v", err)
	}
	input.ChatID = "chat"
	output, err := client.ExecInput(ctx, input)
	if err == nil && output.Running && output.Stdout == "" {
		output, err = client.ExecInput(ctx, protocol.ExecInputRequest{ChatID: "chat", SessionID: live.SessionID})
	}
	if err != nil || !output.Running || output.Stdout != input.Input {
		t.Fatalf("input: %+v, %v", output, err)
	}
	final, err := client.ExecKill(ctx, protocol.ExecKillRequest{ChatID: "chat", SessionID: live.SessionID})
	if err != nil || final.Running || final.ExitCode == nil {
		t.Fatalf("kill: %+v, %v", final, err)
	}
}

func TestFileRoundTrip(t *testing.T) {
	client := sandboxClient(t)
	ctx := t.Context()
	const path = "inbox/sample +&?#%.bin"
	data := []byte{0, 1, 2, 0xff, '\n'}
	uploaded, err := client.Upload(ctx, "chat", path, io.NopCloser(bytes.NewReader(data)))
	if err != nil || uploaded.Path != "chats/chat/"+path || uploaded.Bytes != int64(len(data)) {
		t.Fatalf("upload: %+v, %v", uploaded, err)
	}
	var output bytes.Buffer
	count, err := client.Download(ctx, "chat", path, &output)
	if err != nil || count != uploaded.Bytes || !bytes.Equal(output.Bytes(), data) {
		t.Fatalf("download: %d bytes %x, %v", count, output.Bytes(), err)
	}
}

func TestLargeExecInput(t *testing.T) {
	client := sandboxClient(t)
	start, err := client.Exec(t.Context(), protocol.ExecRequest{
		ChatID: "chat", CallID: "count", Cmd: "wc -c", YieldMs: 10,
	})
	if err != nil || !start.Running {
		t.Fatalf("start: %+v, %v", start, err)
	}
	input := strings.Repeat("x", (4<<20)+1)
	resp, err := client.ExecInput(t.Context(), protocol.ExecInputRequest{
		ChatID: "chat", SessionID: start.SessionID, Input: input, CloseStdin: true, YieldMs: 90_000,
	})
	if err != nil || resp.Running || strings.TrimSpace(resp.Stdout) != strconv.Itoa(len(input)) {
		t.Fatalf("count input: %+v, %v", resp, err)
	}
}

type zeros struct{}

func (zeros) Read(buf []byte) (int, error) {
	clear(buf)
	return len(buf), nil
}

func TestLargeFileRoundTrip(t *testing.T) {
	client := sandboxClient(t)
	const size = (100 << 20) + 1
	src := io.NopCloser(io.LimitReader(zeros{}, size))
	result, err := client.Upload(t.Context(), "chat", "file", src)
	if err != nil || result.Bytes != size {
		t.Fatalf("upload: %+v, %v", result, err)
	}
	count, err := client.Download(t.Context(), "chat", "file", io.Discard)
	if err != nil || count != size {
		t.Fatalf("download: %d bytes, %v", count, err)
	}
}

func TestUploadRejectedBeforeSourceIsReady(t *testing.T) {
	client := sandboxClient(t)
	source, _ := eofOnClosePipe(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err := client.Upload(ctx, "chat", "inbox", source)
	var status *HTTPError
	if !errors.As(err, &status) || status.StatusCode != http.StatusBadRequest {
		t.Fatalf("upload to directory: got %v, want HTTP 400", err)
	}
}
