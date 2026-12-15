package sandboxclient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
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
	server, err := sandbox.NewServer(workspace, runner, sandbox.WithAllowSelf(true))
	if err != nil {
		t.Fatal(err)
	}
	return testClient(t, server.ServeHTTP)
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
	count, err := client.Download(ctx, "chat", path, &output, int64(len(data)))
	if err != nil || count != uploaded.Bytes || !bytes.Equal(output.Bytes(), data) {
		t.Fatalf("download: %d bytes %x, %v", count, output.Bytes(), err)
	}
	output.Reset()
	count, err = client.Download(ctx, "chat", path, &output, 4)
	if !errors.Is(err, ErrTooLarge) || count != 4 || output.Len() != 4 {
		t.Fatalf("download with smaller limit: %d bytes, %v", count, err)
	}
}
