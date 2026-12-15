package sandboxclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/chemwolf6922/tiny-harness/internal/protocol"
)

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := New()
	client.baseURL = server.URL
	return client
}

func TestHealth(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.RequestURI() != "/health" {
			t.Errorf("unexpected request: %s %s", req.Method, req.URL)
		}
		io.WriteString(writer, `{"ok":true,"version":"test","disk_free_mb":456}`)
	})
	got, err := client.Health(t.Context())
	want := protocol.HealthResponse{OK: true, Version: "test", DiskFreeMB: 456}
	if err != nil || got == nil || *got != want {
		t.Fatalf("Health() = %+v, %v; want %+v", got, err, want)
	}
}

func TestRejectRedirect(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/health" {
			t.Error("followed redirect")
		}
		writer.Header().Set("Location", "/elsewhere?token=private")
		http.Error(writer, "private", http.StatusFound)
	})
	_, err := client.Health(t.Context())
	var status *HTTPError
	if !errors.As(err, &status) || status.StatusCode != http.StatusFound || err.Error() != "sandbox: HTTP 302" {
		t.Fatalf("unexpected redirect error: %v", err)
	}
}

func TestJSONResponseBounds(t *testing.T) {
	const valid = `{"ok":true,"version":"test","disk_free_mb":0}`
	atLimit := valid + strings.Repeat(" ", int(protocol.MaxJSONBodyBytes)-len(valid))
	for _, test := range []struct {
		name string
		body string
		want error
	}{
		{"at limit", atLimit, nil},
		{"over limit", atLimit + " ", ErrTooLarge},
		{"trailing value", valid + `{}`, ErrInvalidResponse},
		{"wrong type", `{"disk_free_mb":"private"}`, ErrInvalidResponse},
		{"null", `null`, ErrInvalidResponse},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
				writer.(http.Flusher).Flush()
				io.WriteString(writer, test.body)
			})
			_, err := client.Health(t.Context())
			if !errors.Is(err, test.want) {
				t.Fatalf("Health() error = %v; want %v", err, test.want)
			}
		})
	}
}

func TestInvalidIDs(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		t.Error("sent a request with an invalid ID")
	})
	ctx := t.Context()
	_, call := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "!"})
	_, chat := client.Exec(ctx, protocol.ExecRequest{ChatID: "!", CallID: "call"})
	_, input := client.ExecInput(ctx, protocol.ExecInputRequest{ChatID: "chat", SessionID: "!"})
	_, kill := client.ExecKill(ctx, protocol.ExecKillRequest{ChatID: "chat", SessionID: "!"})
	_, file := client.Download(ctx, "!", "file", io.Discard, 1)
	for name, err := range map[string]error{"call": call, "chat": chat, "input": input, "kill": kill, "file": file} {
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: got %v, want ErrInvalidRequest", name, err)
		}
	}
}

func TestExecRequestBounds(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		size, err := io.Copy(io.Discard, req.Body)
		if err != nil || size != protocol.MaxJSONBodyBytes {
			t.Errorf("unexpected body size %d, %v", size, err)
		}
		io.WriteString(writer, `{"running":false,"exit_code":0}`)
	})
	input := protocol.ExecInputRequest{ChatID: "chat", SessionID: "session", Input: "\n"}
	encoded, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Input += strings.Repeat("a", int(protocol.MaxJSONBodyBytes)-len(encoded))
	if _, err := client.ExecInput(t.Context(), input); err != nil {
		t.Fatalf("at limit: %v", err)
	}
	input.Input += "b"
	if _, err := client.ExecInput(t.Context(), input); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("over limit: %v", err)
	}
	input.Input = strings.Repeat("<", int(protocol.MaxJSONBodyBytes)+1)
	if _, err := client.ExecInput(t.Context(), input); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized raw input: %v", err)
	}
	command := protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: input.Input[1:], Cwd: "."}
	if _, err := client.Exec(t.Context(), command); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized command and working directory: %v", err)
	}
}

func TestExecInvalidResponse(t *testing.T) {
	for _, body := range []string{
		`{}`, `{"running":true}`, `{"running":true,"session_id":"other"}`,
		`{"running":true,"session_id":"s1","exit_code":0}`,
		`{"running":true,"session_id":"s1","timed_out":true}`,
		`{"running":false,"session_id":"s1","exit_code":0}`,
	} {
		client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
			io.WriteString(writer, body)
		})
		_, err := client.ExecInput(t.Context(), protocol.ExecInputRequest{ChatID: "chat", SessionID: "s1"})
		if !errors.Is(err, ErrInvalidResponse) {
			t.Errorf("response %s: %v", body, err)
		}
	}
}

func TestExecCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	disconnected := make(chan struct{})
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		cancel()
		select {
		case <-req.Context().Done():
			close(disconnected)
		case <-time.After(5 * time.Second):
			t.Error("server did not see the canceled request")
		}
	})
	_, err := client.Exec(ctx, protocol.ExecRequest{ChatID: "chat", CallID: "call", Cmd: "cat"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Exec() error = %v", err)
	}
	select {
	case <-disconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not reach server")
	}
}

type zeros struct{}

func (zeros) Read(buf []byte) (int, error) {
	clear(buf)
	return len(buf), nil
}

func TestUploadBounds(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		count, err := io.Copy(io.Discard, req.Body)
		if err == nil {
			fmt.Fprintf(writer, `{"path":"file","bytes":%d}`, count)
		}
	})
	const limit = protocol.MaxFileUploadBytes
	for _, size := range []int64{limit, limit + 1} {
		src := io.NopCloser(io.LimitReader(zeros{}, size))
		result, err := client.Upload(t.Context(), "chat", "file", src)
		if size == limit && (err != nil || result.Bytes != size) {
			t.Fatalf("at limit: %+v, %v", result, err)
		}
		if size > limit && !errors.Is(err, ErrTooLarge) {
			t.Fatalf("over limit: %+v, %v", result, err)
		}
	}
}

func TestDownloadBounds(t *testing.T) {
	const limit = protocol.MaxFileDownloadBytes
	for _, size := range []int64{limit, limit + 1} {
		client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
			writer.(http.Flusher).Flush()
			io.CopyN(writer, zeros{}, size)
		})
		count, err := client.Download(t.Context(), "chat", "file", io.Discard, limit+1)
		if count != limit || (size == limit && err != nil) || (size > limit && !errors.Is(err, ErrTooLarge)) {
			t.Fatalf("size %d: got %d, %v", size, count, err)
		}
	}
}

func TestUploadErrors(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		io.WriteString(writer, `{"path":"file","bytes":2}`)
	})
	_, err := client.Upload(t.Context(), "chat", "file", io.NopCloser(strings.NewReader("abc")))
	if !errors.Is(err, ErrInvalidResponse) {
		t.Fatalf("wrong byte count: %v", err)
	}
	source := io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(errors.New("private source error")))
	_, err = client.Upload(t.Context(), "chat", "private", io.NopCloser(source))
	if err != ErrTransport {
		t.Fatalf("interrupted upload: %v", err)
	}
}

func TestUploadBlockedRead(t *testing.T) {
	for _, test := range []struct {
		name string
		want error
	}{
		{"cancel", context.Canceled},
		{"disconnect", ErrTransport},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
				if _, err := io.CopyN(io.Discard, req.Body, 1); err != nil {
					t.Error(err)
					return
				}
				if test.want == context.Canceled {
					cancel()
					io.Copy(io.Discard, req.Body)
					return
				}
				conn, _, err := http.NewResponseController(writer).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				conn.Close()
			})
			source, producer := io.Pipe()
			defer producer.Close()
			result := make(chan error, 1)
			go func() {
				_, err := client.Upload(ctx, "chat", "file", source)
				result <- err
			}()
			if _, err := producer.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if err != test.want {
					t.Fatalf("upload error: %v; want %v", err, test.want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("upload blocked on source")
			}
		})
	}
}

func TestUploadEOFOnClose(t *testing.T) {
	source, producer := io.Pipe()
	defer source.Close()
	body := &uploadBody{reader: struct {
		io.Reader
		io.Closer
	}{source, producer}}
	body.closeSource()
	if _, err := body.Read(make([]byte, 1)); err != io.EOF || body.state.Load() != uploadInterrupted {
		t.Fatalf("EOF after interruption: %v, state %d", err, body.state.Load())
	}
}

func TestUploadEarlyResponse(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		if err := http.NewResponseController(writer).EnableFullDuplex(); err != nil {
			t.Error(err)
		}
		writer.Header().Set("Connection", "close")
		io.WriteString(writer, `{"path":"file","bytes":0}`)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	source, producer := io.Pipe()
	defer producer.Close()
	if _, err := client.Upload(ctx, "chat", "file", source); err != ErrInvalidResponse {
		t.Fatalf("acknowledged before EOF: %v", err)
	}
	if _, err := producer.Write([]byte("more")); err != io.ErrClosedPipe {
		t.Fatalf("source not closed: %v", err)
	}
}

func TestDownloadErrors(t *testing.T) {
	client := testClient(t, func(writer http.ResponseWriter, req *http.Request) {
		if req.URL.Query().Get("path") == "large" {
			http.Error(writer, "private", http.StatusRequestEntityTooLarge)
			return
		}
		writer.Header().Set("Content-Length", "5")
		io.WriteString(writer, "abc")
	})
	var status *HTTPError
	count, err := client.Download(t.Context(), "chat", "large", io.Discard, 5)
	if count != 0 || !errors.Is(err, ErrTooLarge) || !errors.As(err, &status) || status.StatusCode != 413 {
		t.Fatalf("server overflow: %d, %v", count, err)
	}
	count, err = client.Download(t.Context(), "chat", "private", io.Discard, 5)
	if count != 3 || err != ErrTransport {
		t.Fatalf("interrupted download: %d, %v", count, err)
	}
}
