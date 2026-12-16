package sandboxclient

import (
	"context"
	"errors"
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

func TestJSONResponses(t *testing.T) {
	const valid = `{"ok":true,"version":"test","disk_free_mb":0}`
	for _, test := range []struct {
		name string
		body string
		want error
	}{
		{"large document", valid + strings.Repeat(" ", 4<<20), nil},
		{"incomplete", `{"ok":`, ErrInvalidResponse},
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
	_, file := client.Download(ctx, "!", "file", io.Discard)
	for name, err := range map[string]error{"call": call, "chat": chat, "input": input, "kill": kill, "file": file} {
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: got %v, want ErrInvalidRequest", name, err)
		}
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

// Closing the writer unblocks Read with EOF rather than an error.
func eofOnClosePipe(t *testing.T) (io.ReadCloser, *io.PipeWriter) {
	source, producer := io.Pipe()
	t.Cleanup(func() {
		source.Close()
		producer.Close()
	})
	return struct {
		io.Reader
		io.Closer
	}{source, producer}, producer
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
					if _, err := io.Copy(io.Discard, req.Body); err == nil {
						t.Error("canceled upload ended as a complete request")
					}
					return
				}
				conn, _, err := http.NewResponseController(writer).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				conn.Close()
			})
			source, producer := eofOnClosePipe(t)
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
	source, producer := eofOnClosePipe(t)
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
	count, err := client.Download(t.Context(), "chat", "large", io.Discard)
	if count != 0 || !errors.Is(err, ErrTooLarge) || !errors.As(err, &status) || status.StatusCode != 413 {
		t.Fatalf("server overflow: %d, %v", count, err)
	}
	count, err = client.Download(t.Context(), "chat", "private", io.Discard)
	if count != 3 || err != ErrTransport {
		t.Fatalf("interrupted download: %d, %v", count, err)
	}
}
