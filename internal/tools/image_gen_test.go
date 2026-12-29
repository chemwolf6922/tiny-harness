//go:build linux

package tools

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"image"
	"image/png"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/chemwolf6922/tiny-harness/internal/config"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

func imageReply(data []byte) string {
	return `{"data":[{"b64_json":"` + base64.StdEncoding.EncodeToString(data) + `","revised_prompt":"private"}]}`
}

func TestImageEdit(t *testing.T) {
	var pngData bytes.Buffer
	if err := png.Encode(&pngData, image.NewGray(image.Rect(0, 0, 4, 3))); err != nil {
		t.Fatal(err)
	}
	paths := []string{"private-first.png", "private-second", "private-third"}
	refs := map[string][]byte{paths[0]: photo(t, 2), paths[1]: pngData.Bytes(), paths[2]: []byte("RIFF\x10\x00\x00\x00WEBPVP8 ")}
	var saved string
	r := registry(t, t.TempDir(), stubSandbox{
		download: func(_ context.Context, chat, path string, dst io.Writer) (int64, error) {
			if chat != "private-chat" || refs[path] == nil {
				t.Error("wrong reference download")
			}
			return io.Copy(dst, bytes.NewReader(refs[path]))
		},
		upload: func(_ context.Context, chat, path string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
			defer src.Close()
			data, err := io.ReadAll(src)
			if chat != "private-chat" || !strings.HasPrefix(path, "outbox/") || !strings.HasSuffix(path, ".png") ||
				!bytes.Equal(data, pngData.Bytes()) {
				t.Error("did not save the original PNG to the current chat's outbox")
			}
			saved = path
			return &protocol.FileUploadResponse{Path: "chats/" + chat + "/" + path, Bytes: int64(len(data))}, err
		},
	})
	r.imageGen = config.ImageGen{Endpoint: "https://test.openai.azure.com", APIKey: "private-key", Deployment: "art"}
	r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		if req.Method != http.MethodPost || req.URL.String() != "https://test.openai.azure.com/openai/deployments/art/images/edits?api-version=2025-04-01-preview" ||
			req.Header.Get("api-key") != "private-key" || req.Header.Get("Authorization") != "" {
			t.Error("wrong edit request or credentials")
		}
		if err := req.ParseMultipartForm(int64(len(refs["private-first.png"]) + pngData.Len())); err != nil {
			t.Error(err)
			return nil, err
		}
		defer req.MultipartForm.RemoveAll()
		for k, v := range map[string]string{"prompt": "combine", "size": "1536x1024", "quality": "medium", "background": "transparent", "n": "1", "output_format": "png"} {
			if req.FormValue(k) != v {
				t.Errorf("wrong edit field %s: %q", k, req.FormValue(k))
			}
		}
		parts := req.MultipartForm.File["image[]"]
		if len(parts) != len(paths) {
			t.Errorf("received %d reference images", len(parts))
			return nil, errors.New("missing images")
		}
		for i, key := range paths {
			file, err := parts[i].Open()
			if err != nil {
				t.Error(err)
				return nil, err
			}
			data, err := io.ReadAll(file)
			file.Close()
			if err != nil || !bytes.Equal(data, refs[key]) || strings.Contains(parts[i].Filename, "private") ||
				parts[i].Header.Get("Content-Type") != http.DetectContentType(refs[key]) {
				t.Errorf("wrong bytes, filename or type for reference %d", i)
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(imageReply(pngData.Bytes())))}, nil
	})
	reply, err := r.Run(t.Context(), "private-chat", step(store.ToolCall{
		CallID: "opaque", Name: generateImage,
		Arguments: `{"prompt":"combine","reference_images":["private-first.png","private-second","private-third"],"quality":"medium","size":"1536x1024","background":"transparent"}`,
	}))
	var result struct {
		Path  string `json:"path"`
		Bytes int    `json:"bytes"`
	}
	if err != nil || len(reply.MediaRefs) != 0 || saved == "" ||
		json.Unmarshal([]byte(reply.ToolResults[0].Output), &result, json.RejectUnknownMembers(true)) != nil ||
		result.Path != saved || result.Bytes != pngData.Len() || strings.Contains(saved, "opaque") {
		t.Fatalf("wrong edit result: %+v, %v", reply, err)
	}
}

func TestImageGenerationDisabledAndInvalidInput(t *testing.T) {
	r := registry(t, t.TempDir(), stubSandbox{
		download: func(_ context.Context, _, path string, dst io.Writer) (int64, error) {
			if path == "unavailable" {
				return 0, errors.New("private download failure")
			}
			return io.Copy(dst, strings.NewReader("not an image"))
		},
	})
	r.transport = searchTransport(func(*http.Request) (*http.Response, error) {
		t.Error("contacted Azure")
		return nil, errors.New("unexpected request")
	})
	for _, def := range r.Definitions() {
		if def.Name == generateImage {
			t.Error("advertised disabled image generation")
		}
	}
	call := store.ToolCall{Name: generateImage, Arguments: `{"prompt":"draw"}`}
	reply, err := r.Run(t.Context(), "chat", step(call))
	if err != nil || !strings.Contains(reply.ToolResults[0].Output, "disabled") {
		t.Fatalf("disabled image generation: %+v, %v", reply, err)
	}
	r.imageGen.Endpoint = "https://test.openai.azure.com"
	for _, args := range []string{
		`{"prompt":" "}`, `{"prompt":"draw","api_key":"private"}`, `{"prompt":"draw","endpoint":"private"}`,
		`{"prompt":"draw","output_path":"test.txt"}`, `{"prompt":"draw","reference_images":null}`,
		`{"prompt":"draw","reference_images":["unavailable"]}`, `{"prompt":"draw","reference_images":[""]}`,
	} {
		call.Arguments = args
		reply, err := r.Run(t.Context(), "chat", step(call))
		if err != nil {
			t.Fatal(err)
		}
		checkFailure(t, reply.ToolResults[0])
	}
	calls := 0
	r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		calls++
		return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody}, nil
	})
	call.Arguments = `{"prompt":"draw","reference_images":["fake.png"]}`
	reply, err = r.Run(t.Context(), "chat", step(call))
	if err != nil || calls != 1 || !strings.Contains(reply.ToolResults[0].Output, "HTTP 400") {
		t.Fatalf("provider format rejection: calls=%d, reply=%+v, err=%v", calls, reply, err)
	}
}

type unexpectedImageBody struct{ t *testing.T }

func (b unexpectedImageBody) Read([]byte) (int, error) {
	b.t.Error("read a rejected image response body")
	return 0, io.EOF
}

func TestImageGenerationFailures(t *testing.T) {
	jpeg := photo(t, 3)
	for _, test := range []struct {
		name    string
		status  int
		body    string
		uploads int
	}{
		{"redirect", 307, "", 0},
		{"rate limited", 429, "", 0},
		{"unavailable", 503, "", 0},
		{"transport", 0, "", 0},
		{"canceled", 0, "", 0},
		{"empty", 200, `{"data":[]}`, 0},
		{"url", 200, `{"data":[{"url":"https://private.invalid"}]}`, 0},
		{"bad base64", 200, `{"data":[{"b64_json":"!"}]}`, 0},
		{"trailing", 200, imageReply(jpeg) + `{}`, 0},
		{"truncated JPEG", 200, imageReply(jpeg[:len(jpeg)-5]), 0},
		{"upload", 200, imageReply(jpeg), 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls, uploads := 0, 0
			r := registry(t, t.TempDir(), stubSandbox{upload: func(_ context.Context, _, _ string, src io.ReadCloser) (*protocol.FileUploadResponse, error) {
				src.Close()
				uploads++
				return nil, errors.New("private upload error")
			}})
			r.imageGen = config.ImageGen{Endpoint: "https://test.openai.azure.com", APIKey: "private-key", Deployment: "art"}
			r.transport = searchTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				calls++
				if test.name == "canceled" {
					cancel()
					return nil, req.Context().Err()
				}
				if test.status == 0 {
					return nil, errors.New("private transport error")
				}
				body := io.NopCloser(strings.NewReader(test.body))
				if test.status != 200 {
					body = io.NopCloser(unexpectedImageBody{t})
				}
				return &http.Response{StatusCode: test.status, Header: http.Header{"Location": {"https://private.invalid"}}, Body: body}, nil
			})
			reply, err := r.Run(ctx, "chat", step(store.ToolCall{Name: generateImage, Arguments: `{"prompt":"draw","output_path":"result.jpeg"}`}))
			if !errors.Is(err, ctx.Err()) || calls != 1 || uploads != test.uploads {
				t.Fatalf("calls=%d uploads=%d err=%v", calls, uploads, err)
			}
			checkFailure(t, reply.ToolResults[0])
			if test.status >= 300 && !strings.Contains(reply.ToolResults[0].Output, "HTTP "+strconv.Itoa(test.status)) {
				t.Error("lost HTTP status")
			}
		})
	}
}
