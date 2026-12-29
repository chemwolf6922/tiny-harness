//go:build linux

package tools

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/chemwolf6922/tiny-harness/internal/strictjson"
)

type Sandbox interface {
	Exec(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error)
	ExecInput(context.Context, protocol.ExecInputRequest) (*protocol.ExecResponse, error)
	ExecKill(context.Context, protocol.ExecKillRequest) (*protocol.ExecResponse, error)
	Download(context.Context, string, string, io.Writer) (int64, error)
	Upload(context.Context, string, string, io.ReadCloser) (*protocol.FileUploadResponse, error)
}

// Sender makes one attempt and returns only errors safe to show the model.
type Sender interface {
	SendMessage(ctx context.Context, rootID, text string) error
	SendFile(ctx context.Context, rootID, filename string, data []byte) error
}

const (
	sendFile    = "send_file"
	sendMessage = "send_message"
	shell       = "shell"
	shellInput  = "shell_input"
	shellKill   = "shell_kill"
	viewImage   = "view_image"
)

// Definitions returns a fresh, deterministic set of model-visible functions.
func (r *Registry) Definitions() []llm.Tool {
	definitions := []llm.Tool{
		{
			Name: sendFile, Description: "Send a workspace file to the current thread. PNG, JPEG, WebP and GIF images appear inline.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["path"],
				"properties":{
					"path":{"type":"string","description":"File path relative to the thread workspace or absolute under /workspace."},
					"caption":{"type":"string","description":"Markdown to send as a separate message after the file."}
				}
			}`),
		},
		{
			Name: sendMessage, Description: "Send Markdown to the current thread. Use this for replies; ordinary assistant text is not sent to the user.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["text"],
				"properties":{
					"text":{"type":"string","description":"Markdown message to send."},
					"is_progress":{"type":"boolean","description":"Set to true for an interim update. Defaults to false for a final reply."}
				}
			}`),
		},
		{
			Name: shell, Description: "Run Bash in the sandbox. Paths default to the current thread workspace. A running command returns a session_id for shell_input or shell_kill.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["cmd"],
				"properties":{
					"cmd":{"type":"string","description":"Bash command to execute."},
					"cwd":{"type":"string","description":"Working directory relative to the thread workspace or absolute under /workspace."},
					"tty":{"type":"boolean","description":"Use a pseudo-terminal with merged stdout and stderr."},
					"rows":{"type":"integer","minimum":0,"description":"Initial terminal rows."},
					"cols":{"type":"integer","minimum":0,"description":"Initial terminal columns."},
					"yield_ms":{"type":"integer","minimum":0,"description":"Return control after this many milliseconds, leaving stdin open. Zero waits for exit without a TTY, or 5 seconds with a TTY."},
					"timeout_sec":{"type":"integer","minimum":0,"description":"Total lifetime including time between polls. Zero or omitted means no timeout."}
				}
			}`),
		},
		{
			Name: shellInput, Description: "Write to a running shell session or omit input to poll for unread output and exit status.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["session_id"],
				"properties":{
					"session_id":{"type":"string"},
					"input":{"type":"string","description":"Text or control characters. Include a newline to submit a line."},
					"close_stdin":{"type":"boolean","description":"Close stdin after writing. Non-TTY only; use Ctrl-D in a TTY."},
					"yield_ms":{"type":"integer","minimum":0,"description":"Milliseconds to wait for output or exit. Defaults to 5 seconds."}
				}
			}`),
		},
		{
			Name: shellKill, Description: "Terminate a shell session and return any remaining output and exit status.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["session_id"],
				"properties":{"session_id":{"type":"string"}}
			}`),
		},
		{
			Name: viewImage, Description: "Inspect a workspace image by path instead of printing encoded bytes. Supports JPEG, PNG, GIF (first frame) and static WebP up to 4096 pixels per side. The image is attached after the tool results.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["path"],
				"properties":{"path":{"type":"string","description":"Image path relative to the thread workspace or absolute under /workspace."}}
			}`),
		},
	}
	if r.imageGen.Endpoint != "" {
		definitions = append([]llm.Tool{imageDefinition()}, definitions...)
	}
	if r.search.TavilyAPIKey != "" {
		definitions = append(definitions, searchDefinition())
	}
	return definitions
}

func decode(args string, dst any) bool {
	return strictjson.Unmarshal([]byte(args), dst) == nil
}

func invalidArguments() result {
	return failure("invalid tool arguments")
}

// Decode only public arguments. Chat and call identity and output spooling
// policy belong to the harness, never to the model's argument object.
func (r *Registry) prepare(ctx context.Context, chatID string, call store.ToolCall) (group string, run func() result) {
	switch call.Name {
	case generateImage:
		if r.imageGen.Endpoint == "" {
			return "", func() result { return failure("image generation is disabled") }
		}
		args := imageArguments{Size: "1024x1024", Quality: "high"}
		if !decode(call.Arguments, &args) || strings.TrimSpace(args.Prompt) == "" {
			return "", invalidArguments
		}
		return "", func() result { return r.generateImage(ctx, chatID, args) }
	case webSearch:
		if r.search.TavilyAPIKey == "" {
			return "", func() result { return failure("web search is disabled") }
		}
		var args searchArguments
		if !decode(call.Arguments, &args) || strings.TrimSpace(args.Query) == "" {
			return "", invalidArguments
		}
		return "", func() result { return r.webSearch(ctx, args) }
	case sendFile:
		var args struct {
			Path    string  `json:"path"`
			Caption *string `json:"caption"`
		}
		if !decode(call.Arguments, &args) || args.Path == "" {
			return "", invalidArguments
		}
		return "chat", func() result {
			release, err := store.AcquireMediaSlot(ctx)
			if err != nil {
				return failure(err.Error())
			}
			transfer, cancel := context.WithTimeout(ctx, protocol.FileTransferTimeout)
			data, downloadErr := r.download(transfer, chatID, args.Path)
			if downloadErr == nil {
				err = r.sender.SendFile(transfer, chatID, args.Path, data)
			}
			cancel()
			release()
			if downloadErr != nil {
				return toolFailure(downloadErr, "cannot download workspace file")
			}
			if err != nil {
				return failure(err.Error())
			}
			if args.Caption != nil {
				if err := r.sender.SendMessage(ctx, chatID, *args.Caption); err != nil {
					return failure("file sent; caption: " + err.Error())
				}
			}
			return result{output: `{"sent":true}`}
		}
	case sendMessage:
		var args struct {
			Text       *string `json:"text"`
			IsProgress bool    `json:"is_progress"`
		}
		if !decode(call.Arguments, &args) || args.Text == nil {
			return "", invalidArguments
		}
		return "chat", func() result {
			if err := r.sender.SendMessage(ctx, chatID, *args.Text); err != nil {
				return failure(err.Error())
			}
			return encode(struct {
				Sent       bool `json:"sent"`
				IsProgress bool `json:"is_progress"`
			}{true, args.IsProgress}, "")
		}
	case shell:
		var args struct {
			Cmd        string `json:"cmd"`
			Cwd        string `json:"cwd"`
			TTY        bool   `json:"tty"`
			Rows       int    `json:"rows"`
			Cols       int    `json:"cols"`
			YieldMs    int    `json:"yield_ms"`
			TimeoutSec int    `json:"timeout_sec"`
		}
		if !decode(call.Arguments, &args) || strings.TrimSpace(args.Cmd) == "" || strings.ContainsRune(args.Cmd, 0) ||
			args.Rows < 0 || args.Cols < 0 || args.YieldMs < 0 || args.TimeoutSec < 0 {
			return "", invalidArguments
		}
		return "", func() result {
			// The spool name is local; the provider's ID only pairs tool results.
			return shellResult(r.sandbox.Exec(ctx, protocol.ExecRequest{
				ChatID: chatID, CallID: rand.Text(), Cmd: args.Cmd, Cwd: args.Cwd, TTY: args.TTY,
				Rows: args.Rows, Cols: args.Cols, YieldMs: args.YieldMs, TimeoutSec: args.TimeoutSec,
			}))
		}
	case shellInput:
		var args struct {
			SessionID  string `json:"session_id"`
			Input      string `json:"input"`
			CloseStdin bool   `json:"close_stdin"`
			YieldMs    int    `json:"yield_ms"`
		}
		if !decode(call.Arguments, &args) || protocol.ValidateSessionID(args.SessionID) != nil || args.YieldMs < 0 {
			return "", invalidArguments
		}
		return "shell:" + args.SessionID, func() result {
			return shellResult(r.sandbox.ExecInput(ctx, protocol.ExecInputRequest{
				ChatID: chatID, SessionID: args.SessionID, Input: args.Input, CloseStdin: args.CloseStdin, YieldMs: args.YieldMs,
			}))
		}
	case shellKill:
		var args struct {
			SessionID string `json:"session_id"`
		}
		if !decode(call.Arguments, &args) || protocol.ValidateSessionID(args.SessionID) != nil {
			return "", invalidArguments
		}
		return "shell:" + args.SessionID, func() result {
			return shellResult(r.sandbox.ExecKill(ctx, protocol.ExecKillRequest{ChatID: chatID, SessionID: args.SessionID}))
		}
	case viewImage:
		var args struct {
			Path string `json:"path"`
		}
		if !decode(call.Arguments, &args) || args.Path == "" {
			return "", invalidArguments
		}
		return "", func() result { return r.image(ctx, chatID, args.Path) }
	default:
		return "", func() result { return failure("unknown tool") }
	}
}

func shellResult(resp *protocol.ExecResponse, err error) result {
	if err != nil {
		return toolFailure(err, "sandbox request failed")
	}
	if resp == nil {
		return failure(sandboxclient.ErrInvalidResponse.Error())
	}
	return encode(resp, "")
}

func toolFailure(err error, message string) result {
	if status, ok := errors.AsType[*sandboxclient.HTTPError](err); ok {
		return failure(status.Error())
	}
	for _, kind := range []error{
		context.Canceled, context.DeadlineExceeded,
		sandboxclient.ErrInvalidRequest, sandboxclient.ErrInvalidResponse, sandboxclient.ErrTransport,
	} {
		if errors.Is(err, kind) {
			return failure(kind.Error())
		}
	}
	return failure(message)
}

func (r *Registry) download(ctx context.Context, chatID, path string) ([]byte, error) {
	var src bytes.Buffer
	if _, err := r.sandbox.Download(ctx, chatID, path, &src); err != nil {
		return nil, err
	}
	return src.Bytes(), nil
}

func (r *Registry) image(ctx context.Context, chatID, path string) result {
	image, err := r.media.FreezeImageFrom(ctx, func() ([]byte, error) {
		return r.download(ctx, chatID, path)
	})
	if err != nil {
		return toolFailure(err, "cannot read or freeze image; check the file, format and dimensions")
	}
	return encode(struct {
		Path string `json:"path"`
		store.FrozenImage
	}{path, image}, image.Ref)
}
