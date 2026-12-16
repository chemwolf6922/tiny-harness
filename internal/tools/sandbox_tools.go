//go:build linux

package tools

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/protocol"
	"github.com/chemwolf6922/tiny-harness/internal/sandboxclient"
	"github.com/chemwolf6922/tiny-harness/internal/store"
)

type Sandbox interface {
	Exec(context.Context, protocol.ExecRequest) (*protocol.ExecResponse, error)
	ExecInput(context.Context, protocol.ExecInputRequest) (*protocol.ExecResponse, error)
	ExecKill(context.Context, protocol.ExecKillRequest) (*protocol.ExecResponse, error)
	Download(context.Context, string, string, io.Writer) (int64, error)
}

const (
	shell      = "shell"
	shellInput = "shell_input"
	shellKill  = "shell_kill"
	viewImage  = "view_image"
)

// Definitions returns a fresh, deterministic set of model-visible functions.
func Definitions() []llm.Tool {
	return []llm.Tool{
		{
			Name: shell, Description: "Run Bash in the sandbox. Paths default to the current chat workspace. A running command returns a session_id for shell_input or shell_kill.",
			Parameters: []byte(`{
				"type":"object","additionalProperties":false,"required":["cmd"],
				"properties":{
					"cmd":{"type":"string","description":"Bash command to execute."},
					"cwd":{"type":"string","description":"Working directory relative to the chat workspace or absolute under /workspace."},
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
				"properties":{"path":{"type":"string","description":"Image path relative to the chat workspace or absolute under /workspace."}}
			}`),
		},
	}
}

var nonNull = json.UnmarshalFromFunc(func(dec *jsontext.Decoder, _ any) error {
	if dec.PeekKind() == 'n' {
		return errors.New("null tool argument")
	}
	return errors.ErrUnsupported
})

func decode(args string, dst any) bool {
	return json.Unmarshal([]byte(args), dst, json.RejectUnknownMembers(true), json.WithUnmarshalers(nonNull)) == nil
}

func invalidArguments() result {
	return failure("invalid tool arguments")
}

// Decode only public arguments. Chat and call identity and output spooling
// policy belong to the harness, never to the model's argument object.
func (r *Registry) prepare(ctx context.Context, chatID string, call store.ToolCall) (sessionID string, run func() result) {
	switch call.Name {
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
			// Only the sandbox spool filename needs a restricted identifier.
			// Keep the provider's opaque ID for matching the result.
			id := call.CallID
			if protocol.ValidateCallID(id) != nil {
				id = rand.Text()
			}
			return shellResult(r.sandbox.Exec(ctx, protocol.ExecRequest{
				ChatID: chatID, CallID: id, Cmd: args.Cmd, Cwd: args.Cwd, TTY: args.TTY,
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
		return args.SessionID, func() result {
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
		return args.SessionID, func() result {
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

func (r *Registry) image(ctx context.Context, chatID, path string) result {
	image, err := r.media.FreezeImageFrom(ctx, func() ([]byte, error) {
		var src bytes.Buffer
		_, err := r.sandbox.Download(ctx, chatID, path, &src)
		return src.Bytes(), err
	})
	if err != nil {
		return toolFailure(err, "cannot read or freeze image; check the file, format and dimensions")
	}
	return encode(struct {
		Path string `json:"path"`
		store.FrozenImage
	}{path, image}, image.Ref)
}
