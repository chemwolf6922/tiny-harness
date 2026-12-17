//go:build linux

package store

import "errors"

// ToolRound matches results to a single assistant step, both during journal
// recovery and when assembling model input. Results may span several records.
type ToolRound struct {
	turnID  string
	calls   []ToolCall
	pending map[string]bool
}

func (r *ToolRound) Pending() bool {
	return len(r.pending) != 0
}

func (r *ToolRound) Add(msg Message) error {
	if msg.Role == "tool" {
		if msg.TurnID != r.turnID || len(msg.ToolResults) == 0 || msg.Text != "" {
			return errors.New("invalid tool result message")
		}
		for _, result := range msg.ToolResults {
			if !r.pending[result.CallID] {
				return errors.New("unmatched tool result")
			}
			delete(r.pending, result.CallID)
		}
		if !r.Pending() {
			*r = ToolRound{}
		}
		return nil
	}
	if r.Pending() {
		return errors.New("missing tool results before next message")
	}
	if len(msg.ToolCalls) == 0 {
		return nil
	}
	r.turnID, r.calls = msg.TurnID, msg.ToolCalls
	r.pending = make(map[string]bool, len(r.calls))
	for _, call := range r.calls {
		if call.CallID == "" || r.pending[call.CallID] {
			return errors.New("missing or duplicate tool call ID")
		}
		r.pending[call.CallID] = true
	}
	return nil
}

func (r *ToolRound) interrupted() Message {
	reply := Message{Role: "tool", TurnID: r.turnID}
	for _, call := range r.calls {
		if r.pending[call.CallID] {
			reply.ToolResults = append(reply.ToolResults, ToolResult{
				CallID: call.CallID, Output: "[tool execution interrupted by harness restart]",
			})
		}
	}
	return reply
}
