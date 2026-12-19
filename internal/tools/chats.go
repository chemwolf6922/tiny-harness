//go:build linux

package tools

import "context"

type chat struct {
	ChatID    string `json:"chat_id"`
	Name      string `json:"name,omitempty"`
	Workspace string `json:"workspace"`
	Error     string `json:"error,omitempty"`
}

func (r *Registry) listChats(ctx context.Context) result {
	ids, err := r.media.ChatIDs(ctx)
	if err != nil {
		return toolFailure(err, "cannot list saved chats")
	}
	chats := make([]chat, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return failure(err.Error())
		}
		entry := chat{ChatID: id, Workspace: "/workspace/chats/" + id}
		entry.Name, err = r.sender.ChatName(ctx, id)
		if err != nil {
			entry.Name = ""
			entry.Error = err.Error()
		}
		chats = append(chats, entry)
	}
	return encode(struct {
		Chats []chat `json:"chats"`
	}{chats}, "")
}
