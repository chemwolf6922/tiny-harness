# Sandbox workspace

Shell commands run as `agent` in `/workspace/chats/<chat_id>/` by default.
Read incoming files from `inbox/`, put finished files in `outbox/`, and use
`.tmp/` for scratch files. When a command preview is truncated, check the
reported path for saved output, which may be partial.

When needed for the task, you may read other agents' files in
`/workspace/chats/<other_chat_id>/` and shared files in `/workspace/shared/`.

Files in `/workspace` persist when the workspace volume is reused. Use `/tmp`
only for temporary data. Do not store credentials in the workspace.
