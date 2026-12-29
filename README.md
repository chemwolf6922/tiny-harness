# tiny-harness

Run a personal AI agent in a Feishu or Lark direct message (DM). Send it a CSV
and ask for a chart, have it run a script, or ask it to send a finished file
back in the same thread.

Two containers run on your machine. **`harness`** connects to the chat and model
APIs, holds the API keys, and saves conversation history. **`sandbox`** runs
shell commands and stores files. The bot opens an outbound WebSocket, so you
don't need a public IP, inbound ports, or a webhook server.

> [!IMPORTANT]
> Only give the bot to people you trust. Each thread has its own history and
> working directory, but all users and threads on one instance share a sandbox.
> The agent can read files from other threads and reach network services
> accessible from the sandbox.

## Before you start

- Install [Docker with Compose](https://docs.docker.com/compose/install/) on a
  host that can run `linux/amd64` containers. Check with `docker compose version`.
- Get an OpenAI API key or an Azure OpenAI deployment and key. Choose a model
  that supports the Responses API and tool calling. Model calls may incur charges.
- Make sure you can create a custom app in your Feishu or Lark workspace.

The [published images](https://github.com/chemwolf6922/tiny-harness/releases)
need only two local files: `docker-compose.yml` and `config.json`. No clone or
local build is required.

## 1. Create the bot

1. Open the [Feishu](https://open.feishu.cn/app) or [Lark](https://open.larksuite.com/app)
   developer console and create a **Custom App**.
2. Under **Features**, add **Bot**. This is the only capability you need.
3. Find the **App ID** and **App Secret** under **Credentials & Basic Info**.
4. Under **Permissions & Scopes**, grant the two required **app identity**
   permissions below. Add optional permissions only for the features you use.
   No group message, group membership, or separate thread permission is needed.

| App identity permission | What it enables |
| --- | --- |
| `im:message.p2p_msg:readonly` | **Required.** [Receive DMs](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive?lang=en-US) and follow-ups in their threads. |
| `im:message:send_as_bot` | **Required.** [Reply in the thread](https://open.feishu.cn/document/server-docs/im-v1/message/reply?lang=en-US) as the bot. |
| `im:message:readonly` | Download attachments and read quoted or forwarded text. |
| `im:resource:upload` (or `im:resource`) | Upload files and images for the bot's replies. |
| `im:message.reactions:write_only` | Show a thinking reaction while working. |

Leave the console open. **Start the harness before saving the event
subscription** so the console can detect the live connection.

## 2. Set up Docker Compose

Create a directory for this instance:

```sh
mkdir tiny-harness-bot
cd tiny-harness-bot
```

Save the following as `docker-compose.yml`:

```yaml
services:
  harness:
    image: ghcr.io/chemwolf6922/tiny-harness/harness:latest
    user: "1000:1000"
    restart: unless-stopped
    read_only: true
    tmpfs: ["/tmp:noexec,nosuid"]
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    volumes:
      - type: bind
        source: ./config.json
        target: /etc/tiny-harness/config.json
        read_only: true
        bind:
          create_host_path: false
      - harness_data:/data
    networks: [harness_internal, harness_egress]
    depends_on:
      sandbox:
        condition: service_healthy

  sandbox:
    image: ghcr.io/chemwolf6922/tiny-harness/sandbox:latest
    user: "1000:1000"
    restart: unless-stopped
    init: true
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    tmpfs: ["/tmp"]
    volumes:
      - sandbox_workspace:/workspace
    networks: [harness_internal, sandbox_egress]

volumes:
  harness_data:
  sandbox_workspace:

networks:
  harness_internal:
    internal: true
    enable_ipv6: false
  harness_egress:
    enable_ipv6: false
  sandbox_egress:
    enable_ipv6: false
```

## 3. Configure the bot and model

Save this as `config.json` beside `docker-compose.yml`. Replace the placeholders
and choose a model available to your account.

```json
{
  "feishu": {
    "domain": "feishu",
    "app_id": "YOUR_APP_ID",
    "app_secret": "YOUR_APP_SECRET"
  },
  "llm": {
    "endpoint": "https://api.openai.com/v1",
    "api_key": "YOUR_OPENAI_API_KEY",
    "model": "YOUR_OPENAI_MODEL_ID"
  }
}
```

- **Lark:** keep the `feishu` section and set `domain` to `"lark"`.
- **Azure OpenAI:** set `llm.endpoint` to `https://YOUR-RESOURCE.openai.azure.com/openai/v1`,
  `llm.api_key` to the resource key, and `llm.model` to your **deployment name**.
  Do not append `/responses`, a deployment path, or `?api-version=...`.
- **Model limits:** `llm.context_window` defaults to `1050000` tokens and
  `llm.max_output_tokens` to `128000`. If your model has different limits, set
  both to match. See the [configuration schema](config.schema.json) for all options.

Keep `config.json` private and readable by the harness user (UID `1000`).
Never commit it or put credentials in chat or the sandbox.

<details>
<summary>Optional: web search and image generation</summary>

Add `search` and/or `image_gen` at the top level of `config.json`, alongside
`feishu` and `llm`. Omit either section to disable that tool.

- `search` enables [Tavily](https://tavily.com/) web search. The sandbox can
  still fetch web pages without a Tavily key.
- `image_gen` enables Azure OpenAI image generation and editing. Supply the
  image resource's **base URL**, key, and deployment name separately, even if
  you use OpenAI for chat.

Example with Lark, Azure OpenAI, and both optional tools:

```json
{
  "feishu": {
    "domain": "lark",
    "app_id": "YOUR_APP_ID",
    "app_secret": "YOUR_APP_SECRET"
  },
  "llm": {
    "endpoint": "https://YOUR-RESOURCE.openai.azure.com/openai/v1",
    "api_key": "YOUR_AZURE_API_KEY",
    "model": "YOUR_CHAT_DEPLOYMENT"
  },
  "search": {
    "tavily_api_key": "YOUR_TAVILY_API_KEY"
  },
  "image_gen": {
    "endpoint": "https://YOUR-IMAGE-RESOURCE.openai.azure.com",
    "api_key": "YOUR_IMAGE_API_KEY",
    "deployment": "YOUR_IMAGE_DEPLOYMENT"
  }
}
```

</details>

## 4. Start the containers

```sh
docker compose config --quiet
docker compose up -d --pull always
docker compose logs -f harness
```

Look for `sandbox ready` followed by `feishu connected` (also for Lark).
Press Ctrl+C to leave the logs. The containers keep running.

## 5. Subscribe to messages and publish the app

1. Return to the developer console. Open **Events & Callbacks > Event Configuration**.
2. Select **Receive events through long connection** (WebSocket) and save.
3. Add the **Receive Message** event (`im.message.receive_v1`). It covers both
   new DMs and replies in a thread.
4. Under **Version Management & Release**, create and publish an app version.
   Limit availability to yourself or trusted users. Get administrator approval
   if your workspace requires it.

## 6. Test the bot

1. Send the bot a DM containing just `/status`. Look for `Sandbox OK: true`.
   This checks the chat connection and sandbox without calling the model.
2. Where the bot replied, send **Run `pwd` in the sandbox and send me the
   output.** This tests the model and shell. Expect a directory under
   `/workspace/chats/` named after the ID shown by `/status`.
3. If you enabled both file download and upload permissions, attach a CSV
   directly and ask the bot to sort it and send it back. The bot doesn't
   download attachments from quoted or forwarded messages.

If `/status` shows `Chat/session:` instead of `Thread root:`, continue in the
DM. That build uses one session per chat. To try the thread workflow below,
[build from source](#build-from-source).

If `/status` gets no reply, check the event subscription, app availability,
and published permissions. If `/status` works but the second test fails,
check the model endpoint, key, and deployment in `config.json`. Use
`docker compose logs -f harness` to see errors.

## Using the bot

The bot handles **DMs only**. It ignores group messages, including @mentions
and commands.

- **Start a new conversation:** send a new top-level DM. Quoting an earlier
  message outside its thread also starts a fresh conversation.
- **Continue a conversation:** open the thread under the original message and
  reply there. The bot sends text, images, and files back to that thread.
  Its default working directory is `/workspace/chats/<thread_root_id>/`.
- **Work in parallel:** different threads can run at the same time. Tasks in
  one thread run in order.

Send a command as standalone text **in the thread you want to control**.
A top-level `/stop` won't cancel a task in another thread.

| Command | Effect |
| --- | --- |
| `/status` | Show the thread root ID, active model, context usage, cache statistics, and sandbox health. |
| `/stop` | Cancel the current task in this thread without discarding queued messages. |
| `/compact` | Wait for earlier tasks in this thread, then summarize completed turns to free context. Compaction also runs automatically. |

## Managing an instance

Run these commands from the same directory as your two files:

| Task | Command |
| --- | --- |
| Check container status | `docker compose ps` |
| Apply changes to `config.json` | `docker compose restart harness` |
| Pull and apply both configured image tags (`latest` by default) | `docker compose up -d --pull always` |
| Stop and remove the containers, keeping your data | `docker compose down` |

`harness_data` holds conversation history and `sandbox_workspace` holds files
under `/workspace`. **`docker compose down -v` deletes both volumes.**
When switching from chat-based to thread-based sessions, start with a fresh
`harness_data` volume. Stopping the old instance and using a new Compose
project name keeps the old volumes intact.

To pin a release, replace `:latest` on both images with the same version tag,
for example `:v0.1.0`.

For a second instance, repeat the setup in a differently named directory with
its own `config.json` and bot app. Compose uses the directory name to separate
networks and volumes. Reusing the same App ID would split incoming events
between the two connections.

## Build from source

To test local code instead of using the published images, use the repository's
[docker-compose.yml](docker-compose.yml) in place of step 2:

```sh
git clone https://github.com/chemwolf6922/tiny-harness.git
cd tiny-harness
```

Create `config.json` as in step 3. Instead of step 4, run:

```sh
docker compose up -d --build
docker compose logs -f harness
```

Once connected, continue with step 5. Run `docker compose up -d --build`
again after changing the source.
