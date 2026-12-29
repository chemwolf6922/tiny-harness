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
need only `docker-compose.yml` and `config.json`. While `latest` points to
`v0.1.0` (one session per DM), [build from source](#docker-commands) for
private threads.

## 1. Set up the Feishu or Lark bot

1. Open the [Feishu](https://open.feishu.cn/app) or [Lark](https://open.larksuite.com/app)
   developer console and create a **Custom App**.
2. Under **Features**, add **Bot**. This is the only capability you need.
3. Find the **App ID** and **App Secret** under **Credentials & Basic Info**.
4. Under **Permissions & Scopes**, grant the first two **app identity** scopes
   for text chat, or one scope per row for all features. No group event,
   membership, or separate thread scope is needed.

| App identity permission | What it enables |
| --- | --- |
| `im:message.p2p_msg:readonly` | **Required.** [Receive DMs](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive?lang=en-US) and follow-ups in their threads. |
| `im:message:send_as_bot` | **Required.** [Reply in the thread](https://open.feishu.cn/document/server-docs/im-v1/message/reply?lang=en-US) as the bot. |
| `im:message:readonly` | [Download attachments](https://open.feishu.cn/document/server-docs/im-v1/message/get-2?lang=en-US) and [read quoted or forwarded text](https://open.feishu.cn/document/server-docs/im-v1/message/get?lang=en-US). |
| `im:resource:upload` (or `im:resource`) | Upload [files](https://open.feishu.cn/document/server-docs/im-v1/file/create?lang=en-US) and [images](https://open.feishu.cn/document/server-docs/im-v1/image/create?lang=en-US) for replies. |
| `im:message.reactions:write_only` | [Add](https://open.feishu.cn/document/server-docs/im-v1/message-reaction/create?lang=en-US) and [remove](https://open.feishu.cn/document/server-docs/im-v1/message-reaction/delete?lang=en-US) the thinking reaction. Without it, tasks still run but log a warning. |

5. In **Events & Callbacks > Event Configuration**, select **Receive events
   through long connection** (WebSocket) and save.
6. Add the **Receive Message** event (`im.message.receive_v1`). It covers both
   new DMs and replies in a thread.
7. Under **Version Management & Release**, create and publish an app version.
   Limit availability to yourself or trusted users. Get administrator approval
   if your workspace requires it.

If the console asks for a live connection before saving, complete steps 2
through 4 below, then finish the subscription once you see `feishu connected`.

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

Startup logs show `sandbox ready` followed by `feishu connected` (also for Lark).

## Sessions and commands

Each top-level DM starts a separate session. Replies in its thread share the
same history and working directory. Group messages are ignored.

| Command | Effect in the current thread |
| --- | --- |
| `/status` | Show model, context usage, and sandbox health. |
| `/stop` | Cancel the active task without clearing the queue. |
| `/compact` | Summarize completed turns to free up context. |

## Docker commands

| Task | Command |
| --- | --- |
| Apply changes to `config.json` | `docker compose restart harness` |
| Update published images | `docker compose up -d --pull always` |
| Build from a checkout using the [repository's Compose file](docker-compose.yml) | `docker compose up -d --build` |
| Stop without deleting history or files | `docker compose down` |

When switching from chat-based sessions to threads, use a fresh `harness_data`
volume. **`docker compose down -v` deletes both history and workspace files.**
