# tiny-harness

The current Compose stack starts a non-root harness and a sandbox daemon. The
harness checks its storage and calls `http://sandbox:7331/health` over Docker DNS,
then waits for shutdown. The agent loop and chat integration are not wired up yet.

## Local smoke test

Use a disposable Linux Docker host with Docker Compose v2 or later. The services
publish no ports and have separate egress networks, but **Compose alone does not
block sandbox access to the host, private networks or cloud metadata**. Host
`INPUT` and `DOCKER-USER` rules for `br-th-internal` and `br-th-sandbox` are not
included yet. Do not run untrusted workloads. The fixed bridge names also limit
the stack to one instance per host.

Provide `./config.json` as a regular file owned by UID 1000 with mode `0600`.
An empty JSON object (`{}`) is sufficient for this startup check. Only the
harness mounts the file, read-only. No credentials are needed.

```sh
docker compose config --quiet
docker compose up --build --wait
docker compose logs --follow harness
```

Wait for `harness ready`, then press Ctrl+C to stop following the logs. Run
`docker compose down` to stop the stack and preserve the separate named
volumes for `/data` and `/workspace`.