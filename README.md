# TaIQ local gateway (Python)

This process runs beside a deployed service. It verifies TaIQ endpoint tokens
locally and streams allowed HTTP requests to a private upstream. DataLab is the
control plane; it need not be reachable for an existing endpoint to serve.

Set `TAIQ_GATEWAY_CONFIG_FILE` to a JSON file (preferred for live token updates)
or `TAIQ_GATEWAY_CONFIG_JSON` to JSON with `upstream_url`, `token_hashes`,
`token_expires`, `allowed_paths`, `cors_origins`, and `upstream_health`.
Only SHA-256 token hashes are provisioned. The public token is supplied as
`Authorization: Bearer <token>` or `x-api-key`. If the upstream has a separate
native key, set `TAIQ_ENGINE_API_KEY` in the gateway's private environment;
the caller's token is then replaced before the upstream request. Bundled TaIQ
inference runtimes instead use `TAIQ_FORWARD_CLIENT_TOKEN=true` because they
verify the same revocable token list themselves. Keep the upstream on loopback
or a private Pod port and expose only this gateway over TLS.

The legacy `TAIQ_BOOTSTRAP_JSON` and `TAIQ_ENGINE_PORT` settings remain valid
for the existing DataLab chart.

Set `TAIQ_GATEWAY_GRPC_PORT` to enable the gRPC listener alongside HTTP. The
Docker image defaults to HTTP 8088 and gRPC 8089. The Bridge service in
`proto/bridge.proto` forwards unary requests and HTTP streams through the same
gateway token and route checks.
