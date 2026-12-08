# codex-api

`codex-api` is a small Rust relay for a single ChatGPT Codex subscription. It
exposes a deliberately limited OpenAI-compatible API, uses static downstream
Bearer keys from TOML, and keeps credentials, request accounting, and weekly
quota state in SQLite.

It does not provide registration, login, user management, billing, a
management UI, multi-account scheduling, or transport fallbacks.

## Public API

- `POST /v1/responses` accepts only explicit `"stream": true` and returns a
  Responses SSE stream.
- `POST /v1/chat/completions` accepts non-streaming requests and text-only
  streaming requests, translating the upstream Responses stream into Chat
  Completions JSON or SSE. `response_format` is translated to Responses
  `text.format`. `max_completion_tokens` and `max_tokens` are validated but cannot be enforced by
  the ChatGPT Codex upstream, so it is not forwarded.
- `GET /v1/responses` with WebSocket Upgrade is available when both WebSocket
  configuration switches are enabled. Each downstream socket owns exactly one
  upstream socket and supports sequential `response.create` operations.
- `GET /v1/models` and `GET /v1/models/{model}` expose the currently usable
  Codex models in OpenAI-compatible shapes. Codex metadata such as
  `context_window` is retained on each model object.
- `GET /v1/usage` returns the Codex account's live plan, quota windows, and
  credits. Any configured API key can query it, including keys whose proxy
  quota is exhausted. It does not create request accounting entries.
- `POST /v1/images/generations` and `POST /v1/images/edits` forward native
  Codex image JSON requests, including inline images for edits. After the usual
  OAuth refresh handling, they preserve the upstream status, body, content type,
  and `x-codex-imagegen-request-id`.
  Image requests use the configured API keys but do not check or record quota
  and do not require a `model_prices` entry.
- `POST /v1/audio/speech` sends `input` (up to 4096 characters) to ChatGPT Read
  Aloud and returns MP3. `GET /v1/audio/voices` mirrors the upstream voice catalog,
  including voice IDs, names, descriptions, accents, preview URLs, and the selected
  voice.
- `POST /v1/audio/transcriptions` accepts one multipart `file` (WAV, MP3, MP4/M4A,
  WebM, or Ogg) and returns `{"text":"…"}`. The multipart request is limited to 25 MiB,
  including the form headers. The relay accepts Rakazo's model, voice, and language
  fields for compatibility and uses ChatGPT's defaults.

In Rakazo, select **Self-hosted** (OpenAI-compatible), enter the relay base URL
ending in `/v1` and its static API key, and keep the default models. Audio uses
internal ChatGPT endpoints with the relay's ChatGPT OAuth session. Each audio
operation has 55 seconds after request parsing, including credential refresh.
ChatGPT applies its own availability and usage limits.

All endpoints require:

```text
Authorization: Bearer <configured-static-key>
```

The models endpoint fetches the authenticated Codex catalog and caches a
successful result in memory for one hour. It returns only upstream models with
`visibility = "list"` that also have a local `model_prices` entry. A key below
its soft limit sees that full intersection; a key in fallback state sees only
`fallback_model`; a blocked key sees an empty list. Models queries do not write
request logs or consume quota. An unavailable single model returns
`model_not_found`.

HTTP Responses requests use upstream Responses Lite WebSockets and return the
upstream events as SSE. Chat requests use upstream HTTP/SSE. Downstream
WebSockets use a dedicated upstream WebSocket.

### HTTP Responses sessions

Send a stable `thread_id` header to reuse an upstream connection across HTTP
requests. If it is absent, `session_id` enables reuse instead. Sessions are
isolated by the authenticated API key ID and the selected header name and
value. Requests without either header open a new connection each time.

Clients such as Hermes can send `prompt_cache_key` in the request body to keep
prompt-cache routing stable even across independent connections. When neither
`session_id` nor `session-id` is supplied, the relay also sends that key as the
upstream `session_id` header. This routing hint does not enable stateful session
reuse or serialize independent requests that share a cache key.

A session retains only its latest successful response and materialized history:

- Send the full `input` history, including prior output items, to let the relay
  check for an exact JSON prefix match and send only the new items upstream.
- Alternatively, send that response's `previous_response_id` with only the new
  input items. Older response IDs and IDs from other sessions are rejected with
  HTTP 400 and `param: "previous_response_id"`.
- When effective parameters, tools, or instructions change, the relay starts a
  fresh context with the full history. Each request supplies its own parameters;
  omitted tools or instructions are not inherited from an earlier request.
- A lost connection is rebuilt from the cached history on the next request.
  Cancellation or failure discards the socket and preserves the last successful
  snapshot. A generation that has already been sent is not automatically retried.

Only one request may run per session. An overlapping request returns HTTP 409
with code `session_busy`. Other sessions can run concurrently.

Session snapshots stay in memory, expire after 10 minutes idle, and are limited
to 64 idle sessions and 64 MiB of serialized snapshots. Capacity eviction removes
the least recently used idle sessions; active requests are never evicted. A
snapshot larger than the byte budget is not retained. After eviction or restart,
resend the full history without `previous_response_id` to establish a new session.
These limits are internal defaults, not configuration options.

Request-level Codex headers are carried in each upstream frame's
`client_metadata`; a previous request's turn state is not replayed. Changes to
the remaining handshake headers reconnect and rebuild the context.

## Build and run

The crate requires Rust 1.94 or newer.

```bash
cargo build --release
cp config.example.toml config.toml
CODEX_API_CONFIG="$PWD/config.toml" ./target/release/codex-api serve
```

With Nix flakes enabled, the equivalent package and development workflows are:

```bash
nix build
CODEX_API_CONFIG="$PWD/config.toml" nix run . -- serve
nix develop
```

`nix flake check` builds the package and validates the flake outputs. The
integration suite uses loopback TCP sockets, which the Nix build sandbox
blocks; run `cargo test --all-targets` from `nix develop` instead.

Configuration is loaded once at startup. Restart the process after changing
it. TLS is intentionally outside the service; put it behind a trusted reverse
proxy when exposing it beyond a private network.

Every command resolves the configuration path in this order: an explicit
`--config`, `CODEX_API_CONFIG`, then `/etc/codex-api/config.toml`. For a local
checkout without installing under `/etc`, use:

```bash
export CODEX_API_CONFIG="$PWD/config.toml"
codex-api serve
codex-api logs
codex-api stat [--start-date YYYY-MM-DD] [--end-date YYYY-MM-DD]
codex-api usage
```

`usage` contacts the running relay at `server.listen` (using loopback for
wildcard listen addresses) and authenticates with the first configured API key.
It shows account quota usage percentages, window durations, reset times in the
local timezone, additional limits, and credits when supplied by upstream.
Unlike `stat`, which reports proxy API-key spending from SQLite, `usage` fetches
a fresh account snapshot on each call. OAuth refresh stays in the service so
the CLI does not compete for rotating refresh tokens. Start or upgrade the
relay before using this command.

The upstream usage URL is derived from `upstream.base_url`: a trailing `/codex`
is removed and `/wham/usage` is appended (by default,
`https://chatgpt.com/backend-api/wham/usage`). Custom upstreams must serve that
endpoint too.

`SIGINT` and `SIGTERM` stop new connections and cancel Responses, Chat, Images,
and WebSocket operations that are still awaiting an upstream outcome. Text
outcomes already received from upstream retain their terminal status and usage.
The service waits for ledger writes, connection tasks, and any dispatched OAuth
token rotation to finish before the process exits.

The ChatGPT authentication file has the same token structure as Codex CLI's
`auth.json` and must declare `"auth_mode": "chatgpt"`. On first use of an
account, the relay imports the file into SQLite. On later starts it uses the
saved credentials if the file is missing, and imports the file only when its
`last_refresh` is strictly newer. Rotated access and refresh tokens are stored
atomically in SQLite. The relay leaves the seed file intact.

## Configuration

See [config.example.toml](config.example.toml). Important rules:

- API key IDs and resolved secrets must be non-empty and unique. Set exactly
  one of `secret` or `secret_file` for each key.
- Each key's `max_concurrent_requests` is a positive integer, defaulting to `3`.
  Responses, Chat Completions, and image generation/edit requests share this
  limit across HTTP and WebSocket connections. Extra requests wait in arrival
  order; other keys have independent limits. Streaming requests hold their slot
  until completion or cancellation; idle WebSocket connections hold no slots.
  Model discovery requests do not use generation slots. Queued text requests enter
  the request ledger only after obtaining a slot, and quota is checked then.
- Decimal prices and limits must be quoted strings and non-negative.
- `model_prices` supplies deterministic billing rates and bounds the text models
  this relay may expose or forward. The models API additionally requires the
  model to be visible in the live Codex catalog.
- A model's optional `max_reasoning_effort` caps higher requested levels after
  fallback selection; logs record the effective model and level.
- Omitting `weekly_limit_usd` makes a key unlimited.
- Limited keys get a weekly soft limit (`weekly_limit_usd`) and a hard limit
  (`hard_limit_usd`, default `600.00`). When soft spend is exhausted and
  `fallback_model` is set, requests are rewritten to that model until hard
  spend is reached. Without `fallback_model`, soft exhaustion rejects as before.
- Enabling downstream WebSockets requires `upstream.supports_websockets = true`.
- Unknown fields fail startup, which makes configuration typos visible.

The service creates the SQLite state file with `state.file_mode` and reapplies
that mode on startup. It defaults to `"0600"`; grant access only to trusted
users because the database contains ChatGPT credentials. The service enables
WAL and uses a bounded busy timeout. Run a single service instance against a
state file.

## NixOS module

The flake exports `nixosModules.default`. The module installs the CLI, creates
the default `codex-api` service account, starts `codex-api serve`, and exports
`CODEX_API_CONFIG` to both the service and login sessions. It renders the
non-secret `settings` attribute set with `pkgs.formats.toml`; secret values stay
in agenix or sops-nix files referenced by `upstream.accounts` and `secret_file`.

Add this flake as an input to the NixOS configuration and import its module. An
el2 host module under `~/nix/nixos/hosts/el2/` can use this shape:

```nix
{
  config,
  inputs,
  lib,
  ...
}:
{
  imports = [ inputs.codex-api.nixosModules.default ];

  age.secrets = lib.mkIf config.services.secrets.hasRealFiles {
    codex-api-auth = {
      file = config.services.secrets.filesDir + "/nixos/el2/codex-api-auth.age";
      owner = "codex-api";
      group = "codex-api";
    };
    codex-api-key = {
      file = config.services.secrets.filesDir + "/nixos/el2/codex-api-key.age";
      owner = "codex-api";
      group = "codex-api";
    };
  };

  services.codex-api = {
    enable = true;
    settings = {
      server.listen = "127.0.0.1:8080";
      state.path = "/var/lib/codex-api/state.sqlite3";
      upstream.accounts.default = config.age.secrets.codex-api-auth.path;
      api_keys = [{
        id = "client-a";
        secret_file = config.age.secrets.codex-api-key.path;
      }];
    };
  };
}
```

The NixOS module supplies the current Standard short-context prices for GPT-6.2
Astra and Sol, GPT-6.1 Terra and Sol, GPT-6 Astra, Sol, and Luna, and GPT-5.6 Sol,
Terra, and Luna by default.
Set `settings.model_prices` only when overriding that table deliberately.

If `user` or `group` is changed from `codex-api`, define that account outside
this module and grant it read access to the configured secret files, plus write
access to the configured SQLite path.

### Switch Codex accounts

Declare each account by name in `upstream.accounts` using the runtime path to
its `auth.json` file. Include a `default` account.

```nix
services.codex-api.settings.upstream.accounts = {
  default = config.age.secrets.codex-api-auth.path;
  second = config.age.secrets.codex-api-second.path;
};
```

```bash
codex-api account list
sudo -u codex-api -- codex-api account select second &&
  sudo systemctl restart codex-api.service
```

Run `account select` as the relay's service user to save the selection in
SQLite. `account list` shows the saved selection. The next relay start applies
it to all clients. To return to the original account, select `default` and
restart the relay.

The selected account, refreshed tokens, and shared request ledger are stored in
the same SQLite database. On upgrade, existing credentials become the
`default` account. Rolling back the binary requires a pre-upgrade copy of the
database.

## Requests

Streaming Responses:

```bash
curl -N http://127.0.0.1:8080/v1/responses \
  -H 'Authorization: Bearer sk-local-change-me' \
  -H 'Content-Type: application/json' \
  -H 'thread_id: example-conversation' \
  -d '{"model":"gpt-5.6-luna","input":"Reply with OK.","stream":true}'
```

Non-streaming Chat Completions:

```bash
curl http://127.0.0.1:8080/v1/chat/completions \
  -H 'Authorization: Bearer sk-local-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-5.6-luna","messages":[{"role":"user","content":"Reply with OK."}]}'
```

The Chat compatibility layer supports ordered system, developer, user, and
assistant text; function tools and tool calls; tool results; `tool_choice`;
`parallel_tool_calls`; and `reasoning_effort`. System messages are joined with
newlines and sent as the Responses `instructions` field. Unsupported fields are
rejected instead of being silently dropped. In particular, the private ChatGPT
Codex endpoint rejects Responses `max_output_tokens`, so this relay also rejects
it. Chat `max_completion_tokens` and `max_tokens` are validated but not forwarded.

For WebSocket mode, connect to `ws://host/v1/responses`, provide the same Bearer
header, and send text frames such as:

```json
{
  "type": "response.create",
  "model": "gpt-5.6-luna",
  "input": "Reply with OK."
}
```

WebSocket requests may omit `stream` or set it to `true`.
Only one response may be in flight per connection. Validation and quota errors
are Responses `error` events and leave the socket usable. Malformed JSON is
reported the same way without contacting upstream; binary application frames
close the socket with code 1003.

Upstream `error` and `response.failed` events retain their error code, type,
message, and parameter in Chat Completions responses. Non-streaming requests
return HTTP 502; streams that have already started emit a final `data:` record
containing the error instead of silently closing. By default, Responses
endpoints normalize upstream `server_is_overloaded` and `slow_down` failures
into `response.failed` events with nested `error.headers["Retry-After"]` advice.
The relay preserves valid upstream advice and uses 30 seconds when none is
available. This lets Codex retry capacity failures, including bare `error`
events without an HTTP status. The relay preserves error codes and messages
and forwards other upstream events unchanged. The client controls its retry
budget and decides whether to replay requests.

HTTP Responses requests whose `User-Agent` contains `Hermes` (case-insensitively)
receive these capacity failures as SSE `error` events with a retry delay in
`error.retry_after`.

The service also writes terminal failure metadata (event type, error code, type,
message, and response ID when present) to its standard log. It does not log the
surrounding request or response payload. These details are not stored in SQLite.

## Accounting and weekly limits

The request ledger and weekly limits apply to authenticated text generation.
Speech synthesis and transcription have their own SQLite logs.
Prices are calculated with decimal arithmetic, then rounded half-up once per
request to one nano-USD:

```text
(input - cached_input) * input_rate
+ cached_input * cached_input_rate
+ output * output_rate
```

Rates are USD per million tokens. A limited key is admitted while committed
spend in the current Monday 00:00 UTC window is below its soft
`weekly_limit_usd`. Once soft spend is exhausted, if `fallback_model` is
configured, later requests are rewritten to that model and billed at its rates
until committed spend reaches `hard_limit_usd` (default `600.00`). Past the hard
limit, or past the soft limit when no fallback model is configured, operations
receive `weekly_quota_exceeded`. An admitted request may cross a limit;
concurrent requests observe committed spend only.

The stable read-only SQLite view `request_logs` contains request metadata,
tokens, cost, duration, and status. It never contains prompts, outputs, API key
secrets, ChatGPT account IDs, tokens, or raw errors. Its columns, in order, are:

```text
id
requested_at
api_key_id
model
reasoning_effort
api_protocol
transport
input_tokens
cached_input_tokens
output_tokens
cost_usd
duration_ms
status
http_status
```

`cost_usd` is canonical decimal `TEXT` with exactly nine fractional digits, so
it preserves the ledger's nano-USD precision without a floating-point
conversion.

For interactive inspection, `logs` prints the newest 20 requests by default:

```bash
codex-api logs
codex-api logs \
  --limit 50 \
  --api-key-id client-a \
  --model gpt-5.6-luna \
  --status completed \
  --since 2026-08-10T00:00:00Z \
  --until 2026-08-11T00:00:00Z
```

The filters are combined with AND. `--since` is inclusive and `--until` is
exclusive; both accept RFC3339 timestamps at whole-second precision. Status accepts `started`, `completed`, `incomplete`, `rejected`,
`upstream_error`, `canceled`, and `internal_error`. The compact table shows API
key ID, request time in the system's current time zone, model and reasoning
effort, API protocol and transport, input/cached-input/output tokens in
thousands, exact USD cost, duration, and status. Missing accounting values are
shown as `—`.

`stat` prints every configured API key in configuration order for a UTC date
range. `--start-date` and `--end-date` are inclusive and may be specified
independently; omitted values default to the current week's Monday and Sunday,
respectively. It shows exact spend, the percentage of input tokens served from
cache, and `unlimited`, `available`, `fallback`, or `blocked` status. Cache rate
is shown as `—` when no input tokens were recorded:

```bash
codex-api stat --start-date 2026-08-01 --end-date 2026-08-31
```

Both query commands open the existing state database read-only. They do not
create or migrate a database, initialize ChatGPT credentials, contact the
network, or listen on a port, and their output never includes configured API
key secrets or upstream credentials.

For scripts and custom queries, use the stable `request_logs` view directly:

```bash
sqlite3 ./codex-api.sqlite3 \
  'SELECT requested_at, api_key_id, model, cost_usd, status FROM request_logs ORDER BY id DESC LIMIT 20;'
```

Authenticated speech synthesis and transcription requests that produce an HTTP
response get one row in the `audio_request_logs` table. Each row records the request
time, API key ID, endpoint, duration, and HTTP status. The table stores metadata
only, with no text, recordings, or credentials. Audio usage is outside the text
ledger and weekly limits.

For scripts and custom queries, use the table directly:

```bash
sqlite3 ./codex-api.sqlite3 \
  'SELECT requested_at_ms, api_key_id, endpoint, duration_ms, http_status FROM audio_request_logs ORDER BY id DESC LIMIT 20;'
```

For interactive inspection, use:

```bash
codex-api audio-logs --limit 50
```

## Verification

Offline checks use real TCP transports, temporary file-backed SQLite databases,
and local scripted upstream servers:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

The real subscription contract test is ignored by default because it makes
six billable upstream requests and uses a persistent test database. Its four
HTTP Responses turns cover explicit continuation, full-history reuse, and
context rebuilding on a replacement connection. It checks handshake and prewarm
counts and reports time to the first SSE event:

```bash
cargo test --test live_chatgpt \
  live_chatgpt_contract_supports_responses_chat_and_websocket \
  -- --ignored --exact --nocapture
```

It expects `/home/yifan/.codex-test/auth.json`, uses
`/home/yifan/.codex-test/codex-api.sqlite3`, and never prints credentials or
model output.
