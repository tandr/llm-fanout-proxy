# llm-fanout-proxy

A Go proxy that lets Codex use ChatGPT and other model providers in the same session.
It passes native Responses traffic through and translates Responses to Chat Completions
for providers that need it.

## Run it

With Go 1.24 or newer:

```sh
cp examples/fanout.yaml fanout.yaml
export FANOUT_API_KEY='replace-with-a-local-gateway-key'
export LITHOS_API_KEY='replace-with-your-provider-key'
go run ./cmd/cx-fanout-proxy --config fanout.yaml --check
go run ./cmd/cx-fanout-proxy --config fanout.yaml
```

The example listens on `127.0.0.1:8765` and uses Lithos as its external provider.
Edit [the YAML](examples/fanout.yaml) to use a different provider. Keep API keys in
the environment and put their variable names in `api_key_env`. The gateway key is
separate from the provider keys.

Set the provider's `protocol` to `responses` for passthrough or
`chat_completions` for translation.

Omit `--providers` to serve native ChatGPT and every provider in the YAML.
Use `--providers=openai,lithos` to serve only native ChatGPT and the configured
`lithos` provider, or `--providers=lithos` to serve Lithos alone. Gateway mode
requires the gateway key. If an external provider credential is missing at startup,
its models are omitted and direct requests to it receive a 503.
`--check` also requires credentials for every selected external provider.
`openai` is the selection name for native ChatGPT. Both `openai` and `chatgpt`
are reserved when defining external provider prefixes.

```sh
go run ./cmd/cx-fanout-proxy --config fanout.yaml --providers=openai,lithos
```

`--external-only` serves every configured external provider. Use either
`--providers`, `--external-only`, or `--native-only` for a single invocation.

## Prompt cache rewarming

Rewarming is off unless you set a positive `max_pings` and `interval`.
A provider's defaults go under `native.cache_rewarm` or the corresponding
`providers` entry. The first matching `model_overrides` entry can replace
either setting. Match the upstream model ID without the fanout prefix.
Set `max_pings: 0` to disable rewarming for a model.

```yaml
providers:
  - prefix: openai-api
    base_url: https://api.openai.com/v1
    api_key_env: OPENAI_API_KEY
    protocol: responses
    cache_rewarm:
      interval: 20m
    model_overrides:
      - pattern: your-verified-model
        cache_rewarm:
          max_pings: 2
```

For an external Responses provider, enable rewarming on models that support
`prompt_cache_options.prewarm`. Chat Completions providers cannot enable it.
A ping uses the same model, prompt cache key and upstream credentials as the
real request. The proxy sends it separately from the conversation and requests
no generation and no stored response.

Native ChatGPT uses a separate WebSocket with `generate: false` and preserves
the request's cache options. The backend can accept this request without output.
Its effect on native prompt-cache lifetime is unverified. The interval and ping
count control scheduling only. OpenAI documents cache lifetimes for supported
public API models. [OpenAI prompt caching](https://developers.openai.com/api/docs/guides/prompt-caching)

A completed sample with generated output starts the timer for its conversation
and credential. A new real request replaces the schedule. A matching client
prewarm or Codex cache keepalive postpones the next ping by one interval and
cancels any in-flight ping. It preserves the saved prompt and remaining ping
count. A failed ping ends the schedule. A completed sample can keep its timer
after the client disconnects.

The proxy cancels rewarming and invalidates the saved context when it sees
`/responses/compact`, Codex compaction metadata, or a `compaction_trigger`
input item. Compaction is forwarded normally. Only a fresh completed sample
with generated output can start the timer again. The proxy uses Codex window
metadata when available to reject late work from an older context. Without
window metadata, it can invalidate captured work but cannot identify a later
full request as stale. A purely local compaction produces no wire signal when
it installs the new context.

Rewarming uses in-memory prompts up to 8 MiB and needs a Codex thread or session
ID. An incremental WebSocket request needs a matching parent observed on the
same connection. HTTP continuations, named WebSocket streams, and explicit-only
cache policies are skipped. `/stats` reports attempts, accepted no-output
responses, failures and cancellations. `ws_response_create_received` counts
accepted client WebSocket creates, and
`ws_response_create_generate_false_received` counts those with `generate: false`.
The WebSocket ingress counters exclude pings sent by the proxy.

## Connect Codex

Add this to your Codex `config.toml`:

```toml
[model_providers.fanout]
name = "Fanout"
base_url = "http://127.0.0.1:8765/backend-api/codex"
wire_api = "responses"
requires_openai_auth = true
supports_websockets = false
env_http_headers = { "x-litellm-api-key" = "FANOUT_API_KEY" }
```

From a shell with the same `FANOUT_API_KEY`, start a new session:

```sh
codex -c 'model_provider="fanout"'
```

### With codexx

Build the binary with `go build -o ~/.local/bin/cx-fanout-proxy ./cmd/cx-fanout-proxy`
and put the YAML at `~/.config/fanout.yaml`. Keep `api_key_env: FANOUT_API_KEY`
in the YAML. The launcher generates that key and reads provider exports from
`~/.config/fanout.env` if present. Use mode `0600` for that file.

Run `codexx --fanout`. After replacing the binary or changing transport settings,
run `codexx --fanout app-server daemon restart` and start a new session.

### Native OpenAI only

`cx-fanout-proxy --native-only --config ~/.config/fanout.yaml` accepts native
Codex requests on loopback and connects to `https://chatgpt.com/backend-api/codex`.
Each request supplies its own ChatGPT authorization and account ID. This mode
uses the same YAML as fanout and needs neither the gateway key nor external
provider credentials. Use a separate direct connection for API-key or managed
ChatGPT accounts. To serve only native models with gateway authentication,
use `--providers=openai`.

`codexx` uses `--native-only` for eligible OpenAI sessions when
`~/.config/fanout.yaml` exists. It sets the built-in provider's
`openai_base_url` to the local proxy and disables HTTP request compression.
The OpenAI app-server still uses `openai.sock`.

## Model routing

Unprefixed native model IDs and IDs starting with `chatgpt/` go to ChatGPT.
An ID starting with a configured prefix like `lithos/` goes to that provider,
with the prefix stripped. Each request goes to one upstream. HTTP can switch
upstreams between requests. A WebSocket stays with the upstream selected on
its first request.

The proxy merges model catalogs in the order defined by the YAML, with native
models first. A failed external catalog lookup is omitted, while native and other
working catalogs remain available. External lookups run concurrently with a
shared two-second deadline. If every attempted catalog fails in an external-only
selection, the gateway returns an error with the first failed provider's name.
For external models, `model_overrides` can set context windows or reasoning
levels. Patterns match upstream model IDs, and the first match wins.

For a provider without a model catalog endpoint, set `models: [us.zai.glm-5.3]`
in its provider entry. A nonempty list supplies the catalog using raw upstream
IDs, with the usual provider prefix and model overrides applied. An empty or
omitted list uses upstream discovery.

Use `daybreak: true` to select an advertised Daybreak program when the client
omits `access_programs`. The proxy prefers Blue over Red. Explicit Blue or Red
selections require an exact advertisement by the selected model.
`daybreak: false` disables both automatic and explicit Daybreak selections.
Native and Responses routes also honor advertised explicit Daybreak selections
when the matching rule omits `daybreak`.

Use `daybreak: force` when the endpoint supports Daybreak but may omit it from
its model catalog. This mode still prefers advertised Blue over Red and falls
back to Blue when neither is advertised. It forwards an explicit Blue, Red, or
Standard selection even without matching metadata. The proxy leaves the
advertised capabilities as reported by the provider.

On Chat Completions routes, `daybreak: true` or `daybreak: force` confirms
that the endpoint accepts `access_programs.cyber`. With `true`, the proxy
uses the provider's `/models` response to check each selection, including
explicit Standard. The merged model catalog exposes advertised Cyber programs
for these opted-in Chat Completions models. Without opt-in or when a requested
Daybreak variant is unavailable, the adapter sends the request without the
Daybreak selection. Native and Responses routes preserve explicit Standard.

```yaml
native:
  model_overrides:
    - pattern: your-daybreak-model-id
      daybreak: true
    - pattern: "*"
      daybreak: false
providers:
  - prefix: vendor
    base_url: https://provider.example/v1
    api_key_env: PROVIDER_API_KEY
    protocol: chat_completions
    model_overrides:
      - pattern: your-daybreak-model-id
        daybreak: force
```

## Chat Completions limits

The adapter handles streaming, tool calls, and incremental requests. Its
history cache lives in memory, with a 1 GiB total limit and a 16 MiB limit per
conversation. Response IDs expire after one hour of inactivity. If the proxy
returns `previous_response_not_found`, resend the full context without
`previous_response_id`. Clients that share a gateway key share access to that
cache.

External collaboration calls use plaintext. The adapter rejects encrypted-only
reasoning, opaque compaction, and unsupported hosted tools. It passes custom
tool grammars to the model as instructions.

## Checks

`/health/readiness` checks whether the proxy is up. `/stats` returns history
cache counters.

```sh
go test ./internal/...
go vet ./...
go build ./cmd/cx-fanout-proxy
```
