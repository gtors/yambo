# yambo Architecture

## 1. Overview and goals

**yambo** is a Telegram bot framework for Rust with a declarative YAML specification.
It takes the low-code ideas of [openbots](https://github.com/g4s8/openbots)
(cloned in `openbots/` as a Go reference) and combines them with Ansible-like
flexibility for data work.

The core idea: in openbots, external data is a side effect of a handler (an inline
HTTP fetch). In yambo, **data is a first-class entity** — a bot spec declares
datasources with named parameterized operations, composes them into pipelines,
and binds pipelines to user-facing triggers.

Goals:

- Entire bot in one YAML file; no Rust required to build a bot.
- **Datasources**: named connections to external resources — PostgreSQL, HTTP APIs,
  LLM providers, system executables — each with named, parameterized operations.
- **Pipelines**: linear step sequences that pull from datasources, transform and
  combine data, and render the final reply.
- Ansible-like knobs: `when` conditions, retries with backoff, timeouts, TTL caching,
  error policies.
- Transport-agnostic core: Telegram is pluggable.

## 2. Locked design decisions

| Decision | Choice | Rationale |
|---|---|---|
| Transport | `trait Transport` in core; teloxide (Bot API) adapter first; ferogram (MTProto) adapter in Phase 2 | Bot API is battle-tested and deploys with a single token. Ferogram's userbot mode (posting to personal chats/channels) is the reason to add it later — without coupling the core to an unstable MTProto API. |
| LLM provider | OpenAI-compatible API only | Covers OpenAI, Anthropic-compatible gateways, Ollama, vLLM. One request shape to maintain. |
| Process model | One bot = one YAML = one process | Simple ops model; multi-bot is a Phase 3 idea. |
| Persistence | Pluggable `StateStore` (memory / sqlite / postgres) | Persistence is infrastructure, not an application datasource; backends are configured separately from `datasources`. |
| Dispatch | First-match-wins in handler order; fallback (`"*"`) always evaluated last | Predictable for pipeline handlers; running several pipelines per update is almost never desired. (openbots runs all matches — we diverge deliberately.) |
| Pipeline shape | Linear steps by default; DAG mode activates when any step declares `depends_on` (Airflow-style `trigger_rule`: `all_success`/`all_done`/`one_failed`) | Linear covers the vast majority of cases; DAG is opt-in per pipeline, not a separate model. |
| Parse mode | Legacy `Markdown` default | Much simpler escaping; MarkdownV2 in Phase 2. |
| Env interpolation | Fail-fast: missing `${VAR}` is a load error naming the variable | Silent empty values are a footgun for credentials. |
| Spec validation | Collect all errors, report with entity paths | One editing round-trip instead of whack-a-mole. |
| exec security | argv arrays only, never a shell | Shell string interpolation is an injection vector. |
| Secrets | Load-time expansion from the environment (`${VAR}`) or from Vault (`${secret.NAME}`); **runtime** reads are an explicit `vault` datasource | Secrets never enter the runtime template context by accident: the load-time expansion keeps them in datasource configs, and a runtime read is a visible step whose output the author chose to expose. The token is never logged. |
| LLM role | Terminal formatting/summarization step | Data from databases goes into prompts (prompt-injection surface); the LLM must never control pipeline flow. |
| Templating | minijinja only | One engine for params, prompts, `when`, replies; Jinja2-compatible. |
| Datasource packaging | One cargo feature per datasource type (`postgres`, `http`, `file`, …) plus `full` | A bot needs a handful of connection types; the rest are dead weight in the build and the binary. The spec still parses — a type without its feature is a validation error, never a silent no-op. |
| Event triggers | A separate `events` section (amqp / nats / kafka), not handlers | A broker message carries no user, chat or update: it needs its own context (`event.payload`) and its own lifecycle (a long-running consumer). Faking an update would force meaningless `user`/`message` semantics into the spec. |
| Outbound HTTP | Endpoint paths stay relative to `base_url`; a rendered absolute URL needs `allow_absolute: true` on the endpoint, and redirects stay inside the same origin unless that opt-in is set | A templated path is user-influenced: without the guard it is an SSRF primitive against cloud metadata endpoints and internal services. |
| Response bounds | HTTP-ish datasources read at most 8 MiB per response and honor their `timeout`; exec pipes are capped and the child is killed on overflow | An unbounded body or a silent server must fail one step, not take the process down. |
| Import boundary | `import` / `!include` paths must resolve inside the root spec directory; `bot.imports.allow_outside: true` opts out | A spec is a bundle; without the boundary an import path is a file-read primitive for anyone who can edit the spec. |
| Offline validation | `validate` opens no connection: secrets are fetched only when the spec references `${secret.NAME}` | Validation runs in CI and on untrusted specs; it must not touch the network or spend a Vault token. |

## 3. Components

```
┌───────────────┐   ┌──────────────────┐
│  yambo (bin)  │──▶│  yambo-teloxide  │      Telegram (Bot API)
│  CLI + wiring │   │ Transport adapter│◀──── long polling
└───────┬───────┘   └────────┬─────────┘
        │                    │ trait Transport
        ▼                    ▼
┌─────────────────────────────────────────┐
│                yambo-core               │
│   spec/ ── validation ── runtime wiring │
│   dispatch ─▶ engine ─▶ ds/ registry    │
│   expr (minijinja), cache, state        │
└─────────────────────────────────────────┘
        │             │            │
    postgres       http/llm        exec
    (sqlx)         (reqwest)   (tokio::process)
```

Crate dependency direction: `yambo (bin) → yambo-teloxide → yambo-core`.

Core module map:

| Module | Responsibility |
|---|---|
| `spec/` | YAML → typed model (`serde` + `deny_unknown_fields` + `schemars`), env expansion, imports, cross-reference validation |
| `expr` | minijinja wrapper: `render`, `eval_bool`, `check_template` |
| `filters` | Template filters: `tojson`/`fromjson`, `tg_escape*` and the Ansible helpers (`combine`, `dict2items`, `regex_*`, `ternary`, …) |
| `engine` | Pipeline executor: steps, `when`, retry, timeout, `on_error`, `always` steps, output selection |
| `cache` | In-memory TTL cache keyed by `(datasource, operation, rendered inputs)` — per kind: params, the rendered http request, the redis command, the s3 key or prefix, LLM messages with overrides, lua/wasm script and input |
| `ds/` | `trait Datasource` + registry; impls: `postgres`, `mysql`, `sqlite`, `clickhouse`, `http`, `llm`, `exec`, `redis`, `s3`, `plugin`, `file`, `prometheus`, `influxdb`, `vector`, `smtp`, `imap`, `vault` |
| `dialog` | Dialog runtime: serializable per-chat FSM state, answer validators, expiry |
| `schedule` | Cron scheduler entries (croner, local time), due collection, wake computation; missed runs do not fire |
| `events` | Broker consumers (AMQP/NATS/Kafka): one task per event source, reconnect on failure |
| `limits` | Per-user token-bucket limiter (bounded memory, notice de-duplication) and the concurrency limits (run slots, per-datasource semaphores) |
| `pacing` | `PacedTransport`: per-chat and global outbound pacing, chunk pacing, bounded `retry_after` retries |
| `transport` | `trait Transport` + incoming/outgoing update types |
| `state` | `trait StateStore` + backends: memory, `SqlStateStore` (sqlite/postgres over `AnyPool`, one portable schema, dialogs as JSON blobs) |
| `dispatch` | Update → handler matching (first-match-wins), access control, dialog intercept, reply/progress flow, scheduled and event runs, pipeline hooks |
| `runtime` | Wiring: load spec → init datasources → polling loop with scheduler wake timer, event consumers, SIGHUP reload |

## 4. Spec model

The whole spec is one YAML document (splittable across files via `!include`)
with `version: 1`. All structs use `deny_unknown_fields` and derive a JSON
Schema (exposed via `yambo schema`) so yaml-language-server can validate and
autocomplete specs in an IDE.

The user-facing configuration reference lives under
[`docs/config/`](config/bot_config.md); this section summarizes the entities
for implementers. Dialogs (multi-step parameter collection) are declared
under `dialogs:`, bound to handlers via `dialog:`, run as a per-chat FSM in
`StateStore`, and feed their answers into the handler's pipeline `args`.

### 4.1 Datasources

Every datasource exposes one map of named actions (`actions: name → action`); a
step names the action it calls (`action: <name>`). The action shape depends on
the type:

| type | Fields | Defaults |
|---|---|---|
| `postgres` | `dsn`, `pool { max }`, `timeout`, `actions: name → { sql, params: [names], cache { ttl } }` | `pool.max = 5`, `timeout = 10s` |
| `http` | `base_url`, `headers {}`, `timeout`, `actions: name → { method, path, query {}, headers {}, body?, extract?, cache }` | `method = GET`, `timeout = 10s` |
| `llm` | `provider: openai-compatible`, `base_url`, `api_key`, `model`, `defaults { temperature, max_tokens }` | — |
| `exec` | `argv: [...]`, `env {}`, `cwd?`, `timeout`, `allow_fail` | `timeout = 30s`, `allow_fail = false` |
| `file` | `root?`, `max_bytes`, `actions: name → { path, format }` | `max_bytes = 10 MiB` |
| `prometheus` | `url`, `username?`, `password?`, `timeout`, `actions: name → { query, time?, start?, end?, step? }` | `timeout = 10s` |
| `influxdb` | `url`, `token?`, `org?`, `timeout`, `actions: name → { query }` | `timeout = 10s` |
| `vector` | `provider: qdrant\|chroma`, `url`, `collection`, `api_key?`, `embedding?`, `timeout`, `actions: name → { op, top_k? }` | `timeout = 10s` |
| `smtp` | `host`, `port`, `username?`, `password?`, `from`, `tls`, `timeout`, `actions: name → { to [], cc [], bcc [], subject, body, html }` | `port = 587`, `tls = starttls` |
| `imap` | `host`, `port`, `username`, `password`, `tls`, `timeout`, `actions: name → { mailbox?, limit?, unread_only?, body? }` | `port = 993`, `tls = implicit` |
| `vault` | `url`, `token`, `mount`, `timeout`, `actions: name → { path, key? }` | `mount = secret`, `timeout = 10s` |

Also available: `mysql`, `sqlite`, `clickhouse`, `redis`, `s3`, `plugin` — see
[config/datasources.md](config/datasources.md) for the full reference.

`params` names map positionally to SQL placeholders (`$1, $2, ...`).
`extract` on HTTP endpoints is a JSON Pointer into the response body.
Env expansion `${VAR}` / `${VAR:-default}` runs over all string values at load time.

Each datasource type is behind its own cargo feature (`postgres`, `http`,
`file`, …) plus `full`; the `yambo` binary ships with `full`. The spec always
parses, but a type without its feature is rejected by validation.

### 4.2 Pipelines and steps

`PipelineSpec`:

| Field | Meaning | Default |
|---|---|---|
| `description` | Documentation string | — |
| `timeout` | Whole-pipeline deadline | `2m` |
| `on_error` | `notify` / `abort` / `continue` | `notify` |
| `output` | Step id whose output is the final reply; default: last `template` step | last `template` step |
| `steps` | Linear list of `StepSpec` | — |

`StepSpec`:

| Field | Meaning | Default |
|---|---|---|
| `id` | Unique step id, used as `steps.<id>` in templates | required |
| `when` | minijinja boolean expression; skip step when falsy | — |
| `retry` | `{ attempts, backoff, max_backoff }` exponential backoff | `attempts = 1` |
| `timeout` | Per-step deadline | datasource timeout |
| `cache` | `{ ttl }` — overrides datasource-level cache | — |
| `always` | Run the step even when the pipeline is already failing | `false` |

Step kinds (exactly one per step):

| Kind | Fields | Calls |
|---|---|---|
| `query` (postgres) | `datasource`, `action`, `params {}` | named SQL query |
| `endpoint` (http) | `datasource`, `action`, `args {}` | named HTTP endpoint |
| `action` (file, prometheus, influxdb, vector, smtp, imap) | `datasource`, `action`, `params {}` | named datasource operation |
| `llm` | `datasource`, `messages [{role, content}]`, `overrides {}` | chat completion |
| `exec` | `datasource`, `args []` | system binary (argv append) |
| `template` | `template` | render only, no datasource |

### 4.3 Handlers and triggers

`HandlerSpec`: `on` (trigger), `description?`, action (`pipeline` with `args {}`, or
static `reply`), `progress?`, `context { set | delete }`, `state { set, delete }`,
`access?`.

Triggers — exactly one base trigger, optionally combined with conditions:

| Trigger | YAML | Semantics |
|---|---|---|
| command | `command: report` (string or list) | `/report` |
| text | `text: "..."` (string or list) | exact message match |
| regex | `regex: "..."` | regex over message text |
| callback | `callback: "data"` | inline-button `callback_data` |
| fallback | `"*"` | evaluated last, only if nothing matched |

Conditions: `context` (per-chat mode string), `state` (list of `{ key, present?, eq?, neq? }`).
`access`: `admins` / list of user ids; checked before execution, denial answers with
`bot.default_reply` (if configured) and logs.

### 4.4 Persistence

```yaml
persistence:
  backend: memory        # memory | sqlite | postgres 
```

### 5.5 Plugins

```yaml
plugins:                 # named plugin definitions (JSON-lines subprocesses)
  orders:
    command: ["python3", "/srv/plugins/orders.py", "--serve"]
    env: { RUST_LOG: warn }
```

A `type: plugin` datasource either references a registry entry
(`plugin: <name>`) or carries its command inline. The registry keeps the
command in one place when several datasources share the same extension.

### 4.6 Event triggers

```yaml
events:
  orders:
    type: kafka              # amqp | nats | kafka
    brokers: localhost:9092
    topic: orders
    group: yambo
    pipeline: on_order
    chat: -100123456789      # optional
    filter: "{{ event.payload.type == 'created' }}"   # optional
    args: {}
```

Each event source starts a consumer task in the current spec generation (it
is stopped on a SIGHUP reload). Every message runs the pipeline with the
payload under `event.payload`; the run context has no user or message, like
a scheduled run. The output is delivered to `chat` when one is configured.

A message is acknowledged only when its pipeline succeeded: AMQP `ack`s and
otherwise `nack`s without requeue, Kafka commits the offset manually
(`enable.auto.commit` off) and only on success — on failure it commits
nothing and stops the consumer, so the message is redelivered after a
restart instead of being skipped, unless the source sets `on_failure: skip`
and the failed offset is committed on purpose — NATS is core at-most-once
and logs failures. One source is consumed sequentially. See
`docs/config/bot_config.md#delivery-semantics`.

### 4.7 Full example

```yaml
version: 1

bot:
  token: ${TELEGRAM_BOT_TOKEN}
  parse_mode: markdown
  access:
    admins: [123456]

datasources:
  analytics:
    type: postgres
    dsn: ${ANALYTICS_DSN}
    actions:
      active_users:
        sql: |
          SELECT date_trunc('day', created_at) AS day, count(*)::int AS cnt
          FROM users WHERE created_at >= $1 AND created_at < $2
          GROUP BY 1 ORDER BY 1
        params: [from, to]

  brain:
    type: llm
    provider: openai-compatible
    base_url: https://api.openai.com/v1
    api_key: ${OPENAI_API_KEY}
    model: gpt-4o-mini
    defaults: { temperature: 0.3, max_tokens: 1000 }

  proc:
    type: exec
    argv: ["/usr/bin/uptime"]
    timeout: 5s

pipelines:
  weekly_report:
    description: Weekly activity summary
    timeout: 2m
    on_error: notify
    steps:
      - id: users
        datasource: analytics
        action: active_users
        params: { from: "{{ args.from }}", to: "{{ args.to }}" }
        retry: { attempts: 3, backoff: 2s }
        cache: { ttl: 10m }
      - id: summary
        datasource: brain
        messages:
          - role: system
            content: "You are an analyst. Summarize metrics briefly."
          - role: user
            content: "Activity: {{ steps.users.rows | tojson }}"
      - id: render
        template: |
          📊 *Report {{ args.from }} — {{ args.to }}*

          {{ steps.summary.text }}

handlers:
  - on: { command: report }
    description: Weekly report
    pipeline: weekly_report
    args: { from: "{{ args_from_user }}" }
    access: admins
    progress: "⏳ Building the report..."
  - on: { command: uptime }
    pipeline: uptime_check
  - on: "*"
    reply: { text: "Unknown command. Try /report" }
```

## 5. Runtime data flow

```
update ──▶ Transport (long polling)
       ──▶ dispatch: match triggers in order (first-match-wins; fallback last)
       ──▶ access check (deny → default_reply + log)
       ──▶ handler: static reply | pipeline
       ──▶ pipeline: build context {args (rendered), user, state, steps: {}}
       ──▶ run steps: when → render params → (cache?) → datasource call → record output
                      (retry/backoff/timeout per step; on_error policy on failure)
       ──▶ output: render final template step (or `output:` step)
       ──▶ transport: send progress message (if configured) → edit_text with the final
                      output (or the error text when on_error: notify)
       ──▶ after success: apply handler state/context changes
```

Updates of one chat are serialized: `dispatch` holds a per-chat lock for the
whole update (message, callback, dialog answer, scheduled delivery), so
state and context transitions, dialog steps and the reply guard of one chat
can never interleave. Different chats stay fully parallel; the lock map is
pruned once it grows past 4096 idle chats.

Run context tree (a `serde_json::Value`, visible to all templates):

```json
{
  "args":    { "...handler args, later dialog answers..." },
  "user":    { "id": 1, "username": "alice", "first_name": "Alice",
               "chat_id": 1, "is_admin": true },
  "message": { "text": "...", "command": "report", "command_args": "..." },
  "state":   { "...per-chat state map..." },
  "steps":   { "<step id>": { "...step output..." } },
  "run_id":  "run-18f3a9b2c1d0e5f70",
  "lang":    "ru",
  "vars":    { "...bot-level constants..." },
  "event":   { "name": "...", "source": "...", "id": "...",
               "payload": { "...broker message..." } }
}
```

Every update (and schedule fire) gets a `run_id`, which is also the root
tracing span field — all log lines of one run carry it, and templates can
echo it back to users for issue correlation. Dialogs additionally get a
stable `dialog_id` across their updates (logged on dialog operations).
Event runs (broker messages) carry the payload under `event.payload` instead
of a user message.

Step output shapes:

| Step kind | Output (`steps.<id>`) |
|---|---|
| query (postgres) | `{ rows: [{col: value}...], rows_affected }` |
| endpoint (http) | `{ status, body (json or text), headers }` |
| llm | `{ text, usage: { prompt_tokens, completion_tokens } }` |
| exec | `{ stdout, stderr, exit_code }` |
| template | rendered string |

## 6. Templating

- Engine: minijinja, one shared environment.
- Template sites: step `params`/`args`, LLM `messages[].content`, `when` conditions,
  `template` steps, handler `args`, static reply text, `progress` text.
- Built-in filters: `tojson`, `tg_escape` (escapes underscore, asterisk and bracket
  characters for legacy Markdown), `truncate`.
- `when` is a minijinja expression evaluated as a boolean.
- A template render failure is a step error (subject to the step's retry/on_error).

## 7. Transport abstraction

`trait Transport` (async, dyn-safe) is the entire Telegram surface the core sees:

- Incoming: `Update::Message { text, command?, from { id, username, first_name }, chat { id } }`,
  `Update::Callback { data, msg_id, from, chat }`.
- Outgoing: `send_text(chat, text, parse_mode, markup?) -> msg_id`,
  `edit_text(chat, msg_id, text)`, `answer_callback(id, text?, alert?)`,
  `delete(chat, msg_id)`.

Adapter responsibilities (yambo-teloxide):

- Long polling, type mapping.
- Outgoing text longer than ~4000 chars is chunked at line boundaries.
- Legacy `Markdown` parse mode by default.
- Progress flow: handler sends the `progress` message; the pipeline result (or error
  notice) is delivered as `edit_text` of that message.

## 8. State and persistence

- `trait StateStore { load_state(chat) -> Map; try_load_state(chat) -> Option<Map>;
  mutate_state(chat, set, delete) }`.
  Effect writes go through `mutate_state(chat, set, delete)`, which touches only
  the keys a run actually changed (per-key upsert in one transaction on
  sqlite/postgres), so concurrent runs cannot clobber each other; a failed
  read (`try_load_state` -> `None`) skips the write instead of wiping the
  state of the chat.
- Per-chat `context` is a single string slot (openbots-compatible semantics);
  handlers can require/set/delete it.
- `state.set` values are rendered as templates; `state.delete` removes keys.
- Handler state/context changes apply **after** the pipeline/reply succeeds.

## 9. Security model

1. **No shell for exec** — argv arrays only; prevents command injection from
   templated arguments.
2. **Secrets only via env expansion, the secrets file, or Vault KV v2**
   (`${secret.NAME}`, load-time only) — never in YAML values, logs, error
   messages, or the runtime template context.
3. **Parameterized SQL only** — binds (`$1, ...`), never string-concatenated queries;
   templates fill bind values, not SQL text.
4. **LLM steps are terminal** — model output is data, never control flow; it cannot
   call datasources or spawn processes. This contains prompt injection carried in
   database content.
5. **Access control first** — `access` checks (admins / user allowlist) run before
   any pipeline execution — including the built-in `/language` command and its
   `lang:` buttons — followed by per-user rate limits (the bot-level bucket
   plus an optional per-handler bucket); per-datasource daily LLM budgets (checked
   before the API call) protect each provider account — scheduled runs draw from a
   shared "system" bucket.
6. **No unsolicited reply floods** — denial replies, no-match `default_reply`,
   callback answers and `/language` draw from a per-user reply bucket, and a
   rate-limit notice is sent at most once per window: a flood of updates can no
   longer become a flood of outbound messages.
7. **Outbound flood control** — every send passes through `pacing::PacedTransport`
   (per-chat spacing, global rate, bounded `retry_after` retries), so bursts are
   slowed instead of being silently dropped by Telegram's `429`.
8. **exec can drop the bot environment** — `inherit_env: false` gives the child
   only the variables declared in `env`, so a spawned binary does not receive the
   bot token or the database passwords (the default stays `true`).
9. **Dialogs belong to their starter** — dialog state is per chat, so only the user
   who started a dialog (or a bot admin) may answer it, press its buttons or use
   `/back` / `/cancel`; every other chat member falls through to normal handler
   matching and their `dlg:` callbacks are ignored.
10. **Untrusted transforms are bounded** — Lua and WASM steps run with an
    instruction/fuel budget and a WASM output cap on `spawn_blocking`, so a
    runaway script fails the step instead of pinning a runtime thread.
11. **SSRF guard on http endpoints** — an endpoint path stays relative to
    `base_url`; a rendered absolute URL needs the per-endpoint
    `allow_absolute: true` opt-in, and the default client follows redirects
    only inside the same origin (scheme + host + port).
12. **Bounded responses and deadlines** — http, llm, clickhouse, prometheus,
    vault and s3 reads stop at 8 MiB, exec pipes are capped the same way and
    the child is killed on overflow, and every datasource honors its
    `timeout` (redis PING and commands, imap connect and socket reads, the
    plugin exchange included).
13. **Webhook secret token is mandatory** — validation rejects a webhook
    without `secret_token` and the transport refuses to start, so the public
    URL alone is never enough to feed the bot updates.
14. **Vault paths are encoded, not concatenated** — path segments are
    percent-encoded and `..`, `.`, empty and absolute paths are rejected, so
    a templated path cannot reach another secret or escape the mount.
15. **No silent security downgrade** — an smtp datasource whose TLS transport
    cannot be built fails to initialize instead of falling back to plaintext,
    and connection errors never echo a URL that may carry a password.
16. **Imports stay inside the spec** — see the locked decision: `import` and
    `!include` may not read arbitrary host files without
    `bot.imports.allow_outside`.

## 10. Error handling and observability

`on_error` policies:

- `notify` (default) — pipeline stops at the failing step; the user receives an error
  message (progress message is edited into the error notice). The text is the
  failing step error as-is and may carry technical detail from a datasource —
  use `abort` or `failure_message` when the audience is not trusted.
- `abort` — pipeline stops; the user receives a generic failure notice; details only
  in logs.
- `continue` — the failing step records `{ error: ... }` in `steps` and the pipeline
  proceeds; later steps must tolerate missing data.

Observability: structured `tracing` logging; per-update processing bounded by the
pipeline timeout; polling loop never crashes on a single bad update.

Resource bounds (all in-process): a metric keeps at most 1024 label combinations
(the rest fold into one overflow series), the TTL cache holds at most 10 000
entries (expired first, then those closest to expiry), a Lua transform gets
about 20 million VM instructions, a WASM transform about 100 million units of
fuel and a 16 MiB output cap. Lua and WASM transforms run on `spawn_blocking`,
so the step and pipeline timeouts can actually preempt them.

A datasource response is read up to 8 MiB (http, llm, clickhouse, prometheus,
vault, s3 gets and both exec pipes), and the per-chat lock map in `dispatch`
is pruned past 4096 idle chats.

## 11. Roadmap

Shipped: dialogs (+chains), schedules,
sqlite/postgres state, webhook mode, MarkdownV2, file replies, hot reload,
`yambo doctor`, LLM budgets, Vault, i18n, metrics, DAG pipelines with
trigger rules, Redis/S3/ClickHouse/MySQL/SQLite/plugin datasources, Lua/WASM
transforms, orchestration features adopted from Ansible/Airflow (foreach,
changed_when schedules, sensor steps, dry-run). Phase 5 (throttling) and
Phase 6 (audit) are closed; Phase 7 closed the review findings — SSRF and
redirect policy, response caps and timeouts across the datasources, per-chat
serialization, a mandatory webhook secret, the import boundary, offline
validation, broker failure semantics and cache-key coverage.
