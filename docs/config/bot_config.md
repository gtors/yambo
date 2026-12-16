# Bot configuration

This is the user-facing reference for the yambo bot specification. The spec
is one or more YAML files describing the whole bot: datasources, pipelines
and handlers.

Pages:

- **[Bot configuration](bot_config.md)** (this page): root structure, bot
  settings, loading rules, environment variables, `!include`, validation
- **[Datasources](datasources.md)**: postgres / http / llm / exec
- **[Pipelines](pipelines.md)**: steps, `when`, retry, timeouts, caching,
  error policies
- **[Handlers](handlers.md)**: triggers, access control, replies, markup,
  dialogs, context and state

For the internal architecture see [architecture.md](../architecture.md).

## Root structure

```yaml
version: 1

bot:
  token: ${TELEGRAM_BOT_TOKEN}
  parse_mode: markdown      # markdown (default) | markdownv2 | plain | html
  vars:                     # constants, visible to every template as vars.<name>
    company: "Acme"
    support_email: "help@acme.test"
  access:
    admins: []              # user ids; admins always pass every rule
    allowed_users: []       # empty = the bot answers everyone
  default_reply: "Unknown command"   # sent when nothing matched / access denied
  # proxy: ${BOT_PROXY}   # optional; socks5://… or http://… for the Bot API connection

datasources:               # named connections + named operations
  ...
pipelines:                 # named step sequences
  ...
dialogs:                   # named multi-step parameter-collection forms
  ...
schedules:                 # cron-triggered pipeline runs → chat
  ...
events:                    # pipelines run for every broker message
  ...
plugins:                   # named plugin definitions (subprocess extensions)
  ...
handlers:                  # list of triggers → actions, dispatch order
  ...
persistence:
  backend: memory          # memory (default) | sqlite | postgres
  # url: sqlite://state.db  # required for the sqlite/postgres backends
```

Rules:

- `version` must be `1`.
- All spec keys use `snake_case`. Unknown keys are rejected (`deny_unknown_fields`).
- `bot.token` is required. `handlers` must contain at least one handler.
- A spec with no pipelines is valid (a bot of static replies only).
- `bot.vars` holds constants (strings, numbers, objects) — every template
  can read them as `vars.<name>`: pipeline steps, handler args, replies,
  progress messages, dialog questions and the rate-limit notice. They are
  the place for values that would otherwise be copied into every template
  (company name, support address).

## Limits

Anti-abuse limits; absent values mean unlimited — except `outbound`,
which falls back to Telegram's own limits:

```yaml
bot:
  limits:
    rate:
      window: 1m            # refill window (default 1m)
      max: 10               # handler executions per user per window
      exempt_admins: false  # let bot admins through unconditionally
      message: "⏳ Slow down — try again in {{ retry_after }}s."
    concurrency:
      max_runs: 8              # max parallel pipeline runs
      per_datasource:
        llm: 2                 # max parallel calls per datasource type
        postgres: 4
    outbound:                  # optional; the defaults are Telegram's limits
      per_chat: 1s             # min spacing between sends to one chat
      global_max: 30           # max sends per second across all chats
      retries: 3               # retries after a 429 (honors retry_after)

handlers:
  - on: { command: report }
    pipeline: weekly_report
    rate: { window: 1h, max: 3 }   # extra bucket: 3 per user per hour
```

Rules:

- **Rate** applies to handler executions (messages and callbacks) per user,
  after access control. Dialog answers and scheduled runs are not counted.
  It is a **token bucket**: a user may burst `max` executions and then
  proceeds at `max / window` — unlike a fixed window, it cannot be doubled
  by straddling a window boundary.
- **Per-handler `rate`** is an additional bucket for that handler only; the
  bot-level bucket still applies. Rejections are counted in
  `yambo_rate_limited_total{scope=…}` (`bot` or the handler label).
- **The notice** is sent at most once per window per user, so a flood of
  updates cannot become a flood of notices. `message` is a template rendered
  with `retry_after` (seconds until the user may retry), `window`, `max` and
  `user`; with `bot.i18n` it can use `t("…")`. Without `message` the built-in
  `⏳ Too many requests. Try again shortly.` is used.
- **Unsolicited replies are capped too**: access-denied `default_reply`,
  no-match `default_reply`, callback answers and `/language` draw from a
  per-user reply bucket (`max` per `window`), so a spamming user gets a few
  replies and then silence. `exempt_admins` exempts admins from the handler
  buckets and the reply guard alike.
- **Rate** counters are in-memory (reset on restart; idle buckets are pruned,
  so memory stays bounded). **LLM daily budgets are persisted** via the state
  store: with the sqlite/postgres backends they survive restarts; with
  `memory` they reset (see [Persistence](#persistence)). Budget counter keys
  older than 7 days are pruned.
- **LLM budgets live on the LLM datasource** — each provider account has its
  own cost, so `limits.per_day` is configured per datasource (per user, per
  UTC day; `0` disables calls). See
  [datasources.md](datasources.md#usage-limits).
- **Concurrency** (Airflow pools) caps how much work runs at the same time:
  `max_runs` limits simultaneous pipeline runs (handler, schedule and event
  runs), `per_datasource` limits simultaneous calls of one datasource type.
  A run that hits a limit **waits** for a free slot (the step timeout still
  applies); `0` or an absent limit means unlimited. A `max_runs` slot is
  held only while a pipeline executes — delivering the reply and running
  hooks are not counted against it.
- **Outbound** paces every send — replies, progress edits, schedule and event
  deliveries, and the chunks of a long message — so the bot stays inside
  Telegram's limits (about one message per second per chat, ~30 per second
  overall). Going over makes Telegram answer `429` with a `retry_after`; the
  send is then **retried** after that wait instead of being silently dropped.
  Waits longer than 30s are not retried (the message is dropped rather than
  blocking a task for minutes) and documents are paced but never retried,
  since their bytes are consumed. `per_chat: 0s` and `global_max: 0` disable a
  gate; `global_max` may not exceed 1000.

## Persistence

Where per-chat state, context modes and active dialogs live:

```yaml
# memory (default): everything is lost on restart — fine for stateless bots.
persistence:
  backend: memory

# sqlite: a database file, created when missing (`?mode=rwc` is appended
# automatically unless the url already carries a `mode=` parameter):
persistence:
  backend: sqlite
  url: sqlite://state.db

# postgres: a standard DSN:
persistence:
  backend: postgres
  url: ${YAMBO_PG_DSN}
```

Rules:

- `sqlite` and `postgres` share one portable schema
  (`yambo_chat_state`, `yambo_chat_context`, `yambo_chat_dialog`), created
  automatically on startup; dialog state is stored as a JSON blob.
- The `url` scheme must match the backend (`sqlite:` / `postgres:` /
  `postgresql:`) — mismatches are load errors. Environment references work
  as everywhere else.

## Loading pipeline

```
read root file
  → expand !include tags (recursive, relative to the including file)
  → expand ${VAR} environment references (fail-fast)
  → deserialize into the typed model (unknown fields rejected)
  → semantic validation (collects ALL errors: references, duplicates, templates)
```

## Environment variables

Any string value anywhere in the spec may reference environment variables:

```yaml
token: ${TELEGRAM_BOT_TOKEN}
dsn: ${ANALYTICS_DSN:-postgres://localhost/app}   # with a fallback
```

- `${VAR}` fails the load if `VAR` is unset or empty — no silent empty values.
- `${VAR:-default}` uses the default when `VAR` is unset **or empty**
  (bash-like `:-` semantics).
- Values are expanded once, before deserialization; expanded content is never
  re-expanded. Secrets live in the environment or a secrets file — never in
  YAML files.

### Secrets file

```yaml
bot:
  secrets:
    file: secrets.yaml    # relative to the spec file

datasources:
  brain:
    type: llm
    api_key: ${secret.openai_key}
```

`secrets.yaml` is a flat mapping of scalars (`api_key: sk-...`). Referenced
as `${secret.NAME}`; a missing secret without `:-default` is a load error.
The loader warns when the file is readable by group/other on unix
(`chmod 600` recommended).

### Secrets from Vault

```yaml
bot:
  secrets:
    vault:
      url: https://vault:8200
      token: ${VAULT_TOKEN}
      mount: secret                # KV v2 mount (default "secret")
      paths:
        - myapp/datasources
        - myapp/credentials
```

Each path is read via `GET {vault}/v1/{mount}/data/{path}` (KV v2). The
KV maps are merged into the `${secret.*}` namespace (later paths override
earlier ones, and vault overrides the secrets file for conflicting keys).
Vault fetches happen **once at startup** (and on SIGHUP reload); token
rotation requires a reload. Vault unreachable at startup is a fail-fast
error — the bot does not start with missing credentials.

To read a secret *during* a run (no reload needed), use the
[`vault` datasource](datasources.md#vault).

## Multi-file specs (imports)

yambo borrows Ansible's *static import* semantics: imports are resolved at
parse time and their content merges into the surrounding structure, mixing
freely with inline content.

### The `import` directive

Inside a **mapping**, `import:` merges the file's keys alongside inline keys:

```yaml
datasources:
  proc: {...}                     # inline entry
  import: analytics.yaml          # file's keys merge in here
```

Inside a **list** (e.g. `handlers:`), an `import` item splices the file's
items at that position:

```yaml
handlers:
  - on: { command: start }
    reply: { text: "Hello" }      # inline item
  - import: handlers/report.yaml  # the file's items splice in here
  - on: "*"                       # more inline items after them
    reply: { text: "Unknown command" }
```

Rules:

- The directive value is a path **or a list of paths**:
  `import: [a.yaml, b.yaml]`.
- In a mapping context the file must contain a mapping; **duplicate keys are
  errors** — imports never silently shadow inline content.
- In a list context the file may contain a list (spliced item-by-item) or a
  single mapping (counts as one item — convenient for one-handler files).
- `import` is a **reserved key** across the spec tree. In list items it must
  be the only key; a datasource literally named `import` is not expressible.
- Imports nest: imported files may use `import:` themselves, resolving paths
  **relative to their own location**.
- Cycles are detected and reported with the full chain; nesting depth is
  capped at 16.
- `import` and `!include` paths must resolve **inside the directory of the
  root spec** (symlinks resolved): a spec is a bundle, not a way to read
  arbitrary host files. `bot.imports.allow_outside: true` opts out when a
  deployment genuinely keeps fragments elsewhere:

  ```yaml
  bot:
    imports:
      allow_outside: true
  ```
- Environment expansion runs **after** imports, so imported files may use
  `${VAR}` too.

### The `!include` tag

Node-replacement shorthand for maximal-split setups:

```yaml
datasources: !include datasources.yaml   # the key's value is exactly the file's content
```

Unlike `import:`, `!include` replaces the whole node — inline siblings are
not possible. Everything else (nesting, relative resolution, cycles) works
the same.

### Not ported from Ansible (deliberate)

- **Runtime-dynamic includes** (`include_tasks` with a templated file name):
  a declarative spec has no need for runtime file selection.
- **Per-import `vars`**: parameters come from environment variables at load
  time and from the run context at runtime; revisit if a real need appears.

A complete working multi-file example lives in
[`examples/split/`](../../examples/split/bot.yaml).

## Webhook mode

By default the bot uses long polling. To receive updates via a webhook:

```yaml
bot:
  webhook:
    url: https://example.com/tg/secret-hook   # public HTTPS URL
    address: 0.0.0.0:8080                      # local listener binding
    # path: /tg/secret-hook                    # override when behind a reverse proxy
    secret_token: ${TELEGRAM_WEBHOOK_SECRET}   # required; X-Telegram-Bot-Api-Secret-Token
```

Constraints (Telegram-enforced): the url must be **https** on ports
443/80/88/8443 (a reverse proxy fronts the local `address`); the
`secret_token` is 1-256 characters of `[A-Za-z0-9_-]`. Validation rejects
mismatches at load time. The transport mode is fixed per process — SIGHUP
reload changes everything except it.

`secret_token` is **mandatory**: without it anyone who guesses the URL can
feed the bot updates, so validation rejects a webhook that omits it and the
transport refuses to start. Keep it in the environment, never in the YAML.

## Proxy

All Bot API traffic can go through an HTTP or SOCKS proxy:

```yaml
bot:
  proxy: ${BOT_PROXY}   # socks5://user:pass@host:1080 | socks5h://host:1080 | http://host:3128
```

Schemes: `http`, `https`, `socks4`, `socks4a`, `socks5`, `socks5h`; SOCKS
defaults to port 1080 when the URL omits it. `socks5h` resolves the hostname
at the proxy (what you usually want when DNS itself is the problem).
Credentials in the URL (`user:pass@`) are sent to the proxy as username/password
auth — keep them in the environment, never in the YAML.

The proxy is fixed for the process, like the token and the transport mode:
SIGHUP reload does not rebind it. It covers the Telegram connection only —
datasource clients keep their own settings. In webhook mode it applies to the
outgoing calls (`set_webhook`, sends); Telegram posts updates to the listener
directly.

Without `bot.proxy` the HTTP client still honours the usual `HTTPS_PROXY`,
`ALL_PROXY` and `NO_PROXY` environment variables; setting `bot.proxy`
replaces them for the Telegram connection.

## Hot reload

`kill -HUP <pid>` reloads the spec without a restart: datasources, engines,
handlers, dialogs and schedules are rebuilt as a new generation; in-flight
tasks finish on the previous one. Rules:

- Active **dialogs are dropped** (their state references handler positions
  of the previous generation).
- **Rate/LLM counters and per-chat state survive** (the limiter and state
  store are reused); outbound pacing slots restart with the new generation.
- The **bot token cannot change** — the transport lives for the whole
  process; token changes need a restart.
- A spec that fails validation on reload is rejected and the previous
  generation keeps running (the error is logged).

## Schedules

Schedules fire pipelines without a user interaction, delivering the output
(and failure notices) to a target chat:

```yaml
schedules:
  workday_report:
    cron: "0 9 * * 1-5"     # standard 5-field cron
    tz: "Europe/Moscow"     # IANA timezone; default: host local time
    pipeline: weekly_report
    chat: -100123456789     # the bot must be able to post there
    args:                   # templates rendered at fire time
      from: "monday"
    notify: changed_only    # deliver only when the output changed
```

Rules:

- Cron is evaluated in the schedule's `tz` (IANA name, validated at load
  time) or the **host's local timezone** by default. DST-safe: the fire
  keeps its wall time in that timezone. A cron expression that can never
  match again is logged and disabled for the session.
- **Missed runs do not fire**: if the process was down at the scheduled time,
  the run is skipped (no catch-up).
- Scheduled runs have **no user or message context** (`user` carries only
  `chat_id`/`is_admin`; `message` is null) — pipelines and args templates
  that reference `user.*` or `message.*` fail loudly. They see per-chat
  `state` of the target chat.
- Failure notices follow the pipeline's `on_error` policy.
- **`notify: changed_only`** suppresses the delivery when the output matches
  the previous successful run of the same schedule (dedupe for cron
  reports; the marker lives in the StateStore, so it survives restarts on
  sqlite/postgres). Default is `always` — deliver every fire. The marker is
  saved after delivery: a crash in between repeats the delivery once.

## Event triggers

Events are the push counterpart of schedules: a broker delivers a message and
a pipeline runs for it.

```yaml
events:
  orders:
    type: kafka              # amqp | nats | kafka
    brokers: ${KAFKA_BROKERS:-localhost:9092}
    topic: orders
    group: yambo             # kafka consumer group (default "yambo")
    on_failure: stop         # kafka only: stop (default) | skip a poison message
    pipeline: on_order
    chat: -100123456789      # optional: deliver the output to this chat
    filter: "{{ event.payload.type == 'created' }}"   # optional
    args:                    # templates rendered at message time
      source: kafka
```

```yaml
events:
  alerts:
    type: nats
    url: nats://localhost:4222
    subject: alerts.>
    pipeline: on_alert
```

```yaml
events:
  jobs:
    type: amqp
    url: amqp://guest:guest@localhost:5672/%2f
    queue: jobs
    pipeline: on_job
```

Rules:

- Every message runs the pipeline. The payload is in the run context under
  `event.payload` (parsed as JSON when possible, otherwise as text);
  `event.name`, `event.source` and `event.id` carry the event, the
  queue/subject/topic and the broker message id.
- Event runs have **no user or message context** (`user` carries only
  `chat_id`/`is_admin`; `message` is null) — templates referencing
  `user.*` or `message.*` fail loudly.
- `filter` is evaluated before the pipeline runs; a falsy result skips it.
- Without `chat` the pipeline output is dropped (useful for side effects:
  writing to a database, sending mail).
- A lost broker connection is retried after a few seconds; on a config
  reload (SIGHUP) the old consumers are stopped and the new ones started.
- The broker types live behind the cargo features `amqp`, `nats` and `kafka`
  (see [datasources.md](datasources.md#feature-flags)).
- `on_failure` (kafka only) decides what happens to a message whose pipeline
  failed. `stop` (default) leaves the offset uncommitted and stops the
  consumer, so the message is redelivered after a restart. `skip` commits
  its offset and continues: the poison message is dropped on purpose, which
  is the only way to get past it. AMQP dead-letters a rejected delivery and
  core NATS cannot redeliver at all, so the field is rejected there instead
  of being a silent no-op.

### Delivery semantics

| Broker | Semantics |
|---|---|
| `amqp` | **At-least-once** — the message is acknowledged only after the pipeline succeeded; a failed run is `nack`ed without requeue (the broker dead-letter policy decides the rest) and a crash in between replays it. |
| `nats` | **At-most-once** — core NATS delivers the message once; a crash or a failed run loses it. |
| `kafka` | **At-least-once** — offsets are committed manually, only after the pipeline succeeded (`enable.auto.commit` is off). A failed run commits nothing and **stops the consumer**: the offset stays uncommitted, so the message is redelivered after a restart, and a poison message can never be skipped silently — it blocks its partition until the pipeline handles it or the spec changes. With `on_failure: skip` a failed message is committed and dropped instead (at-most-once for failures). |

Messages from one source are handled sequentially: a message is fully
processed before the next one is read.

`event.id` identifies the message (the AMQP delivery tag, the Kafka
partition-offset, a generated id for NATS). Use it to make the pipeline
idempotent: check the id in the state store before doing the side effect.

## i18n

When `bot.i18n` is configured, replies and every template can speak the
user's language:

```yaml
bot:
  i18n:
    default: en
    languages: [en, ru]
    messages:
      greeting:
        en: "Hello!"
        ru: "Привет!"
```

- **Language resolution** (per chat): the user's stored choice → the prefix
  of Telegram's `language_code` (`en-US` → `en`) → `default`. The resolved
  code is available in templates as `{{ lang }}`.
- **`{{ t("greeting") }}`** — a global template function resolving a catalog
  key for the current language (falling back to the default). Catalog values
  are **literals**; dynamic content goes next to them:
  `{{ t("report_header") }} — {{ args.from }}`. Unknown keys are template
  errors (loud, like everything else).
- **User choice in chat**: the built-in `/language` command (present when
  the catalog has 2+ languages) shows one button per language; the choice
  is stored per chat via the StateStore (survives restarts on
  sqlite/postgres). The command and its `lang:` buttons sit behind the
  bot-level access gate (`bot.access.allowed_users`): a user outside it
  cannot switch the language of the chat.
- Validation requires every message key to have a `default`-language entry.

## Metrics

Counters are collected for every run and can be exported in the Prometheus
text format:

```yaml
bot:
  metrics:
    address: 0.0.0.0:9100    # local listener for the exposition endpoint
    path: /metrics           # default /metrics
```

Built-in counters: `yambo_updates_total`, `yambo_handler_runs_total`
(handler), `yambo_pipeline_runs_total` / `yambo_pipeline_failures_total` /
`yambo_pipeline_duration_seconds_total` (pipeline),
`yambo_step_failures_total` (pipeline, step), `yambo_llm_calls_total` and
`yambo_llm_tokens_total` (datasource, kind), `yambo_llm_budget_rejected_total`,
`yambo_dialogs_started_total` / `yambo_dialogs_completed_total` (dialog),
`yambo_rate_limited_total` (scope).

Custom counters come from `metric` steps in pipelines (see
[pipelines.md](pipelines.md#custom-metrics)). Counters are in-memory and
reset on restart; the exposition server lives for the whole process (like
the transport). Prometheus scraping averages/counters work as usual.

A metric keeps at most 1024 label combinations; unseen label sets past
that cap are folded into one `{__overflow__="true"}` series (with a
warning), so a label templated from user input cannot grow the registry
and the exposition without bound.

## Validation and editor support

`yambo validate <config>` runs the full loading pipeline without making any
connections and reports **all** semantic errors in one pass (structural
errors — syntax, unknown fields — fail immediately at their location).
Secrets are the one thing that could reach the network: they are fetched
only when the spec actually references `${secret.NAME}` — without such a
reference the secrets configuration is checked, but Vault is never dialed.

`yambo doctor <config>` goes one step further: it checks persistence
(connect + schema for sqlite/postgres) and every datasource's connectivity
with a per-check timeout (`--timeout`, default `10s`) — postgres runs
`SELECT 1`, http/llm verify `base_url` reachability (llm uses `/models`
with auth), exec verifies the binary is present without executing it.
Exits non-zero on any failure.

For IDE autocompletion and inline validation, generate the JSON Schema and
wire it into [yaml-language-server](https://github.com/redhat-developer/yaml-language-server)
(`yaml.schemas` setting):

```sh
yambo schema --out yambo.schema.json
```
