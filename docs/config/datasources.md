# Datasources

A datasource is a named connection to an external resource plus a set of
**named operations**: SQL queries, HTTP endpoints, LLM providers, system
commands. Pipeline steps reference datasources by name and operation by name
(see [pipelines.md](pipelines.md)).

Common shape:

```yaml
datasources:
  <name>:
    type: postgres | http | llm | exec
    ...
```

Templates inside datasource operations (http path/query/headers/body) are
rendered against the run context described in
[pipelines.md](pipelines.md#run-context) (`args`, `user`, `message`, `state`,
`steps`).

---

## postgres

```yaml
analytics:
  type: postgres
  dsn: ${ANALYTICS_DSN}
  pool:
    max: 5                # default 5
  timeout: 10s            # default 10s (pool acquire timeout)
  actions:
    active_users:
      sql: |
        SELECT date_trunc('day', created_at) AS day, count(*)::int AS cnt
        FROM users WHERE created_at >= $1 AND created_at < $2
        GROUP BY 1 ORDER BY 1
      params: [from, to]  # names in $1.. positional order
      cache:
        ttl: 5m
```

- **Parameterization**: step values are bound as `$1, $2, ...` — never
  interpolated into the SQL text. Each name in `params` must be provided by
  the step (validation enforces this).
- **Arrays/objects** are passed as JSON text; cast in SQL when needed
  (e.g. `$1::jsonb`).
- **Scalar/null** values bind as their natural types; SQL text is never
  templated.
- Decoded column types: `BOOL`, `INT2/4/8`, `FLOAT4/8`, `TEXT/VARCHAR/NAME/
  BPCHAR`, `JSON/JSONB`, `TIMESTAMP/TIMESTAMPTZ` (rendered as RFC 3339 UTC),
  `DATE`, `UUID`, `NUMERIC` (as string). Uncommon types fall back to JSON or
  text.
- Pools connect **lazily**: a temporarily unreachable database does not
  prevent startup; the first query reports the error.

Step output: `{ "rows": [ {col: value, ...}, ... ], "rows_affected": <n> }`
(`rows_affected` equals the returned row count for SELECT; DML via this
datasource returns zero rows).

## mysql

```yaml
orders_db:
  type: mysql
  dsn: mysql://user:pass@host:3306/shop
  pool:
    max: 5
  timeout: 10s
  actions:
    recent_orders:
      sql: |
        SELECT id, total FROM orders WHERE user_id = ? AND created_at > ?
      params: [user_id, since]
```

Same named-query semantics as postgres. Placeholders: the spec uses the
uniform `$1, $2, ...` format — they are mechanically rewritten to MySQL
`?` binds (in order; `$N` inside string literals is untouched). Column
types: TINY/SHORT/LONG/LONGLONG as integers, FLOAT/DOUBLE, VARCHAR/TEXT as
strings, NEWDECIMAL as string; other types fall back to generic decoding.
Arrays/objects travel as JSON text.

Step output: identical to postgres —
`{ "rows": [ {col: value, ...}, ... ], "rows_affected": <n> }`.

## sqlite

```yaml
local:
  type: sqlite
  path: ./data/bot.db     # created when missing (mode=rwc)
  timeout: 10s            # default 10s
  actions:
    user_items:
      sql: |
        SELECT id, name FROM items WHERE owner = $1
      params: [owner]
      cache:
        ttl: 1m
```

Same named-query semantics and security rules as postgres (parameterized
binds, no SQL interpolation). Column types: NULL/INTEGER/REAL/TEXT/BLOB
(computed columns like `count(*)` decode by their runtime value). Arrays/
objects travel as JSON text. Created when missing.

- `timeout` bounds the pool acquire **and** every query: a statement that
  outlives it is cancelled and the step fails instead of hanging.
- `path: ":memory:"` is one shared in-memory database on a single
  connection, so every call sees the same tables — not a private empty
  database per pooled connection.

Step output: identical to postgres —
`{ "rows": [ {col: value, ...}, ... ], "rows_affected": <n> }`.

## clickhouse

```yaml
analytics:
  type: clickhouse
  url: http://clickhouse:8123          # HTTP interface (default port 8123)
  database: analytics_db               # optional
  user: ${CH_USER:-default}
  password: ${CH_PASSWORD}
  timeout: 10s
  actions:
    events_by_day:
      sql: |
        SELECT day, count() AS cnt FROM events
        WHERE day >= {from:Date} AND day <= {to:Date}
        GROUP BY day ORDER BY day
      params: [from, to]
```

Queries use ClickHouse **server-side parameterized binds** `{name:Type}`
embedded in the SQL text — the spec's `params` list must match those names
(validation checks it). Values are rendered as strings and passed as
`param_{name}` query parameters. Responses use `JSONEachRow` — each row
arrives as a JSON object, no manual type decoding. Auth via
`X-ClickHouse-User` / `X-ClickHouse-Key` headers.

`timeout` bounds the whole request and the response body is read up to
8 MiB: an answer that never ends fails the step instead of growing the
process.

Step output: same as postgres — `{ "rows": [...], "rows_affected": <n> }`.
For mutations (INSERT/ALTER) `rows_affected` is zero.

## redis

```yaml
cache:
  type: redis
  url: redis://127.0.0.1:6379/0      # or rediss:// for TLS
  timeout: 5s
  actions:
    get_counter:
      - GET
      - "counter:{{ args.name }}"
    incr_counter:
      - INCR
      - "counter:{{ args.name }}"
```

Each command is a single Redis invocation: the first part is the command
name, the rest are arguments. All parts are templates rendered against the
run context. Arguments travel as separate protocol arguments — no shell, no
string concatenation. Results decode: integers stay numbers, bulk strings
become text, arrays become JSON arrays (parse nested data in templates with
`fromjson`). The connection is a `ConnectionManager`: it opens on first
use and reconnects on its own after a network hiccup, so a step never
has to rebuild the datasource.

- `timeout` bounds the initial `PING` and every command — a server that
  stops answering fails the step instead of blocking a pipeline slot.
- The `url` must parse as a Redis URL (validation), and connection errors
  name the datasource, never the URL: it may carry a password.

Step output: the decoded command result (string / number / array / null).

## s3

```yaml
store:
  type: s3
  url: s3://my-bucket                    # or memory:// for tests/local dev
  region: us-east-1                      # optional
  endpoint: https://s3.example.com       # optional (RustFS etc.)
  access_key_id: ${AWS_ACCESS_KEY_ID}
  secret_access_key: ${AWS_SECRET_ACCESS_KEY}
  timeout: 30s
  actions:
    save_report:
      put:
        key: "reports/{{ args.name }}.txt"
        body: "Report for {{ args.day }}"
    load_report:
      get: "reports/{{ args.name }}.txt"
    list_reports:
      list: { prefix: "reports/" }
    drop_report:
      delete: "reports/{{ args.name }}.txt"
```

Each op declares **exactly one** action (`get` / `put` / `delete` /
`list`). Keys and bodies are templates; a put body may be a string (UTF-8
bytes) or a YAML object (rendered leaf-wise, serialized as JSON).

Step outputs: get → `{ key, body, size }`, put → `{ key, size }`, delete →
`{ deleted }`, list → `{ keys: [...], count }`. A missing object is a step
error (flows through `on_error`).

- `timeout` bounds every operation, and a `get` body is read up to 8 MiB:
  a larger object fails the step instead of being buffered whole.
- Only reads are cacheable — `cache` on a `put` / `delete` action is a
  validation error, because a cached write would skip the write.

## http

```yaml
metrics:
  type: http
  base_url: https://api.example.com
  timeout: 10s              # default 10s (request-level safety net)
  headers:                  # datasource-level headers, values are templates
    Authorization: "Bearer ${METRICS_TOKEN}"
  actions:
    latency:
      method: GET           # GET (default) | POST | PUT | PATCH | DELETE | HEAD
      path: /latency        # template; relative to base_url unless allow_absolute
      allow_absolute: false # true = the rendered path may be an absolute URL
      query:
        window: "{{ args.window }}"
      headers: {}           # merged over datasource headers
      body: { "name": "{{ args.name }}" }   # optional; string leaves are templates
      extract: data/series  # optional JSON Pointer into the response body
      cache:
        ttl: 2m
```

- `body` as a plain string is sent as JSON when it parses as JSON, otherwise
  as `text/plain`.
- `extract` follows [RFC 6901](https://datatracker.ietf.org/doc/html/rfc6901)
  (`data/0/name`, `~0` = `~`, `~1` = `/`).
- HTTP status ≥ 400 is a step error carrying the status and a body snippet.
- No step arguments: everything dynamic is templated directly in the endpoint
  definition.
- **SSRF guard** — `path` stays relative to `base_url`: a rendered absolute
  URL is refused unless the endpoint sets `allow_absolute: true`, and
  validation rejects a *static* absolute path without that opt-in. The
  default client follows redirects only inside the same origin (scheme +
  host + port); an `allow_absolute` endpoint may follow up to 5.
- `timeout` bounds the whole request and the response body is read up to
  8 MiB — a larger or endless body fails the step instead of growing the
  process.

Step output: `{ "status": 200, "body": <json or text>, "headers": {...} }`.

## llm

```yaml
brain:
  type: llm
  provider: openai-compatible   # the only provider (OpenAI, Ollama, vLLM, ...)
  base_url: https://api.openai.com/v1
  api_key: ${OPENAI_API_KEY}
  model: gpt-4o-mini
  defaults:
    temperature: 0.3            # optional
    max_tokens: 1000            # optional
    top_p: 0.9                  # optional
```

The pipeline step supplies `messages` (system/user/assistant, contents are
templates) and optional per-step `overrides` for the sampling parameters,
which take precedence over `defaults`. A step may also declare
`response_format: json` — the request carries
`response_format: {"type": "json_object"}` and the step output gains a
`json` field with the parsed object (invalid model JSON is a step error):

```yaml
      - id: extract
        datasource: brain
        response_format: json
        messages:
          - role: user
            content: "Extract {name, count} as JSON from: {{ steps.raw.text }}"
```

Downstream steps then read `{{ steps.extract.json.name }}` directly.

### Usage limits

```yaml
  brain:
    type: llm
    ...
    limits:
      per_day: 20     # max calls per user per UTC day; 0 = disabled
```

The budget belongs to the datasource (each provider account has its own
cost). Counting is per user; scheduled runs draw from a shared "system"
bucket. The check happens **before** the API call — a rejected step makes no
network traffic and flows through the pipeline's `on_error` policy. Counters
are **persisted via the state store**: with the sqlite/postgres backends
they survive restarts (rejected attempts count toward the counter, which
rolls over at midnight UTC); with the memory backend they reset on restart.

Step output: `{ "text": "...", "usage": { "prompt_tokens": ..., "completion_tokens": ... } }`.
The response body is read up to 8 MiB: an answer that never ends fails the
step instead of growing the process.

Security note: LLM steps are **terminal formatters** — model output is data
and never influences pipeline control flow. Database content passed into
prompts is treated as untrusted input (prompt injection is contained by
construction).

## exec

```yaml
proc:
  type: exec
  argv: ["/usr/local/bin/report-gen", "--format", "json"]
  env: { RUST_LOG: warn }
  cwd: /srv/reports          # optional
  timeout: 30s               # default 30s; the process is killed on expiry
  allow_fail: false          # true = non-zero exit code becomes a result, not an error
  inherit_env: true          # default true; false = the child gets only `env`
```

- **No shell.** Commands spawn directly from the argv array; step `args` are
  appended to the base argv (`args: []` runs the base argv as-is). Shell
  string interpolation is impossible by construction.
- A non-zero exit code is a step error (with a `stderr` snippet) unless
  `allow_fail: true`.
- **`inherit_env: false`** hands the child exactly the variables declared
  in `env`: the bot environment (bot token, database passwords, API keys)
  is not passed down. The default is `true`, so existing specs keep
  working; set it to `false` for any binary that does not need them.
- `stdout` and `stderr` are read up to 8 MiB each: a process that floods
  its pipes is killed and the step fails instead of buffering without
  bound.

Step output: `{ "stdout": "...", "stderr": "...", "exit_code": 0 }`.

---

## plugin

A runtime extension: a persistent subprocess speaking JSON-lines. The
plugin definition lives either in the top-level `plugins:` registry (shared
by several datasources) or inline in the datasource:

```yaml
plugins:                            # the registry
  orders:
    command: ["python3", "/srv/plugins/orders.py", "--serve"]
    env: { RUST_LOG: warn }
    cwd: /srv/plugins
    timeout: 30s

datasources:
  orders_api:
    type: plugin
    plugin: orders                  # → the registry entry
    actions:
      get_order: {}                 # the ops the plugin supports
  inline_api:
    type: plugin
    command: ["python3", "/srv/plugins/other.py"]   # inline form
    actions:
      ping: {}
```

Protocol — one JSON line per request, one per response:

```json
{"id": "1", "op": "get_order", "params": {"id": 42}}
{"result": {"status": "shipped"}}
```

An error answer is `{"error": "reason"}` and fails the step. The health
check (`yambo doctor`) sends the op `ping`, which must answer `pong`.

Requests and responses are exchanged one at a time (a single lock covers
the write and the read), so concurrent steps cannot interleave lines. A
response that carries an `id` must repeat the id of its request, otherwise
the step fails; a response without `id` is accepted.

- The command is spawned directly from the argv array — **no shell**.
- With `plugin: <name>` the datasource must not define `command`, `env`,
  `cwd` or `timeout`: the registry entry owns them (validation).
- The process lives for the whole bot lifetime and holds its own
  connections and state. It is spawned with `kill_on_drop`, so the handle
  stays inside the datasource — a `Child` dropped at the end of `spawn`
  would kill the plugin before the first call.
- Every request/response exchange is bounded by `timeout`: a plugin that
  stops answering fails the step instead of hanging the pipeline.

---

## file

Read-only access to local data files (JSON, YAML, CSV, text):

```yaml
prices:
  type: file
  root: ./data              # optional; default: the process working directory
  max_bytes: 10485760       # default 10 MiB
  actions:
    list:
      path: "prices.json"
      format: json          # json (default) | yaml | csv | text
    rates:
      path: "rates/{{ args.day }}.csv"
      format: csv
```

- Paths are resolved **inside `root`**: `..` segments, absolute paths and
  symlinks pointing outside are rejected.
- Files larger than `max_bytes` are refused.
- CSV files become an array of row objects (the first row holds the column
  names); JSON/YAML files become their parsed value; text files a string.

Step output: the file content (JSON/YAML value, array of rows, or text).

## prometheus

PromQL queries over the Prometheus HTTP API:

```yaml
prom:
  type: prometheus
  url: http://prometheus:9090
  username: ${PROM_USER}     # optional basic auth
  password: ${PROM_PASS}
  timeout: 10s
  actions:
    cpu:
      query: "sum(rate(node_cpu_seconds_total[5m]))"
      time: "{{ args.at }}"   # optional (RFC3339 or unix seconds)
    traffic:
      query: "sum(rate(http_requests_total[1m]))"
      start: "{{ args.from }}" # start+end → range query
      end: "{{ args.to }}"
      step: "60"
```

With `start` and `end` the action is a range query (`/api/v1/query_range`),
otherwise an instant query (`/api/v1/query`). A range query needs **both**
ends: `start` without `end` (or the reverse) is a validation error.
Responses are read up to 8 MiB.

Step output: the `data` object of the Prometheus response.

## influxdb

Flux queries over the InfluxDB v2 HTTP API:

```yaml
influx:
  type: influxdb
  url: http://influxdb:8086
  token: ${INFLUX_TOKEN}
  org: my-org
  timeout: 30s
  actions:
    last_values:
      query: 'from(bucket:"metrics") |> range(start: -1h) |> last()'
```

Step output: an array of row objects (the annotated CSV answer is parsed).
`#`-prefixed annotation lines are skipped and the first non-comment line is
the header, so an answer without annotations parses too.

## vector

Similarity search over embeddings (Qdrant or Chroma):

```yaml
kb:
  type: vector
  provider: qdrant          # qdrant | chroma
  url: http://qdrant:6333
  collection: knowledge
  api_key: ${QDRANT_KEY}    # optional
  embedding:                # optional: turns a text query into a vector
    url: https://api.openai.com/v1
    api_key: ${OPENAI_API_KEY}
    model: text-embedding-3-small
  actions:
    search:
      op: search            # default
      top_k: 5
    save:
      op: upsert
```

Step parameters (named `params`):

- `vector` — a JSON array of numbers (used as is)
- `query` — text; embedded through the `embedding` provider (needs one)
- `top_k` — number of results (overrides the action default)
- `filter` — JSON object: a Qdrant filter, or Chroma `where`
- upserts take `id`, `vector`, `document` and `metadata`/`payload`

The API key travels in the header the provider expects — `api-key` for
Qdrant, `x-chroma-api-key` for Chroma — so one spec works with either.

Step output: an array of matches (`id`, `score`/`distance`, `payload`/
`metadata`, `document`).

## smtp

Send mail from a pipeline step:

```yaml
mail:
  type: smtp
  host: smtp.example.com
  port: 587
  username: ${SMTP_USER}     # optional (anonymous relay)
  password: ${SMTP_PASS}
  from: bot@example.com
  tls: starttls              # none | starttls (default) | implicit
  timeout: 30s
  actions:
    report:
      to: ["{{ args.email }}"]
      cc: ["{{ args.manager }}"]
      subject: "Report for {{ args.day }}"
      body: "Total: {{ steps.total.rows[0].total }}"
      html: false
```

Step output: `{ "sent": true, "to": [...] }`.

TLS is never downgraded: when the requested transport (`starttls` /
`implicit`) cannot be built, the datasource fails to initialize and the
step errors — mail is not sent in the clear as a fallback. `tls: none` is
the explicit opt-out for a trusted local relay.

## imap

Read mailboxes from a pipeline step:

```yaml
inbox:
  type: imap
  host: imap.example.com
  port: 993
  username: ${IMAP_USER}
  password: ${IMAP_PASS}
  tls: implicit              # none | starttls | implicit (default)
  timeout: 30s
  actions:
    latest:
      mailbox: INBOX         # optional (template)
      limit: 10              # default 10
      unread_only: false
      body: true             # default true
```

Step output: an array of messages (`from`, `subject`, `date`, `body`, `uid`,
`flags`). Bodies are truncated to 4000 characters.

`timeout` bounds the connect handshake and every socket read, so a server
that accepts the connection and then goes silent fails the step instead of
hanging a pipeline slot; after 4 stuck connect attempts the datasource
reports that the server is not answering instead of piling up threads.

---

## vault

HashiCorp Vault KV v2 read **at runtime** — a rotated secret is picked up
without a restart:

```yaml
secrets_vault:
  type: vault
  url: ${VAULT_URL:-http://vault:8200}
  token: ${VAULT_TOKEN}
  mount: secret              # KV v2 mount (default `secret`)
  timeout: 10s
  actions:
    db_password:
      path: "myapp/db"       # template
      key: password          # optional: the whole key/value map without it
```

- The load-time secret source (`bot.secrets.vault`, `${secret.NAME}`) is
  different: it expands secrets while the spec is loaded. This datasource
  reads them during a run.
- The token is never logged. The secret value lands in `steps.<id>` — keep it
  out of the reply and out of logs.
- `path` is split into segments that are percent-encoded before the request;
  `..`, `.`, empty segments and absolute paths are rejected, so a templated
  path cannot escape the mount or reach another secret.

---

## Feature flags

Every datasource type is behind a cargo feature, so a build contains only
what a bot needs:

| type | feature | extra dependency |
|---|---|---|
| postgres | `postgres` | sqlx (postgres driver) |
| mysql | `mysql` | sqlx (mysql driver) |
| sqlite | `sqlite` | sqlx (sqlite driver) |
| clickhouse | `clickhouse` | — |
| http | `http` | — |
| llm | `llm` | — |
| exec | `exec` | — |
| redis | `redis` | redis |
| s3 | `s3` | object_store |
| plugin | `plugin` | — |
| file | `file` | csv |
| prometheus | `prometheus` | — |
| influxdb | `influxdb` | csv |
| vector | `vector` | — |
| smtp | `smtp` | lettre |
| imap | `imap` | imap |
| vault | `vault` | — |

`full` turns all of them on (the default for the `yambo` binary). A spec
always parses, but a datasource whose feature is off is rejected by
validation:

```
datasource 'analytics' (postgres): type is not compiled in — enable the 'postgres' feature
```

The `sqlite`/`postgres` features also enable the matching **persistence**
backend.

---

## Caching

Both the datasource `actions` and the steps accept `cache: { ttl: <duration> }`.
A step-level `cache` overrides the datasource-level one. Cache keys combine
the datasource name, the operation name and **everything the call depends
on**, rendered against the run context:

| Step kind | Key covers |
|---|---|
| query | the rendered `params` (a query without parameters is cacheable too) |
| http endpoint | the rendered path, query, headers and body — the endpoint templates the whole run context inside the datasource, so keying on handler `args` alone would hand one user response to another whose args happen to match |
| redis | the rendered command parts |
| s3 | the rendered `get` key or `list` prefix (reads only) |
| plugin | the rendered `params` |
| llm | the rendered messages, the sampling `overrides` and whether `response_format: json` is set |
| lua / wasm | the script or module path, the function name and the rendered input |

Nested pipelines, `metric`, `log` and `template` steps are never cached, and
neither are s3 `put` / `delete` actions: declaring `cache` on them is a
validation error instead of a silent no-op. Lua and WASM steps are keyed
under their own namespace, so they can never collide with a datasource that
happens to carry the same name.

The cache is in-memory, per-process and bounded: at 10 000 entries the
expired ones are dropped first, then those closest to expiry, down to 7 500.

## Durations

All duration fields accept humantime syntax (`500ms`, `10s`, `2m`) or a plain
integer meaning seconds.
