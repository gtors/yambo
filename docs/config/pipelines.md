# Pipelines

A pipeline is a linear sequence of steps that pulls data from
[datasources](datasources.md), combines it and renders the final reply.
Pipelines are declared under `pipelines:` and referenced by handlers (see
[handlers.md](handlers.md)).

```yaml
pipelines:
  weekly_report:
    description: Weekly activity summary
    timeout: 2m               # default 2m; whole-pipeline deadline
    on_error: notify          # notify (default) | abort | continue
    output: render            # optional; default = last template step
    steps:
      - id: users             # unique within the pipeline
        datasource: analytics
        action: active_users
        params: { from: "{{ args.from }}", to: "{{ args.to }}" }
        retry: { attempts: 3, backoff: 2s, max_backoff: 30s }
        cache: { ttl: 10m }
      - id: summary
        datasource: brain
        messages:
          - role: system
            content: "You are an analyst."
          - role: user
            content: "Activity: {{ steps.users.rows | tojson }}"
      - id: render
        template: |
          📊 *Report {{ args.from }} — {{ args.to }}*

          {{ steps.summary.text }}
```

## Run context

Every template (step params, prompts, `when`, reply texts) is rendered
against one context tree:

```json
{
  "args":    { "...handler args..." },
  "user":    { "id": 1, "username": "alice", "first_name": "Alice",
               "chat_id": 1, "is_admin": true },
  "message": { "text": "/report", "command": "report", "command_args": "" },
  "state":   { "...per-chat state map..." },
  "steps":   { "<step id>": { "...step output..." } },
  "run_id":  "run-18f3a9b2c1d0e5f70",
  "vars":    { "...bot-level constants (bot.vars)..." },
  "event":   { "name": "orders", "source": "orders", "id": "0-42",
               "payload": { "...broker message..." } }
}
```

`run_id` identifies this update/schedule fire in the bot's logs — templates
can echo it to users for issue correlation. `vars` holds the bot-level
constants from `bot.vars`.

Templating is [minijinja](https://docs.rs/minijinja) (Jinja2-compatible).
Built-in yambo filters:

- `tojson` — serialize a value to compact JSON
- `fromjson` — parse a JSON string into a value
- `tg_escape` — escape legacy-Markdown special characters
- `tg_escape_v2` — escape MarkdownV2 special characters
- `truncate` — cut a string to a length (Ansible semantics: the end marker
  counts towards it, `{{ text | truncate(5) }}` → `he...`)

Ansible-style helpers:

| Filter | Example | Result |
|---|---|---|
| `combine` | `{{ {'a': 1} \| combine({'b': 2}) }}` | `{'a': 1, 'b': 2}` (the second object wins) |
| `dict2items` | `{{ {'a': 1} \| dict2items }}` | `[{'key': 'a', 'value': 1}]` |
| `items2dict` | `{{ items \| items2dict }}` | the object again |
| `regex_replace` | `{{ 'order-42' \| regex_replace('order-(\\d+)', 'id=$1') }}` | `id=42` (replacement uses the regex crate syntax `$1`, not Ansible's `\1`) |
| `regex_search` | `{{ 'order-42' \| regex_search('\\d+') }}` | `42`, or nothing when there is no match |
| `regex_findall` | `{{ 'a1b2' \| regex_findall('\\d') }}` | `['1', '2']` |
| `ternary` | `{{ ok \| ternary('yes', 'no') }}` | `yes` / `no` |
| `mandatory` | `{{ value \| mandatory('value is required') }}` | the value, or a step error when it is undefined |
| `flatten` | `{{ [[1,2],[3]] \| flatten }}` | `[1, 2, 3]` (one level) |
| `zip` | `{{ a \| zip(b) }}` | `[[a0, b0], [a1, b1]]` |
| `difference` | `{{ a \| difference(b) }}` | items of `a` that are not in `b` |
| `intersect` | `{{ a \| intersect(b) }}` | items present in both |

## Steps

Each step has an `id` (used as `steps.<id>` in later templates) and exactly
one operation, determined by the referenced datasource's type:

| Datasource type | Required fields | Output |
|---|---|---|
| `postgres` | `action`, `params` | `{ rows: [...], rows_affected }` |
| `http` | `action` | `{ status, body, headers }` |
| `file`, `prometheus`, `influxdb`, `smtp`, `imap`, `vault` | `action` | the value the datasource returns |
| `vector` | `action` (+ named `params`) | array of matches |
| `llm` | `messages` (+ optional `overrides`) | `{ text, json?, usage }` |
| `exec` | `args` (`[]` for none) | `{ stdout, stderr, exit_code }` |
| *(none)* | `template` | rendered string |
| *(none)* | `pipeline` + `args` (map) | nested pipeline's output (string) |
| *(none)* | `metric {name, labels, value}` | `{ name, total }` — custom counter |
| *(none)* | `log {level, message}` | `{ logged: true, message }` |

### Nested pipelines

A step may run another pipeline from the same spec:

```yaml
pipelines:
  fetch_rows:
    steps:
      - id: rows
        datasource: analytics
        action: active_users
        params: { from: "{{ args.from }}" }
  weekly:
    steps:
      - id: data
        pipeline: fetch_rows
        args: { from: "{{ args.from }}" }
      - id: render
        template: "Rows: {{ steps.data }}"
```

- The nested pipeline runs with a **fresh `steps` namespace** (isolation);
  `user`/`message`/`state`/`run_id`/`lang` are inherited, and its `args`
  come from the step's `args` map (templates rendered in the parent).
- The nested output (string) becomes the step output.
- The nested pipeline's own `on_error` applies inside; a failure propagates
  to the parent step (whose fallback mechanisms then apply).
- **Depth is capped at 8** and cycles (`a → b → a`) are rejected by
  validation.

### Custom logging

A `log` step emits a structured log message within the run's tracing span
(so `run_id` is automatically attached in JSON mode):

```yaml
      - id: audit
        when: "{{ steps.orders.rows | length > 0 }}"
        log:
          level: warn                # debug | info (default) | warn | error
          message: "Processed {{ steps.orders.rows | length }} orders for {{ user.username }}"
```

The message is a template rendered against the full run context. Combined
with `when`, this gives conditional logging; combined with DAG edges, it
fires at the right point in the execution graph. The step output is
`{ "logged": true, "message": <rendered> }`.

### Lua transformations

A `lua` step runs a sandboxed Lua script for complex data transformation:

```yaml
      - id: enrich
        lua:
          script: |
            function transform(data)
              data.processed = true
              data.display = data.first .. " " .. data.last
              return data
            end
          input: "{{ steps.raw }}"
```

Three modes:

- **inline `script`** — defines `transform(data)` (or a custom function)
- **`script_file`** — path to a `.lua` file (relative to the spec)
- **`script_file` + `function`** — call a specific function instead of `transform`

The `input` template renders to JSON and is passed to the function as a
Lua table. The returned table is serialized back to JSON as the step
output. The Lua environment is **sandboxed**: `os`, `io`, `require`,
`package`, `dofile`, `loadfile` and `load` are removed.

The interpreter is **bounded**: a transform may execute about 20 million
VM instructions, after which the step fails with a budget error instead of
pinning the thread forever. Lua and WASM transforms run off the async
runtime, so `timeout` applies to them like to any other step.

### WASM transformations

A `wasm` step runs a WebAssembly module in the wasmi interpreter — no
imports, so the module is fully sandboxed:

```yaml
      - id: enrich
        wasm:
          module: "./transforms/enrich.wasm"   # path to a .wasm binary
          function: transform                  # default `transform`
          input: "{{ steps.raw }}"             # rendered to JSON bytes
```

The module must export `memory`, `alloc(size) -> ptr`,
`transform(ptr, len) -> out_ptr` and optionally `dealloc(ptr, size)`. The
host writes the input JSON into memory, calls the function and reads a
u32 LE length prefix followed by the output bytes, which must be valid
JSON. A module that loops forever runs out of fuel (about 100 million
instructions) and fails the step; an output longer than 16 MiB is rejected
before anything is allocated.

### Custom metrics

A `metric` step increments a counter during pipeline runs — application
level monitoring straight from the spec:

```yaml
      - id: track
        metric:
          name: shop_orders_total
          labels:
            kind: "{{ args.kind }}"     # label values are templates
          value: 1                      # optional, default 1
```

The step output is `{ "name": ..., "total": <new value> }`. Counters are
in-memory and reset on restart; export over HTTP via `bot.metrics` (see
[bot_config.md](bot_config.md#metrics)).

Fields belonging to another kind are rejected by validation, so typos never
pass silently.

### `when` — conditional execution

```yaml
- id: report
  when: "steps.users.rows | length > 0"
  ...
```

`when` is a boolean expression. Both raw expressions and `{{ ... }}`-wrapped
forms are accepted. Skipped steps produce **no entry** in `steps` — a later
step referencing them errors, which keeps accidental skips loud.

### `retry` — attempts with exponential backoff

```yaml
retry:
  attempts: 3          # default 1; total attempts
  backoff: 2s          # default 2s; first delay
  max_backoff: 30s     # default 30s; cap for the exponential growth
```

Delays: `backoff`, `2×backoff`, `4×backoff`, ... capped at `max_backoff`.
Each wait is shortened by up to 20 % of jitter (never lengthened), seeded
per pipeline and step, so steps that failed together do not retry in
lockstep.

### `timeout`

Per-step deadline (`timeout: 200ms`). Defaults to the datasource timeout
behavior; the pipeline `timeout` always applies on top. On expiry the step
fails (with retries if configured).

### `cache`

```yaml
cache: { ttl: 10m }
```

Overrides the datasource-level `cache` for this step (see
[datasources.md](datasources.md#caching)). The key covers the datasource,
the operation and everything the call depends on — rendered `params`, the
rendered http request, the rendered redis command, the s3 `get` key or
`list` prefix, the LLM messages with their sampling `overrides` and JSON
mode, or the script / module, function and input of a `lua` / `wasm` step.
Nested pipelines, `metric`, `log` and `template` steps are never cached and
neither are s3 `put` / `delete` actions — declaring `cache` on them is a
validation error instead of a silent no-op.

## DAG mode

By default steps run sequentially in declaration order. When **any** step
declares `depends_on`, the pipeline switches to DAG mode:

```yaml
pipelines:
  report:
    steps:
      - id: users
        datasource: analytics
        action: active_users
        params: { from: "{{ args.from }}" }
      - id: sales
        datasource: analytics
        action: sales
        params: { from: "{{ args.from }}" }
      - id: render
        depends_on: [users, sales]     # waits for both
        template: |
          Users: {{ steps.users.rows | length }}
          Sales: {{ steps.sales.rows | length }}
```

- Independent steps run **concurrently** (fan-out); a step starts once all
  its `depends_on` completed (fan-in).
- `when` conditions are evaluated at launch time. A step whose `when` is
  falsy counts as **skipped**, never as successful: `all_success` dependents
  do not run (Airflow semantics), while `all_done` / `one_failed`
  dependents still launch.
- A failed step (stop policy) **cancels in-flight steps** and fails the
  pipeline (failure notice per `on_error`/`failure_message`); its dependents
  never run. With `on_error: continue` the error is recorded and dependents
  proceed (they fail loudly if they need the missing data).
- **`trigger_rule`** controls when a dependent step launches (Airflow-style;
  default `all_success`):
  - `all_success` — all dependencies succeeded (the default; a failed or
    skipped dependency skips the step).
  - `all_done` — all dependencies reached a terminal state (success,
    failure or skipped). For cleanup/report steps that must always run.
  - `one_failed` — all dependencies are terminal and **at least one
    failed**. For alert steps. A failing dependency needs the pipeline's
    `on_error: continue` policy — a stop policy fails the pipeline before
    the alert can fire.
- Cycles and unknown `depends_on` ids are rejected by validation.
- Nested pipelines participate normally (a nested step is just a step).

```yaml
pipelines:
  guarded_report:
    on_error: continue
    steps:
      - id: fetch
        datasource: analytics
        action: stats
      - id: alert
        depends_on: [fetch]
        trigger_rule: one_failed
        template: "⚠️ Fetch failed: {{ steps.fetch.error }}"
      - id: cleanup
        depends_on: [fetch]
        trigger_rule: all_done
        template: "cleanup ran"
```

## Iteration (`foreach`)

A step may iterate over a rendered JSON array — bulk operations over
query rows, per-item API calls, batch rendering (Ansible `loop` /
Airflow dynamic task mapping):

```yaml
pipelines:
  remind_overdue:
    steps:
      - id: users
        datasource: analytics
        action: overdue_users
      - id: notify
        foreach: "{{ steps.users.rows }}"
        as: user                     # default loop variable is `item`
        parallel: true
        max_concurrent: 5
        pipeline: send_reminder      # runs once per item
        args: { to: "{{ user.id }}" }
      - id: render
        template: |
          Reminder results:
          {% for r in steps.notify %}· {{ r }}
          {% endfor %}
```

- The loop variable is available in all step templates (`{{ item }}` or
  the `as` name); nested pipeline `args` templates see it too.
- The step output is an **array** of per-item results, in input order.
- `parallel: true` runs iterations concurrently, bounded by
  `max_concurrent` (default 5) — protects the datasource from a burst.
  Sequential is the default.
- A failed item fails the whole step (naming the item index); with the
  pipeline's `on_error: continue` the error is recorded on the step.
- `when` applies to the step as a whole, not per item; `retry` and
  `timeout` wrap the whole loop; `cache` caches the collected array.
- The `as` name must not collide with reserved context keys
  (`args`, `user`, `message`, `state`, `steps`, `run_id`, `lang`).

## Sensor steps (`until`)

A step may poll its operation until a condition on the result holds —
waiting for an external job, a file, a lock (Ansible `until` / Airflow
sensors):

```yaml
steps:
  - id: wait_import
    datasource: http
    action: import_status
    until: "{{ steps.wait_import.status == 'done' }}"
    delay: 5s           # pause between attempts (default 5s)
    max_attempts: 12    # default 10; the step fails when exhausted
```

- After each attempt the step output is placed at `steps.<id>` and the
  condition is evaluated against it; the loop stops on the first pass.
- `delay` and `max_attempts` bound the loop; exhaustion fails the step
  naming the attempts. Datasource errors propagate immediately (the
  `retry` layer governs them) — `until` is for conditions, `retry` for
  failures.
- `retry` re-runs the whole poll loop; `timeout` wraps it; `cache`
  caches the final result. `until` cannot be combined with `foreach`.

## Error policies (`on_error`)

| Policy | Behavior |
|---|---|
| `notify` (default) | Pipeline stops at the failing step; the user gets the error text (a progress message is edited into the error notice). The text is the failing step error as-is and may carry technical detail from a datasource — use `abort` or `failure_message` when the audience is not trusted. |
| `abort` | Pipeline stops; the user gets a generic "Pipeline failed."; details only in logs. |
| `continue` | The failing step records `{ "error": "..." }` in `steps` and the pipeline proceeds. Later steps should tolerate missing data. |

Template render failures count as step errors and follow the same policy.

## Hooks (`on_success` / `on_failure`)

A pipeline can run a second, side-effect pipeline when it finishes
(Airflow callbacks):

```yaml
pipelines:
  weekly_report:
    on_success:
      pipeline: mark_done
    on_failure:
      pipeline: diagnose
      chat: -100123456789     # the hook output goes to this chat
    steps:
      - id: build
        datasource: analytics
        action: weekly_rows
```

- The hook sees the **run context of the pipeline that triggered it**
  (`args`, `user`, `state`, `vars`, the step outputs); on failure the error
  text is available under `error`.
- The hook's output is logged and, when the hook has a `chat`, delivered
  there. It never replaces the user-visible reply or the failure notice.
- A failing hook is logged and does not change the outcome of the pipeline
  that triggered it.
- Hooks run for handler, schedule and event runs (not for nested pipelines).
  They follow the run, not the delivery: a schedule whose output was
  suppressed by `notify: changed_only` still runs its `on_success` hook.
- A hook must not reference its own pipeline (validation).

## `always` — cleanup that runs even on failure

A step marked `always: true` runs even when the pipeline is already failing
(Ansible's block/`always`):

```yaml
pipelines:
  order:
    steps:
      - id: reserve
        datasource: stock
        action: reserve
      - id: charge
        datasource: payments
        action: charge
      - id: release
        always: true          # runs even when `charge` failed
        datasource: stock
        action: release
```

- In a **linear** pipeline the step keeps its position: after a failure the
  remaining ordinary steps are skipped, the `always` steps still run.
- In **DAG mode** the `always` steps are not part of the graph — they run
  afterwards, in spec order. They must not declare `depends_on`, and no
  other step may depend on them (validation rejects both).
- The failure of an `always` step is recorded in `steps.<id>`; it fails the
  pipeline only when nothing else failed before (the first error wins).

## Pipeline output

The reply the handler delivers is the rendered output of:

- the step named in `output:`, if set, or
- the **last `template` step** of the pipeline.

Step values are stringified as-is if they are strings; non-template output
steps are pretty-printed JSON. Use `output:` when a pipeline has no template
step.

## Delivering as a document

```yaml
pipelines:
  export:
    as_file: true
    file_name: "report-{{ args.from }}.md"   # template, default "output.txt"
    steps:
      ...
```

With `as_file: true` the pipeline output is sent as a **document** with the
rendered `file_name` (a progress message is deleted first — attachments
cannot replace text). Without it, long outputs are chunked at ~4000
characters on line boundaries; when a chunked result would replace a
progress message and exceeds the edit limit, the progress message is
deleted and the result is sent as fresh chunked messages.
