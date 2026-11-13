# yambo

A Telegram bot framework for Rust with a declarative YAML specification —
openbots-style low-code bots combined with Ansible-like flexibility.

Bots are described entirely in one YAML file:

- **datasources** — named connections to external resources with named,
  parameterized operations: PostgreSQL queries, HTTP endpoints,
  OpenAI-compatible LLM providers, system executables.
- **pipelines** — linear steps that pull from datasources, combine data and
  render the final reply (`when` conditions, retries with backoff, timeouts,
  TTL caching, error policies).
- **handlers** — declarative triggers (commands, exact text, regex, callback
  buttons, fallback) bound to pipelines or static replies.
- **events** — pipelines that run for every message a broker (AMQP, NATS,
  Kafka) delivers.
- **plugins** — named subprocess extensions (JSON-lines protocol) shared by
  the datasources that use them.

Datasources and event brokers live behind cargo features: the binary ships
with all of them (`full`), a minimal build picks what it needs:

```sh
cargo build -p yambo --no-default-features --features postgres,http,llm
```

## Quick start

```sh
# 1. Get a bot token from https://t.me/BotFather

# 2. Validate the example spec (no connections are made; dummy env is fine)
TELEGRAM_BOT_TOKEN=dummy ANALYTICS_DSN=postgres://dummy OPENAI_API_KEY=dummy \
  cargo run -p yambo -- validate examples/bot.yaml

# 3. Run the bot
TELEGRAM_BOT_TOKEN=123456:ABC... \
  ANALYTICS_DSN=postgres://user:pass@localhost/db \
  OPENAI_API_KEY=sk-... \
  cargo run -p yambo -- run examples/bot.yaml
```

Then open a chat with your bot: `/start`, `/uptime`, `/help`, and
`/report <from> <to>` (requires the analytics + LLM datasources).

## Dry-run

Run a pipeline against mock datasource responses — no external calls,
nothing delivered. Great for CI and template checking:

```sh
cargo run -p yambo -- dry-run examples/bot.yaml report \
  --mock mocks.yaml --args '{"from": "monday"}' --steps
```

Mocks map datasource + operation to canned JSON; LLM and exec steps use
the `default` entry. A call without a mock fails naming the datasource
and operation. See [examples/catalog/17_dry_run.yaml](examples/catalog/17_dry_run.yaml).

## CLI

| Command | Purpose |
|---|---|
| `yambo run <config>` | Run the bot (long polling). |
| `yambo validate <config>` | Validate a spec: structure, cross-references, templates. Reports all errors at once. |
| `yambo doctor <config>` | Check persistence and every datasource's connectivity (postgres `SELECT 1`, HTTP reachability, binary presence) with per-check timeouts. |
| `yambo schema [--out file]` | Emit the spec JSON Schema — feed it to [yaml-language-server](https://github.com/redhat-developer/yaml-language-server) (`yaml.schemas`) for IDE autocompletion. |
| `yambo dry-run <config> <pipeline> [--args JSON] [--mock file] [--steps]` | Run a pipeline against mock datasource responses — no external calls, nothing delivered. |

## Example

```yaml
version: 1

bot:
  token: ${TELEGRAM_BOT_TOKEN}

datasources:
  analytics:
    type: postgres
    dsn: ${ANALYTICS_DSN}
    actions:
      active_users:
        sql: "SELECT count(*) AS cnt FROM users WHERE created_at >= $1"
        params: [from]

  brain:
    type: llm
    provider: openai-compatible
    base_url: https://api.openai.com/v1
    api_key: ${OPENAI_API_KEY}
    model: gpt-4o-mini

pipelines:
  report:
    steps:
      - id: users
        datasource: analytics
        action: active_users
        params: { from: "{{ args.from }}" }
        cache: { ttl: 10m }
      - id: summary
        datasource: brain
        messages:
          - role: user
            content: "Summarize: {{ steps.users.rows | tojson }}"
      - id: render
        template: "📊 {{ steps.summary.text }}"

handlers:
  - on:
      command: report
    pipeline: report
    access: admins
    progress: "⏳ Building the report..."
```

See [`examples/bot.yaml`](examples/bot.yaml) for a complete spec,
[`examples/split/`](examples/split/bot.yaml) for a multi-file spec with
`!include`, the configuration reference under
[`docs/config/`](docs/config/bot_config.md) and
[`docs/architecture.md`](docs/architecture.md) for the architecture and
design decisions.

## Environment variables

`${VAR}` and `${VAR:-default}` references are expanded at load time.
Expansion is fail-fast: a missing variable without a default is a load error
naming the variable. Secrets must come from the environment — never inline
them into YAML files.

## Repository layout

```
crates/yambo-core      spec model, pipeline engine, datasources, traits
crates/yambo-teloxide  Telegram Bot API transport adapter (teloxide)
crates/yambo           CLI binary (run / validate / schema)
examples/bot.yaml      complete example spec
docs/                  architecture documentation
openbots/              cloned Go reference project (read-only, not built)
```

## Development

```sh
cargo build
cargo test
```
