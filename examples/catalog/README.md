# Examples catalog

Each file demonstrates one yambo feature. All examples are standalone and
can be validated without running services (dummy env vars are fine):

```sh
TELEGRAM_BOT_TOKEN=dummy cargo run -p yambo -- validate examples/catalog/01_basic.yaml
```

| # | File | Features |
|---|---|---|
| 01 | [01_basic.yaml](01_basic.yaml) | commands, replies, regex, inline keyboards, callbacks, fallback |
| 02 | [02_sql_datasources.yaml](02_sql_datasources.yaml) | postgres, mysql, sqlite, datasource fallback chain |
| 03 | [03_nosql_datasources.yaml](03_nosql_datasources.yaml) | redis commands, S3 get/put/list |
| 04 | [04_analytics_datasources.yaml](04_analytics_datasources.yaml) | ClickHouse JSONEachRow, LLM summarization, log steps |
| 05 | [05_exec_and_plugin.yaml](05_exec_and_plugin.yaml) | exec (system binaries), plugin (persistent subprocess), on_error fallback pipeline |
| 06 | [06_dag_pipelines.yaml](06_dag_pipelines.yaml) | DAG fan-out/fan-in with `depends_on`, concurrent execution |
| 07 | [07_fallbacks.yaml](07_fallbacks.yaml) | datasource chains, `on_error: {fallback}`, `failure_message` |
| 08 | [08_lua_transforms.yaml](08_lua_transforms.yaml) | Lua sandboxed transformation steps |
| 09 | [09_metrics_and_logging.yaml](09_metrics_and_logging.yaml) | custom counters, structured logging, Prometheus export |
| 10 | [10_dialog_simple.yaml](10_dialog_simple.yaml) | dialogs with validation (text, int, choices) |
| 11 | [11_dialog_chains.yaml](11_dialog_chains.yaml) | chained dialogs, `/back`, `/cancel`, answer accumulation |
| 12 | [12_i18n.yaml](12_i18n.yaml) | message catalog, language resolution, `/language` |
| 13 | [13_schedules.yaml](13_schedules.yaml) | cron-triggered pipelines |
| 14 | [14_vault_secrets.yaml](14_vault_secrets.yaml) | HashiCorp Vault KV v2 secrets |
| 15 | [15_shop.yaml](15_shop.yaml) | shop scenario: catalog, Lua pagination, cart in state, checkout dialog chain |
| 16 | [16_foreach.yaml](16_foreach.yaml) | `foreach` bulk iterations, `parallel` + `max_concurrent`, nested pipeline per item |
| 17 | [17_dry_run.yaml](17_dry_run.yaml) | `dry-run` on mock datasource responses (CI / template checking) |
| 18 | [18_throttling.yaml](18_throttling.yaml) | per-user token buckets, per-handler `rate`, admin exemption, custom notice, outbound pacing |

Multi-file spec: see [`examples/split/`](../split/bot.yaml) for `!include` /
`import:` directives. Flagship example: [`examples/bot.yaml`](../bot.yaml).
