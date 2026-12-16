//! Semantic validation of a loaded spec: cross-reference checks, duplicate
//! detection and template/expression compilation checks.
//!
//! Collects ALL errors (never fail-fast) so the user can fix everything in
//! one round-trip. Structural errors (syntax, unknown fields) already failed
//! during deserialization.

use std::collections::HashSet;

use crate::expr::Expr;

use super::dialog::{FieldType, ValidateSpec};
use super::ds::DatasourceSpec;
use super::handler::{BaseTrigger, MarkupSpec};
use super::pipeline::{OnError, StepKind};
use super::{BotSpec, PersistenceBackend, SPEC_VERSION};

/// Telegram callback_data budget; dialog callbacks carry the `dlg:` prefix,
/// a step id and the choice value.
const CALLBACK_DATA_LIMIT: usize = 64;

/// Highest `bot.limits.outbound.global_max` accepted: Telegram's ceiling
/// even with paid broadcasts, so a larger value can only be a mistake.
const MAX_OUTBOUND_GLOBAL: u32 = 1000;

pub fn validate(spec: &BotSpec) -> Vec<String> {
    let expr = Expr::new();
    let mut errors = Vec::new();

    validate_version(spec, &expr, &mut errors);
    validate_datasources(spec, &expr, &mut errors);
    validate_pipelines(spec, &expr, &mut errors);
    validate_dialogs(spec, &expr, &mut errors);
    validate_schedules(spec, &expr, &mut errors);
    validate_events(spec, &expr, &mut errors);
    validate_on_error_fallback(spec, &mut errors);
    validate_handlers(spec, &expr, &mut errors);
    validate_persistence(spec, &mut errors);

    errors
}

fn validate_version(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    if spec.version != SPEC_VERSION {
        errors.push(format!(
            "spec version must be {SPEC_VERSION}, got {}",
            spec.version
        ));
    }
    if spec.bot.token.is_empty() {
        errors.push("bot.token must not be empty".to_string());
    }
    if let Some(reply) = &spec.bot.default_reply {
        check_template(reply, "bot.default_reply", expr, errors);
    }
    if let Some(rate) = &spec.bot.limits.rate {
        validate_rate(rate, "bot.limits.rate", expr, errors);
    }
    if let Some(out) = &spec.bot.limits.outbound {
        if out.global_max > MAX_OUTBOUND_GLOBAL {
            errors.push(format!(
                "bot.limits.outbound: global_max must not exceed {MAX_OUTBOUND_GLOBAL} messages per second (Telegram's ceiling)"
            ));
        }
    }
    let mut chain_errors = Vec::new();
    validate_dialog_chains(spec, &mut chain_errors);
    errors.extend(chain_errors);
    if let Some(m) = &spec.bot.metrics {
        let label = "bot.metrics";
        if m.address.parse::<std::net::SocketAddr>().is_err() {
            errors.push(format!(
                "{label}: invalid address '{}' (expected ip:port)",
                m.address
            ));
        }
        if !m.path.starts_with('/') {
            errors.push(format!(
                "{label}: path must start with '/', got '{}'",
                m.path
            ));
        }
    }
    if let Some(secrets) = &spec.bot.secrets {
        if let Some(vault) = &secrets.vault {
            let label = "bot.secrets.vault";
            if vault.url.trim().is_empty()
                || (!vault.url.trim().starts_with("http://")
                    && !vault.url.trim().starts_with("https://"))
            {
                errors.push(format!(
                    "{label}: url must start with 'http://' or 'https://'"
                ));
            }
            if vault.token.trim().is_empty() {
                errors.push(format!("{label}: token must not be empty"));
            }
            if vault.paths.is_empty() {
                errors.push(format!("{label}: paths must not be empty"));
            }
        }
    }
    if let Some(i18n) = &spec.bot.i18n {
        let label = "bot.i18n";
        if i18n.languages.is_empty() {
            errors.push(format!("{label}: languages must not be empty"));
        }
        if !i18n.languages.contains(&i18n.default) {
            errors.push(format!(
                "{label}: default language '{}' must be listed in languages",
                i18n.default
            ));
        }
        if i18n.languages.len() != i18n.languages.iter().collect::<HashSet<_>>().len() {
            errors.push(format!("{label}: duplicate languages"));
        }
        for (key, entry) in &i18n.messages {
            if !entry.contains_key(&i18n.default) {
                errors.push(format!(
                    "{label}: message '{key}' must have a '{}' entry (the default language)",
                    i18n.default
                ));
            }
        }
    }
    // `llm_per_day: 0` is legal and disables LLM calls entirely.

    if let Some(webhook) = &spec.bot.webhook {
        let label = "bot.webhook";
        match reqwest::Url::parse(&webhook.url) {
            Ok(u) => {
                if u.scheme() != "https" {
                    errors.push(format!(
                        "{label}: url must use https (Telegram requirement), got '{}'",
                        webhook.url
                    ));
                }
                let port = u.port_or_known_default().unwrap_or(443);
                if !matches!(port, 443 | 80 | 88 | 8443) {
                    errors.push(format!(
                        "{label}: url port {port} is not supported by Telegram \
                         (use 443, 80, 88 or 8443)"
                    ));
                }
            }
            Err(e) => errors.push(format!("{label}: invalid url '{}': {e}", webhook.url)),
        }
        if webhook.address.parse::<std::net::SocketAddr>().is_err() {
            errors.push(format!(
                "{label}: invalid address '{}' (expected ip:port)",
                webhook.address
            ));
        }
        match &webhook.secret_token {
            None => errors.push(format!(
                "{label}: secret_token is required — without it anyone who can reach the listener can post updates"
            )),
            Some(token) => {
            if token.is_empty() || token.len() > 256 {
                errors.push(format!(
                    "{label}: secret_token must be 1-256 characters long"
                ));
            }
            if !token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                errors.push(format!(
                    "{label}: secret_token may only contain [A-Za-z0-9_-]"
                ));
            }
            }
        }
    }

    if let Some(proxy) = &spec.bot.proxy {
        let label = "bot.proxy";
        // What reqwest accepts; SOCKS needs its `socks` feature, which the
        // Telegram transport enables.
        const SCHEMES: [&str; 6] = ["http", "https", "socks4", "socks4a", "socks5", "socks5h"];
        match reqwest::Url::parse(proxy) {
            Ok(u) => {
                if !SCHEMES.contains(&u.scheme()) {
                    errors.push(format!(
                        "{label}: unsupported scheme '{}' (use one of: {})",
                        u.scheme(),
                        SCHEMES.join(", ")
                    ));
                } else if u.host_str().is_none_or(|h| h.is_empty()) {
                    errors.push(format!("{label}: url '{proxy}' has no host"));
                }
            }
            Err(e) => errors.push(format!("{label}: invalid url '{proxy}': {e}")),
        }
    }
}

fn validate_datasources(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    for (name, plugin) in &spec.plugins {
        if plugin.command.is_empty() || plugin.command[0].trim().is_empty() {
            errors.push(format!("plugin '{name}': command must not be empty"));
        }
    }
    for (name, ds) in &spec.datasources {
        if !datasource_compiled_in(ds) {
            errors.push(format!(
                "datasource '{name}' ({}): type is not compiled in — enable the '{}' feature",
                ds.type_name(),
                ds.type_name()
            ));
        }
        match ds {
            DatasourceSpec::Postgres(p) => {
                if p.actions.is_empty() {
                    errors.push(format!("datasource '{name}': postgres datasource has no actions"));
                }
                for (qn, q) in &p.actions {
                    if q.sql.trim().is_empty() {
                        errors.push(format!("datasource '{name}', query '{qn}': sql is empty"));
                    }
                    let mut seen = HashSet::new();
                    for param in &q.params {
                        if !seen.insert(param.as_str()) {
                            errors.push(format!(
                                "datasource '{name}', query '{qn}': duplicate parameter '{param}'"
                            ));
                        }
                    }
                    check_sql_params(
                        &q.sql,
                        &q.params,
                        &format!("datasource '{name}', query '{qn}'"),
                        errors,
                    );
                }
            }
            DatasourceSpec::Sqlite(s) => {
                if s.path.trim().is_empty() {
                    errors.push(format!("datasource '{name}': sqlite path must not be empty"));
                }
                if s.actions.is_empty() {
                    errors.push(format!("datasource '{name}': sqlite datasource has no actions"));
                }
                for (qn, q) in &s.actions {
                    if q.sql.trim().is_empty() {
                        errors.push(format!("datasource '{name}', query '{qn}': sql is empty"));
                    }
                    check_sql_params(
                        &q.sql,
                        &q.params,
                        &format!("datasource '{name}', query '{qn}'"),
                        errors,
                    );
                }
            }
            DatasourceSpec::Plugin(pl) => {
                match &pl.plugin {
                    Some(plugin_name) => {
                        if !spec.plugins.contains_key(plugin_name) {
                            errors.push(format!(
                                "datasource '{name}': unknown plugin '{plugin_name}' (not in the 'plugins:' registry)"
                            ));
                        }
                        if !pl.command.is_empty()
                            || !pl.env.is_empty()
                            || pl.cwd.is_some()
                            || pl.timeout.is_some()
                        {
                            errors.push(format!(
                                "datasource '{name}': a plugin from the registry must not define 'command', 'env', 'cwd' or 'timeout'"
                            ));
                        }
                    }
                    None => {
                        if pl.command.is_empty() || pl.command[0].trim().is_empty() {
                            errors.push(format!(
                                "datasource '{name}': plugin command must not be empty (or set 'plugin' to a registry entry)"
                            ));
                        }
                    }
                }
                if pl.actions.is_empty() {
                    errors.push(format!("datasource '{name}': plugin datasource has no actions"));
                }
                for op_name in pl.actions.keys() {
                    if op_name.trim().is_empty() {
                        errors.push(format!("datasource '{name}': action name must not be empty"));
                    }
                }
            }
            DatasourceSpec::Clickhouse(c) => {
                let url_ok = c.url.trim().starts_with("http://")
                    || c.url.trim().starts_with("https://");
                if !url_ok {
                    errors.push(format!(
                        "datasource '{name}': clickhouse url must start with 'http://' or 'https://'"
                    ));
                }
                if c.actions.is_empty() {
                    errors.push(format!("datasource '{name}': clickhouse datasource has no actions"));
                }
                for (qn, q) in &c.actions {
                    if q.sql.trim().is_empty() {
                        errors.push(format!("datasource '{name}', query '{qn}': sql is empty"));
                    }
                    // Check that every declared param appears as {name: in the SQL.
                    for pname in &q.params {
                        if !q.sql.contains(&format!("{{{pname}:")) {
                            errors.push(format!(
                                "datasource '{name}', query '{qn}': param '{pname}' is not used in the SQL as '{{{pname}:...}}'"
                            ));
                        }
                    }
                }
            }
            DatasourceSpec::Mysql(m) => {
                if m.dsn.trim().is_empty() || !m.dsn.trim().starts_with("mysql") {
                    errors.push(format!(
                        "datasource '{name}': mysql dsn must start with 'mysql://'"
                    ));
                }
                if m.actions.is_empty() {
                    errors.push(format!("datasource '{name}': mysql datasource has no actions"));
                }
                for (qn, q) in &m.actions {
                    if q.sql.trim().is_empty() {
                        errors.push(format!("datasource '{name}', query '{qn}': sql is empty"));
                    }
                    check_sql_params(
                        &q.sql,
                        &q.params,
                        &format!("datasource '{name}', query '{qn}'"),
                        errors,
                    );
                }
            }
            DatasourceSpec::Redis(r) => {
                let url_ok = r.url.trim().starts_with("redis://")
                    || r.url.trim().starts_with("rediss://");
                if !url_ok {
                    errors.push(format!(
                        "datasource '{name}': redis url must start with 'redis://' or 'rediss://'"
                    ));
                } else if !redis_url_is_well_formed(&r.url) {
                    errors.push(format!(
                        "datasource '{name}': redis url must look like redis://[user:password@]host[:port][/db]"
                    ));
                }
                if r.actions.is_empty() {
                    errors.push(format!("datasource '{name}': redis datasource has no actions"));
                }
                for (cn, parts) in &r.actions {
                    if parts.is_empty() {
                        errors.push(format!(
                            "datasource '{name}', action '{cn}': command parts must have at least the command name"
                        ));
                    }
                    for (i, part) in parts.iter().enumerate() {
                        check_template(
                            part,
                            &format!("datasource '{name}', action '{cn}' part #{i}"),
                            expr,
                            errors,
                        );
                    }
                }
            }
            DatasourceSpec::S3(s) => {
                let url_ok = s.url.trim() == "memory://" || s.url.trim().starts_with("s3://");
                if !url_ok {
                    errors.push(format!(
                        "datasource '{name}': s3 url must be 's3://bucket' or 'memory://'"
                    ));
                }
                if s.actions.is_empty() {
                    errors.push(format!("datasource '{name}': s3 datasource has no actions"));
                }
                for (on, op) in &s.actions {
                    let actions = [
                        op.get.is_some(),
                        op.put.is_some(),
                        op.delete.is_some(),
                        op.list.is_some(),
                    ];
                    let count = actions.into_iter().filter(|v| *v).count();
                    if count != 1 {
                        errors.push(format!(
                            "datasource '{name}', op '{on}': exactly one of get/put/delete/list is required"
                        ));
                    }
                    if let Some(key) = &op.get {
                        check_template(key, &format!("datasource '{name}', op '{on}' get key"), expr, errors);
                    }
                    if let Some(put) = &op.put {
                        if put.key.trim().is_empty() {
                            errors.push(format!(
                                "datasource '{name}', op '{on}': put key must not be empty"
                            ));
                        }
                        check_template(&put.key, &format!("datasource '{name}', op '{on}' put key"), expr, errors);
                        // Body: string template or an object of templates.
                        match &put.body {
                            serde_json::Value::String(tpl) => {
                                check_template(tpl, &format!("datasource '{name}', op '{on}' put body"), expr, errors);
                            }
                            serde_json::Value::Object(map) => {
                                for (k, v) in map {
                                    if let Some(tpl) = v.as_str() {
                                        check_template(tpl, &format!("datasource '{name}', op '{on}' put body '{k}'"), expr, errors);
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    if let Some(key) = &op.delete {
                        check_template(key, &format!("datasource '{name}', op '{on}' delete key"), expr, errors);
                    }
                    if let Some(list) = &op.list {
                        if let Some(prefix) = &list.prefix {
                            check_template(prefix, &format!("datasource '{name}', op '{on}' list prefix"), expr, errors);
                        }
                    }
                }
            }
            DatasourceSpec::Http(h) => {
                if reqwest::Url::parse(&h.base_url).is_err() {
                    errors.push(format!(
                        "datasource '{name}': invalid base_url '{}'",
                        h.base_url
                    ));
                }
                if h.actions.is_empty() {
                    errors.push(format!("datasource '{name}': http datasource has no actions"));
                }
                for (en, e) in &h.actions {
                    check_template(&e.path, &format!("datasource '{name}', endpoint '{en}' path"), expr, errors);
                    let trimmed = e.path.trim();
                    if (trimmed.starts_with("http://") || trimmed.starts_with("https://"))
                        && !e.allow_absolute
                    {
                        errors.push(format!(
                            "datasource '{name}', endpoint '{en}': path is an absolute URL — set 'allow_absolute: true' to target another host, or use a relative path"
                        ));
                    }
                    for (k, v) in &e.query {
                        check_template(v, &format!("datasource '{name}', endpoint '{en}' query '{k}'"), expr, errors);
                    }
                    for (k, v) in &e.headers {
                        check_template(v, &format!("datasource '{name}', endpoint '{en}' header '{k}'"), expr, errors);
                    }
                }
            }
            DatasourceSpec::Llm(l) => {
                if reqwest::Url::parse(&l.base_url).is_err() {
                    errors.push(format!("datasource '{name}': invalid base_url '{}'", l.base_url));
                }
                if l.api_key.is_empty() {
                    errors.push(format!("datasource '{name}': api_key must not be empty"));
                }
                if l.model.is_empty() {
                    errors.push(format!("datasource '{name}': model must not be empty"));
                }
            }
            DatasourceSpec::Exec(e) => {
                if e.argv.is_empty() || e.argv[0].trim().is_empty() {
                    errors.push(format!("datasource '{name}': exec datasource requires a non-empty argv"));
                }
            }
            DatasourceSpec::File(f) => {
                if f.actions.is_empty() {
                    errors.push(format!("datasource '{name}': file datasource has no actions"));
                }
                for (an, a) in &f.actions {
                    if a.path.trim().is_empty() {
                        errors.push(format!("datasource '{name}', action '{an}': path must not be empty"));
                    }
                }
            }
            DatasourceSpec::Prometheus(p) => {
                if reqwest::Url::parse(&p.url).is_err() {
                    errors.push(format!("datasource '{name}': invalid url '{}'", p.url));
                }
                if p.actions.is_empty() {
                    errors.push(format!("datasource '{name}': prometheus datasource has no actions"));
                }
                for (an, a) in &p.actions {
                    if a.query.trim().is_empty() {
                        errors.push(format!("datasource '{name}', action '{an}': query must not be empty"));
                    }
                    // A range query needs both ends: with only `start` the
                    // runtime would silently run an instant query instead.
                    if a.start.is_some() != a.end.is_some() {
                        errors.push(format!(
                            "datasource '{name}', action '{an}': a range query needs both 'start' and 'end' (only '{}' is set)",
                            if a.start.is_some() { "start" } else { "end" }
                        ));
                    }
                }
            }
            DatasourceSpec::Influxdb(i) => {
                if reqwest::Url::parse(&i.url).is_err() {
                    errors.push(format!("datasource '{name}': invalid url '{}'", i.url));
                }
                if i.actions.is_empty() {
                    errors.push(format!("datasource '{name}': influxdb datasource has no actions"));
                }
                for (an, a) in &i.actions {
                    if a.query.trim().is_empty() {
                        errors.push(format!("datasource '{name}', action '{an}': query must not be empty"));
                    }
                }
            }
            DatasourceSpec::Vector(v) => {
                if reqwest::Url::parse(&v.url).is_err() {
                    errors.push(format!("datasource '{name}': invalid url '{}'", v.url));
                }
                if v.collection.trim().is_empty() {
                    errors.push(format!("datasource '{name}': vector collection must not be empty"));
                }
                if v.actions.is_empty() {
                    errors.push(format!("datasource '{name}': vector datasource has no actions"));
                }
                if let Some(emb) = &v.embedding {
                    if reqwest::Url::parse(&emb.url).is_err() {
                        errors.push(format!("datasource '{name}': invalid embedding url '{}'", emb.url));
                    }
                    if emb.model.trim().is_empty() {
                        errors.push(format!("datasource '{name}': embedding model must not be empty"));
                    }
                }
            }
            DatasourceSpec::Smtp(s) => {
                if s.host.trim().is_empty() {
                    errors.push(format!("datasource '{name}': smtp host must not be empty"));
                }
                if s.from.trim().is_empty() {
                    errors.push(format!("datasource '{name}': smtp from must not be empty"));
                }
                if s.actions.is_empty() {
                    errors.push(format!("datasource '{name}': smtp datasource has no actions"));
                }
                for (an, a) in &s.actions {
                    if a.to.is_empty() {
                        errors.push(format!("datasource '{name}', action '{an}': at least one recipient is required"));
                    }
                }
            }
            DatasourceSpec::Imap(i) => {
                if i.host.trim().is_empty() {
                    errors.push(format!("datasource '{name}': imap host must not be empty"));
                }
                if i.username.trim().is_empty() {
                    errors.push(format!("datasource '{name}': imap username must not be empty"));
                }
                if i.actions.is_empty() {
                    errors.push(format!("datasource '{name}': imap datasource has no actions"));
                }
            }
            DatasourceSpec::Vault(v) => {
                if v.url.trim().is_empty() {
                    errors.push(format!("datasource '{name}': vault url must not be empty"));
                }
                if v.token.trim().is_empty() {
                    errors.push(format!("datasource '{name}': vault token must not be empty"));
                }
                if v.actions.is_empty() {
                    errors.push(format!("datasource '{name}': vault datasource has no actions"));
                }
                for (an, a) in &v.actions {
                    if a.path.trim().is_empty() {
                        errors.push(format!("datasource '{name}', action '{an}': path must not be empty"));
                    }
                }
            }
        }
    }
}

fn validate_pipelines(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    for (name, pl) in &spec.pipelines {
        if pl.steps.is_empty() {
            errors.push(format!("pipeline '{name}': must have at least one step"));
            continue;
        }
        let mut ids = HashSet::new();
        let mut has_template_step = false;
        for step in &pl.steps {
            let step_id = &step.id;
            if !ids.insert(step_id.as_str()) {
                errors.push(format!("pipeline '{name}': duplicate step id '{step_id}'"));
            }
            if let Some(when) = &step.when {
                check_expr(when, &format!("pipeline '{name}', step '{step_id}' when"), expr, errors);
            }
            if let Some(until) = &step.until {
                check_expr(until, &format!("pipeline '{name}', step '{step_id}' until"), expr, errors);
                if step.foreach.is_some() {
                    errors.push(format!(
                        "pipeline '{name}', step '{step_id}': until cannot be combined with foreach"
                    ));
                }
            }
            if step.until_max_attempts == Some(0) {
                errors.push(format!(
                    "pipeline '{name}', step '{step_id}': max_attempts must be at least 1"
                ));
            }
            if let Some(fbs) = &step.fallback_datasources {
                validate_datasource_fallbacks(spec, name, step_id, fbs, errors);
            }
            if let Some(foreach) = &step.foreach {
                check_template(
                    foreach,
                    &format!("pipeline '{name}', step '{step_id}' foreach"),
                    expr,
                    errors,
                );
            }
            if let Some(as_name) = &step.as_var {
                if matches!(
                    as_name.as_str(),
                    "args" | "user" | "message" | "state" | "steps" | "run_id" | "lang" | "vars"
                        | "event"
                ) {
                    errors.push(format!(
                        "pipeline '{name}', step '{step_id}': 'as: {as_name}' collides with a reserved context key"
                    ));
                }
            }
            if step.max_concurrent == Some(0) {
                errors.push(format!(
                    "pipeline '{name}', step '{step_id}': max_concurrent must be at least 1"
                ));
            }
            if step.cache.is_some() {
                let kind = step
                    .kind(step.datasource.as_deref().and_then(|n| spec.datasources.get(n)));
                match kind {
                    Some(StepKind::Metric)
                    | Some(StepKind::Log)
                    | Some(StepKind::Pipeline)
                    | Some(StepKind::Template) => {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': 'cache' is not supported for metric, log, template and nested pipeline steps (side effects and isolated runs are never cached, a template render costs less than the lookup)"
                        ));
                    }
                    Some(StepKind::S3) => {
                        let ds = step.datasource.as_deref().unwrap_or_default();
                        let action = step.action.as_deref().unwrap_or_default();
                        if let Some(crate::spec::ds::DatasourceSpec::S3(s3)) =
                            spec.datasources.get(ds)
                        {
                            if let Some(op) = s3.actions.get(action) {
                                if op.put.is_some() || op.delete.is_some() {
                                    errors.push(format!(
                                        "pipeline '{name}', step '{step_id}': 'cache' is not supported for s3 put/delete actions"
                                    ));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            match (
                step.datasource.is_some(),
                step.kind(
                    step.datasource
                        .as_deref()
                        .and_then(|n| spec.datasources.get(n)),
                ),
            ) {
                (false, Some(StepKind::Template)) => {
                    has_template_step = true;
                    check_template(
                        step.template.as_deref().unwrap_or(""),
                        &format!("pipeline '{name}', step '{step_id}' template"),
                        expr,
                        errors,
                    );
                }
                (false, Some(StepKind::Wasm)) => {
                    let Some(ws) = &step.wasm else { continue };
                    if ws.module.trim().is_empty() {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': wasm module path must not be empty"
                        ));
                    }
                    if let Some(input) = &ws.input {
                        check_template(input, &format!("pipeline '{name}', step '{step_id}' wasm input"), expr, errors);
                    }
                    // Forbidden sibling fields
                    if step.action.is_some()
                        || step.messages.is_some()
                        || step.template.is_some()
                        || step.pipeline.is_some()
                        || step.metric.is_some()
                        || step.log.is_some()
                        || step.lua.is_some()
                        || step.params.is_some()
                        || step.args.is_some()
                    {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': wasm steps take only 'wasm' and 'when'/'retry'/'timeout'/'cache'"
                        ));
                    }
                }
                (false, Some(StepKind::Lua)) => {
                    let Some(lua_spec) = &step.lua else { continue };
                    // Exactly one of script / script_file
                    let has_script = lua_spec.script.is_some();
                    let has_file = lua_spec.script_file.is_some();
                    if has_script == has_file {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': lua step requires exactly one of 'script' or 'script_file'"
                        ));
                    }
                    // Check that script file exists (best effort; path may be dynamic)
                    if let Some(file) = &lua_spec.script_file {
                        check_template(
                            file,
                            &format!("pipeline '{name}', step '{step_id}' lua script_file"),
                            expr,
                            errors,
                        );
                    }
                    // Input template compile check
                    if let Some(input) = &lua_spec.input {
                        check_template(input, &format!("pipeline '{name}', step '{step_id}' lua input"), expr, errors);
                    }
                    // Forbidden sibling fields
                    if step.action.is_some()
                        || step.messages.is_some()
                        || step.template.is_some()
                        || step.pipeline.is_some()
                        || step.metric.is_some()
                        || step.log.is_some()
                        || step.params.is_some()
                        || step.args.is_some()
                    {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': lua steps take only 'lua' and 'when'/'retry'/'timeout'/'cache'"
                        ));
                    }
                }
                (false, Some(StepKind::Log)) => {
                    let Some(log_spec) = &step.log else { continue };
                    check_template(
                        &log_spec.message,
                        &format!("pipeline '{name}', step '{step_id}' log message"),
                        expr,
                        errors,
                    );
                    // Forbidden sibling fields
                    if step.action.is_some()
                        || step.messages.is_some()
                        || step.template.is_some()
                        || step.pipeline.is_some()
                        || step.metric.is_some()
                        || step.params.is_some()
                        || step.args.is_some()
                    {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': log steps take only 'log' and 'when'/'retry'/'timeout'/'cache'"
                        ));
                    }
                }
                (false, Some(StepKind::Metric)) => {
                    let Some(ms) = &step.metric else { continue };
                    if ms.name.trim().is_empty() {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': metric name must not be empty"
                        ));
                    }
                    if let Some(labels) = &ms.labels {
                        for (k, v) in labels {
                            check_template(
                                v,
                                &format!("pipeline '{name}', step '{step_id}' metric label '{k}'"),
                                expr,
                                errors,
                            );
                        }
                    }
                }
                (false, Some(StepKind::Pipeline)) => {
                    let target = step.pipeline.as_deref().unwrap_or_default();
                    if !spec.pipelines.contains_key(target) {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': unknown pipeline '{target}'"
                        ));
                    }
                    if step.action.is_some()
                        || step.messages.is_some()
                        || step.template.is_some()
                        || step.params.is_some()
                    {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': nested pipeline steps take only 'pipeline' and 'args'"
                        ));
                    }
                    if let Some(args) = &step.args {
                        if args.as_map().is_none() {
                            errors.push(format!(
                                "pipeline '{name}', step '{step_id}': nested pipeline 'args' must be a map of templates"
                            ));
                        } else {
                            for (k, v) in args.as_map().unwrap() {
                                check_template(
                                    v,
                                    &format!("pipeline '{name}', step '{step_id}' arg '{k}'"),
                                    expr,
                                    errors,
                                );
                            }
                        }
                    }
                }
                (false, _) => {
                    errors.push(format!(
                        "pipeline '{name}', step '{step_id}': must define either a datasource with an operation, a template, or a nested pipeline"
                    ));
                }
                (true, None) => {
                    let ds_name = step.datasource.as_deref().unwrap_or_default();
                    if !spec.datasources.contains_key(ds_name) {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': unknown datasource '{ds_name}'"
                        ));
                    } else {
                        errors.push(format!(
                            "pipeline '{name}', step '{step_id}': references a datasource but defines no operation (action/messages/args)"
                        ));
                    }
                }
                (true, Some(kind)) => {
                    validate_step_operation(spec, name, step_id, step, kind, expr, errors);
                }
            }
        }
        if let Some(msg) = &pl.failure_message {
            check_template(msg, &format!("pipeline '{name}' failure_message"), expr, errors);
        }
        for (field, hook) in [("on_success", &pl.on_success), ("on_failure", &pl.on_failure)] {
            let Some(hook) = hook else { continue };
            if !spec.pipelines.contains_key(&hook.pipeline) {
                errors.push(format!(
                    "pipeline '{name}': {field} references unknown pipeline '{}'",
                    hook.pipeline
                ));
            }
            if hook.pipeline == *name {
                errors.push(format!(
                    "pipeline '{name}': {field} must not reference the pipeline itself"
                ));
            }
        }
        match &pl.output {
            Some(out) => {
                if !ids.contains(out.as_str()) {
                    errors.push(format!(
                        "pipeline '{name}': output references unknown step '{out}'"
                    ));
                }
            }
            None => {
                let has_nested_step = pl
                    .steps
                    .iter()
                    .any(|s| s.datasource.is_none() && s.pipeline.is_some());
                if !has_template_step && !has_nested_step {
                    errors.push(format!(
                        "pipeline '{name}': needs a template step, a nested pipeline step, or an explicit output step"
                    ));
                }
            }
        }
    }

    let mut nesting_errors = Vec::new();
    validate_pipeline_nesting(spec, &mut nesting_errors);
    errors.extend(nesting_errors);
    let mut dag_errors = Vec::new();
    validate_pipeline_dag(spec, &mut dag_errors);
    errors.extend(dag_errors);
}

/// `depends_on` edges: ids must exist within the same pipeline and the DAG
/// must be acyclic (colored DFS per pipeline that uses DAG mode).
fn validate_pipeline_dag(spec: &BotSpec, errors: &mut Vec<String>) {
    for (name, pl) in &spec.pipelines {
        let dag = pl.steps.iter().any(|s| s.depends_on.is_some());
        if !dag {
            continue;
        }
        let ids: HashSet<&str> = pl.steps.iter().map(|s| s.id.as_str()).collect();
        let mut edges: std::collections::HashMap<&str, Vec<&str>> =
            std::collections::HashMap::new();
        for s in &pl.steps {
            for dep in s.depends_on.iter().flatten() {
                if !ids.contains(dep.as_str()) {
                    errors.push(format!(
                        "pipeline '{name}', step '{}': depends_on references unknown step '{dep}'",
                        s.id
                    ));
                }
                edges.entry(s.id.as_str()).or_default().push(dep.as_str());
                // `always` steps run after the DAG: nothing may wait for them.
                if pl.steps.iter().any(|d| d.id == *dep && d.always) {
                    errors.push(format!(
                        "pipeline '{name}', step '{}': must not depend on the 'always' step '{dep}'",
                        s.id
                    ));
                }
            }
            if s.always && s.depends_on.is_some() {
                errors.push(format!(
                    "pipeline '{name}', step '{}': 'always' steps must not declare 'depends_on'",
                    s.id
                ));
            }
        }
        enum Color {
            White,
            Gray,
            Black,
        }
        let mut color: std::collections::HashMap<&str, Color> =
            pl.steps.iter().map(|s| (s.id.as_str(), Color::White)).collect();
        for s in &pl.steps {
            fn dfs<'a>(
                step: &'a str,
                edges: &std::collections::HashMap<&'a str, Vec<&'a str>>,
                color: &mut std::collections::HashMap<&'a str, Color>,
                pipeline: &str,
                errors: &mut Vec<String>,
            ) {
                color.insert(step, Color::Gray);
                if let Some(deps) = edges.get(step) {
                    for dep in deps {
                        match color.get(dep) {
                            Some(Color::Gray) => {
                                errors.push(format!(
                                    "pipeline '{pipeline}': depends_on cycle detected through step '{dep}'"
                                ));
                            }
                            Some(Color::White) => dfs(dep, edges, color, pipeline, errors),
                            _ => {}
                        }
                    }
                }
                color.insert(step, Color::Black);
            }
            if matches!(color.get(s.id.as_str()), Some(Color::White)) {
                dfs(s.id.as_str(), &edges, &mut color, name, errors);
            }
        }
    }
}

/// Static cycle detection over pipeline→pipeline edges (nested pipeline
/// steps). Runtime depth caps back this up.
fn validate_pipeline_nesting(spec: &BotSpec, errors: &mut Vec<String>) {
    let edges: std::collections::HashMap<&str, Vec<&str>> = spec
        .pipelines
        .iter()
        .map(|(name, pl)| {
            let targets: Vec<&str> = pl
                .steps
                .iter()
                .filter(|s| s.datasource.is_none() && s.pipeline.is_some())
                .filter_map(|s| s.pipeline.as_deref())
                .collect();
            (name.as_str(), targets)
        })
        .collect();

    for (name, pl) in &spec.pipelines {
        let target: Vec<&str> = pl
            .steps
            .iter()
            .filter(|s| s.datasource.is_none() && s.pipeline.is_some())
            .filter_map(|s| s.pipeline.as_deref())
            .collect();
        for t in target {
            // DFS from the target: reaching `name` again means a cycle.
            let mut seen = HashSet::new();
            let mut stack = vec![t];
            while let Some(cur) = stack.pop() {
                if cur == name.as_str() {
                    errors.push(format!(
                        "pipeline '{name}': nested pipeline cycle detected through '{t}'"
                    ));
                    stack.clear();
                    break;
                }
                if seen.insert(cur) {
                    if let Some(nexts) = edges.get(cur) {
                        stack.extend(nexts.iter().copied());
                    }
                }
            }
        }
    }
}

fn validate_step_operation(
    spec: &BotSpec,
    pipeline: &str,
    step_id: &str,
    step: &super::pipeline::StepSpec,
    kind: StepKind,
    expr: &Expr,
    errors: &mut Vec<String>,
) {
    let ds_name = step.datasource.as_deref().unwrap_or_default();
    let Some(ds) = spec.datasources.get(ds_name) else {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': unknown datasource '{ds_name}'"
        ));
        return;
    };
    let ds_label = format!("datasource '{ds_name}' ({})", ds.type_name());

    let extra = |field: &str, expected: &str, errors: &mut Vec<String>| {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': field '{field}' is not valid for this step; expected {expected}"
        ));
    };

    match (kind, ds) {
        (StepKind::Query, DatasourceSpec::Postgres(p)) => {
            validate_sql_query_step(spec, pipeline, step_id, step, ds_name, p.actions.clone(), expr, errors);
        }
        (StepKind::Query, DatasourceSpec::Mysql(m)) => {
            validate_sql_query_step(spec, pipeline, step_id, step, ds_name, m.actions.clone(), expr, errors);
        }
        (StepKind::Query, DatasourceSpec::Sqlite(s)) => {
            validate_sql_query_step(spec, pipeline, step_id, step, ds_name, s.actions.clone(), expr, errors);
        }
        (StepKind::Query, DatasourceSpec::Clickhouse(c)) => {
            validate_sql_query_step(spec, pipeline, step_id, step, ds_name, c.actions.clone(), expr, errors);
        }
        (StepKind::Query, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'action' but {ds_label} does not support SQL actions"
        )),
        (StepKind::Endpoint, DatasourceSpec::Http(h)) => {
            if step.messages.is_some() || step.template.is_some() {
                extra("messages/template", "'action'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(en) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': http step requires 'action'"
                ));
                return;
            };
            if !h.actions.contains_key(en) {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{en}' not found in {ds_label}"
                ));
            }
        }
        (StepKind::Endpoint, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'action' but {ds_label} does not support it (http only)"
        )),
        (StepKind::Llm, DatasourceSpec::Llm(_)) => {
            if step.action.is_some() || step.template.is_some() {
                extra("action/template", "'messages'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            if step.response_format.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'response_format' is only valid for llm steps"
                ));
            }
            match &step.messages {
                Some(msgs) if !msgs.is_empty() => {
                    for (i, m) in msgs.iter().enumerate() {
                        check_template(
                            &m.content,
                            &format!("pipeline '{pipeline}', step '{step_id}' message #{i}"),
                            expr,
                            errors,
                        );
                    }
                }
                _ => errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': llm step requires a non-empty 'messages' list"
                )),
            }
        }
        (StepKind::Llm, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'messages' but {ds_label} does not support it (llm only)"
        )),
        (StepKind::Exec, DatasourceSpec::Exec(_)) => {
            if step.action.is_some() || step.template.is_some() {
                extra("action/template", "'args'", errors);
            }
            if step.messages.is_some() {
                extra("messages", "'args'", errors);
            }
            match &step.args {
                Some(args) => {
                    for (i, a) in args.as_list().map(Vec::as_slice).unwrap_or(&[]).iter().enumerate() {
                        check_template(
                            a,
                            &format!("pipeline '{pipeline}', step '{step_id}' arg #{i}"),
                            expr,
                            errors,
                        );
                    }
                    if args.as_list().is_none() {
                        errors.push(format!(
                            "pipeline '{pipeline}', step '{step_id}': exec 'args' must be a list of argv entries"
                        ));
                    }
                }
                None => errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': exec step requires 'args' (use [] for no extra arguments)"
                )),
            }
        }
        (StepKind::Exec, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'args' but {ds_label} does not support it (exec only)"
        )),
        (StepKind::S3, DatasourceSpec::S3(_)) => {
            if step.messages.is_some() || step.template.is_some() {
                extra("messages/template", "'action'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(on) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': s3 step requires 'action'"
                ));
                return;
            };
            if !matches!(spec.datasources.get(step.datasource.as_deref().unwrap_or_default()), Some(DatasourceSpec::S3(s3ds)) if s3ds.actions.contains_key(on))
            {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{on}' not found in {ds_label}"
                ));
            }
        }
        (StepKind::S3, DatasourceSpec::Plugin(pl)) => {
            if step.messages.is_some()
                || step.template.is_some() || step.metric.is_some() || step.log.is_some()
                || step.lua.is_some() || step.pipeline.is_some()
            {
                extra("messages/template/metric/log/lua/pipeline", "'action' with 'params'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(on) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': plugin step requires 'action'"
                ));
                return;
            };
            if !pl.actions.contains_key(on) {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{on}' not found in {ds_label}"
                ));
            }
            if let Some(params) = &step.params {
                for (k, v) in params {
                    check_template(v, &format!("pipeline '{pipeline}', step '{step_id}' param '{k}'"), expr, errors);
                }
            }
        }
        (StepKind::S3, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'action' but {ds_label} does not support it (s3 only)"
        )),
        (StepKind::Action, _) => {
            if step.messages.is_some() || step.template.is_some() {
                extra("messages/template", "'action' with 'params'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(an) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': step requires 'action'"
                ));
                return;
            };
            if !datasource_has_action(ds, an) {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{an}' not found in {ds_label}"
                ));
            }
            if let Some(params) = &step.params {
                for (k, v) in params {
                    check_template(
                        v,
                        &format!("pipeline '{pipeline}', step '{step_id}' param '{k}'"),
                        expr,
                        errors,
                    );
                }
            }
        }
        (StepKind::Template, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': template steps must not reference a datasource"
            ));
        }
        (StepKind::Pipeline, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': nested pipeline steps must not reference a datasource"
            ));
        }
        (StepKind::Metric, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': metric steps must not reference a datasource"
            ));
        }
        (StepKind::Redis, DatasourceSpec::Redis(r)) => {
            if step.messages.is_some()
                || step.template.is_some() || step.pipeline.is_some() || step.metric.is_some()
                || step.log.is_some() || step.lua.is_some() || step.wasm.is_some()
            {
                extra("messages/template/pipeline/metric/log/lua/wasm", "'action'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(cn) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': redis step requires 'action'"
                ));
                return;
            };
            if !r.actions.contains_key(cn) {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{cn}' not found in {ds_label}"
                ));
            }
        }
        (StepKind::Redis, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'action' but {ds_label} does not support it (redis only)"
        )),
        (StepKind::Plugin, DatasourceSpec::Plugin(pl)) => {
            if step.messages.is_some()
                || step.template.is_some() || step.metric.is_some() || step.log.is_some()
                || step.lua.is_some() || step.wasm.is_some() || step.pipeline.is_some()
            {
                extra("messages/template/metric/log/lua/wasm/pipeline", "'action' with 'params'", errors);
            }
            if step.args.is_some() {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': 'args' is only valid for exec datasource steps"
                ));
            }
            let Some(on) = &step.action else {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': plugin step requires 'action'"
                ));
                return;
            };
            if !pl.actions.contains_key(on) {
                errors.push(format!(
                    "pipeline '{pipeline}', step '{step_id}': action '{on}' not found in {ds_label}"
                ));
            }
            if let Some(params) = &step.params {
                for (k, v) in params {
                    check_template(v, &format!("pipeline '{pipeline}', step '{step_id}' param '{k}'"), expr, errors);
                }
            }
        }
        (StepKind::Plugin, _) => errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': step uses 'action' but {ds_label} does not support it (plugin only)"
        )),
        (StepKind::Log, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': log steps must not reference a datasource"
            ));
        }
        (StepKind::Lua, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': lua steps must not reference a datasource"
            ));
        }
        (StepKind::Wasm, _) => {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': wasm steps must not reference a datasource"
            ));
        }
    }
}

fn validate_sql_query_step(
    _spec: &BotSpec,
    pipeline: &str,
    step_id: &str,
    step: &super::pipeline::StepSpec,
    ds_name: &str,
    queries: std::collections::BTreeMap<String, super::ds::QuerySpec>,
    expr: &Expr,
    errors: &mut Vec<String>,
) {
    if step.messages.is_some() || step.template.is_some() {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': field 'messages/template' is not valid for this step; expected 'action' with 'params'"
        ));
    }
    let Some(qname) = &step.action else {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': query step requires 'action'"
        ));
        return;
    };
    let Some(q) = queries.get(qname) else {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': query '{qname}' not found in datasource '{ds_name}'"
        ));
        return;
    };
    let Some(params) = &step.params else {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': query step requires 'params' for query '{qname}' (expects: {:?})",
            q.params
        ));
        return;
    };
    for pname in &q.params {
        match params.get(pname) {
            Some(v) => check_template(
                v,
                &format!("pipeline '{pipeline}', step '{step_id}' param '{pname}'"),
                expr,
                errors,
            ),
            None => errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': missing value for query parameter '{pname}'"
            )),
        }
    }
    for key in params.keys() {
        if !q.params.contains(key) {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': param '{key}' is not declared by query '{qname}'"
            ));
        }
    }
}

/// Step-level datasource fallbacks: must exist, be the same datasource kind
/// as the primary, define the same operation, and not duplicate the primary.
fn validate_datasource_fallbacks(
    spec: &BotSpec,
    pipeline: &str,
    step_id: &str,
    fallbacks: &[String],
    errors: &mut Vec<String>,
) {
    if step_fallback_label_is_empty(fallbacks) {
        errors.push(format!(
            "pipeline '{pipeline}', step '{step_id}': fallback_datasources must not be empty (omit it for no fallback)"
        ));
        return;
    }
    let Some(primary_name) = primary_datasource_of(spec, pipeline, step_id) else {
        return;
    };
    let Some(primary) = spec.datasources.get(&primary_name) else {
        return;
    };
    let primary_type = primary.type_name();
    let op_name = op_name_of(pipeline, step_id, spec);
    for fb in fallbacks {
        if *fb == primary_name {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': fallback datasource '{fb}' duplicates the primary"
            ));
            continue;
        }
        let Some(ds) = spec.datasources.get(fb) else {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': unknown fallback datasource '{fb}'"
            ));
            continue;
        };
        if ds.type_name() != primary_type {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': fallback datasource '{fb}' is a {}, primary is a {primary_type} (same kind required)",
                ds.type_name()
            ));
            continue;
        }
        if op_name.is_empty() {
            continue;
        }
        let op_defined = datasource_has_action(ds, op_name.as_str());
        if !op_defined {
            errors.push(format!(
                "pipeline '{pipeline}', step '{step_id}': fallback datasource '{fb}' does not define operation '{op_name}'"
            ));
        }
    }
}

fn step_fallback_label_is_empty(fallbacks: &[String]) -> bool {
    fallbacks.is_empty()
}

fn primary_datasource_of(spec: &BotSpec, pipeline: &str, step_id: &str) -> Option<String> {
    spec.pipelines
        .get(pipeline)?
        .steps
        .iter()
        .find(|s| s.id == step_id)?
        .datasource
        .clone()
}

/// Event sources: the pipeline must exist, the filter and the arguments must
/// compile, and the broker type must be part of this build.
fn validate_events(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    for (name, ev) in &spec.events {
        if !event_compiled_in(ev) {
            errors.push(format!(
                "event '{name}' ({}): broker is not compiled in — enable the '{}' feature",
                ev.type_name(),
                ev.type_name()
            ));
        }
        if !spec.pipelines.contains_key(ev.pipeline()) {
            errors.push(format!(
                "event '{name}': unknown pipeline '{}'",
                ev.pipeline()
            ));
        }
        if let Some(filter) = ev.filter() {
            check_expr(filter, &format!("event '{name}' filter"), expr, errors);
        }
        for (k, tpl) in ev.args().into_iter().flatten() {
            check_template(tpl, &format!("event '{name}' arg '{k}'"), expr, errors);
        }
        match ev {
            super::events::EventSpec::Amqp(e) => {
                if e.url.trim().is_empty() {
                    errors.push(format!("event '{name}': amqp url must not be empty"));
                }
                if e.queue.trim().is_empty() {
                    errors.push(format!("event '{name}': amqp queue must not be empty"));
                }
            }
            super::events::EventSpec::Nats(e) => {
                if e.url.trim().is_empty() {
                    errors.push(format!("event '{name}': nats url must not be empty"));
                }
                if e.subject.trim().is_empty() {
                    errors.push(format!("event '{name}': nats subject must not be empty"));
                }
            }
            super::events::EventSpec::Kafka(e) => {
                if e.brokers.trim().is_empty() {
                    errors.push(format!("event '{name}': kafka brokers must not be empty"));
                }
                if e.topic.trim().is_empty() {
                    errors.push(format!("event '{name}': kafka topic must not be empty"));
                }
            }
        }
    }
}

/// Is the broker part of this build?
fn event_compiled_in(ev: &super::events::EventSpec) -> bool {
    match ev {
        super::events::EventSpec::Amqp(_) => cfg!(feature = "amqp"),
        super::events::EventSpec::Nats(_) => cfg!(feature = "nats"),
        super::events::EventSpec::Kafka(_) => cfg!(feature = "kafka"),
    }
}

/// Is the datasource type part of this build? A spec always parses, but a
/// type without its cargo feature cannot be used at runtime.
fn datasource_compiled_in(ds: &DatasourceSpec) -> bool {
    match ds {
        DatasourceSpec::Postgres(_) => cfg!(feature = "postgres"),
        DatasourceSpec::Mysql(_) => cfg!(feature = "mysql"),
        DatasourceSpec::Sqlite(_) => cfg!(feature = "sqlite"),
        DatasourceSpec::Clickhouse(_) => cfg!(feature = "clickhouse"),
        DatasourceSpec::Plugin(_) => cfg!(feature = "plugin"),
        DatasourceSpec::Redis(_) => cfg!(feature = "redis"),
        DatasourceSpec::S3(_) => cfg!(feature = "s3"),
        DatasourceSpec::Http(_) => cfg!(feature = "http"),
        DatasourceSpec::Llm(_) => cfg!(feature = "llm"),
        DatasourceSpec::Exec(_) => cfg!(feature = "exec"),
        DatasourceSpec::File(_) => cfg!(feature = "file"),
        DatasourceSpec::Prometheus(_) => cfg!(feature = "prometheus"),
        DatasourceSpec::Influxdb(_) => cfg!(feature = "influxdb"),
        DatasourceSpec::Vector(_) => cfg!(feature = "vector"),
        DatasourceSpec::Smtp(_) => cfg!(feature = "smtp"),
        DatasourceSpec::Imap(_) => cfg!(feature = "imap"),
        DatasourceSpec::Vault(_) => cfg!(feature = "vault"),
    }
}

/// Does the datasource define an action with this name? Used to validate
/// step actions and fallback chains.
fn datasource_has_action(ds: &DatasourceSpec, action: &str) -> bool {
    match ds {
        DatasourceSpec::Postgres(p) => p.actions.contains_key(action),
        DatasourceSpec::Mysql(m) => m.actions.contains_key(action),
        DatasourceSpec::Sqlite(s) => s.actions.contains_key(action),
        DatasourceSpec::Clickhouse(c) => c.actions.contains_key(action),
        DatasourceSpec::Http(h) => h.actions.contains_key(action),
        DatasourceSpec::Redis(r) => r.actions.contains_key(action),
        DatasourceSpec::S3(s) => s.actions.contains_key(action),
        DatasourceSpec::Plugin(p) => p.actions.contains_key(action),
        DatasourceSpec::File(f) => f.actions.contains_key(action),
        DatasourceSpec::Prometheus(p) => p.actions.contains_key(action),
        DatasourceSpec::Influxdb(i) => i.actions.contains_key(action),
        DatasourceSpec::Vector(v) => v.actions.contains_key(action),
        DatasourceSpec::Smtp(s) => s.actions.contains_key(action),
        DatasourceSpec::Imap(i) => i.actions.contains_key(action),
        DatasourceSpec::Vault(v) => v.actions.contains_key(action),
        // llm and exec have a single anonymous operation.
        DatasourceSpec::Llm(_) | DatasourceSpec::Exec(_) => true,
    }
}

fn op_name_of(pipeline: &str, step_id: &str, spec: &BotSpec) -> String {
    let Some(step) = spec
        .pipelines
        .get(pipeline)
        .and_then(|p| p.steps.iter().find(|s| s.id == step_id))
    else {
        return String::new();
    };
    step.action.clone().unwrap_or_default()
}

/// Pipeline-level `on_error.fallback`: target must exist and the fallback
/// chain must be acyclic.
fn validate_on_error_fallback(spec: &BotSpec, errors: &mut Vec<String>) {
    for (name, pl) in &spec.pipelines {
        let OnError::Fallback { fallback: fb } = &pl.on_error else {
            continue;
        };
        if !spec.pipelines.contains_key(fb) {
            errors.push(format!(
                "pipeline '{name}': on_error fallback references unknown pipeline '{fb}'"
            ));
            continue;
        }
        // DFS from the fallback target; reaching `name` again = cycle.
        let mut seen = HashSet::new();
        let mut stack = vec![fb.as_str()];
        while let Some(cur) = stack.pop() {
            if cur == name.as_str() {
                errors.push(format!(
                    "pipeline '{name}': on_error fallback cycle detected through '{fb}'"
                ));
                stack.clear();
                break;
            }
            if seen.insert(cur) {
                if let Some(next) = spec.pipelines.get(cur).and_then(|p| match &p.on_error {
                    OnError::Fallback { fallback: f2 } => Some(f2.as_str()),
                    _ => None,
                }) {
                    stack.push(next);
                }
            }
        }
    }
}

/// Dialog chains via `next`: targets exist, chains acyclic (colored DFS —
/// pure cycles without roots are caught too), step ids unique within a
/// chain (answers accumulate flat across the chain).
fn validate_dialog_chains(spec: &BotSpec, errors: &mut Vec<String>) {
    // next targets exist
    for (name, dlg) in &spec.dialogs {
        if let Some(next) = &dlg.next {
            if !spec.dialogs.contains_key(next) {
                errors.push(format!(
                    "dialog '{name}': next references unknown dialog '{next}'"
                ));
            }
        }
    }

    // Cycle detection over pipeline-independent dialog→next edges.
    enum Color {
        White,
        Gray,
        Black,
    }
    let mut color: std::collections::HashMap<&String, Color> =
        spec.dialogs.keys().map(|k| (k, Color::White)).collect();
    fn dfs<'a>(
        name: &'a String,
        edges: &std::collections::HashMap<&'a String, &'a String>,
        color: &mut std::collections::HashMap<&'a String, Color>,
        errors: &mut Vec<String>,
    ) {
        color.insert(name, Color::Gray);
        if let Some(next) = edges.get(name) {
            match color.get(*next) {
                Some(Color::Gray) => {
                    errors.push(format!(
                        "dialog '{name}': next-chain cycle detected through '{next}'"
                    ));
                }
                Some(Color::White) => dfs(*next, edges, color, errors),
                _ => {}
            }
        }
        color.insert(name, Color::Black);
    }
    let edges: std::collections::HashMap<&String, &String> = spec
        .dialogs
        .iter()
        .filter_map(|(name, d)| d.next.as_ref().map(|n| (name, n)))
        .collect();
    for name in spec.dialogs.keys() {
        if matches!(color.get(name), Some(Color::White)) {
            dfs(name, &edges, &mut color, errors);
        }
    }

    // Step-id uniqueness per chain root (linear walks; cyclic parts are
    // already reported above).
    let incoming: HashSet<&String> = spec
        .dialogs
        .values()
        .filter_map(|d| d.next.as_ref())
        .collect();
    let roots: Vec<&String> = spec
        .dialogs
        .keys()
        .filter(|k| !incoming.contains(k))
        .collect();
    for root in roots {
        let mut visited = HashSet::new();
        let mut step_ids = HashSet::new();
        let mut cur = Some(root.clone());
        while let Some(name) = cur {
            if !visited.insert(name.clone()) {
                break;
            }
            let Some(dlg) = spec.dialogs.get(&name) else {
                break;
            };
            for step in &dlg.steps {
                if !step_ids.insert(step.id.as_str()) {
                    errors.push(format!(
                        "dialog chain starting at '{root}': duplicate step id '{}' (step ids must be unique across a chain — answers share one namespace)",
                        step.id
                    ));
                }
            }
            cur = dlg.next.clone();
        }
    }
}

fn validate_dialogs(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    for (name, dlg) in &spec.dialogs {
        let label = format!("dialog '{name}'");
        if dlg.steps.is_empty() {
            errors.push(format!("{label}: must have at least one step"));
            continue;
        }
        if dlg.expire.0.is_zero() {
            errors.push(format!("{label}: expire must be positive"));
        }
        let mut ids = HashSet::new();
        for step in &dlg.steps {
            if !ids.insert(step.id.as_str()) {
                errors.push(format!("{label}: duplicate step id '{}'", step.id));
            }
            check_template(
                &step.question,
                &format!("{label}, step '{}' question", step.id),
                expr,
                errors,
            );
            if let Some(validate) = &step.validate {
                validate_validate_spec(validate, &format!("{label}, step '{}'", step.id), expr, errors);
            }
            if let Some(rows) = &step.choices {
                if rows.is_empty() || rows.iter().any(|r| r.is_empty()) {
                    errors.push(format!(
                        "{label}, step '{}': choices rows must not be empty",
                        step.id
                    ));
                }
                for (ri, row) in rows.iter().enumerate() {
                    for (ci, choice) in row.iter().enumerate() {
                        check_template(
                            &choice.text,
                            &format!("{label}, step '{}' choice [{ri}][{ci}]", step.id),
                            expr,
                            errors,
                        );
                        if choice.value.trim().is_empty() {
                            errors.push(format!(
                                "{label}, step '{}': choice [{ri}][{ci}] value must not be empty",
                                step.id
                            ));
                        }
                        let data = format!("dlg:{}:{}", step.id, choice.value);
                        if data.len() > CALLBACK_DATA_LIMIT {
                            errors.push(format!(
                                "{label}, step '{}': choice [{ri}][{ci}] callback data is {} bytes, over the Telegram limit of {CALLBACK_DATA_LIMIT} ('{}')",
                                step.id,
                                data.len(),
                                data
                            ));
                        }
                    }
                }
            }
        }
    }
}

fn validate_validate_spec(v: &ValidateSpec, label: &str, expr: &Expr, errors: &mut Vec<String>) {
    match v.kind {
        FieldType::Regex => {
            if v.pattern.is_none() {
                errors.push(format!("{label}: validation type 'regex' requires 'pattern'"));
            }
            if let Some(pattern) = &v.pattern {
                if let Err(e) = regex::Regex::new(pattern) {
                    errors.push(format!("{label}: invalid regex '{pattern}': {e}"));
                }
            }
        }
        FieldType::Expr => {
            if v.expr.is_none() {
                errors.push(format!("{label}: validation type 'expr' requires 'expr'"));
            }
            if let Some(e) = &v.expr {
                check_expr(e, &format!("{label} validation expr"), expr, errors);
            }
        }
        FieldType::Int | FieldType::Float => {
            if let (Some(min), Some(max)) = (v.min, v.max) {
                if min > max {
                    errors.push(format!("{label}: validation min ({min}) > max ({max})"));
                }
            }
        }
        FieldType::Text | FieldType::Bool | FieldType::Date => {}
    }
    if v.pattern.is_some() && v.kind != FieldType::Regex {
        errors.push(format!("{label}: 'pattern' is only valid with type: regex"));
    }
    if v.expr.is_some() && v.kind != FieldType::Expr {
        errors.push(format!("{label}: 'expr' is only valid with type: expr"));
    }
    if (v.min.is_some() || v.max.is_some()) && !matches!(v.kind, FieldType::Int | FieldType::Float) {
        errors.push(format!("{label}: 'min'/'max' are only valid with type: int or type: float"));
    }
    if let Some(msg) = &v.error_message {
        check_template(msg, &format!("{label} error_message"), expr, errors);
    }
}

fn validate_schedules(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    use std::str::FromStr;
    for (name, s) in &spec.schedules {
        let label = format!("schedule '{name}'");
        // croner's FromStr does not validate; the explicit parse() does.
        if let Err(e) = croner::Cron::new(&s.cron).parse() {
            errors.push(format!(
                "{label}: invalid cron expression '{}': {e}",
                s.cron
            ));
        }
        if let Some(tz) = &s.tz {
            if chrono_tz::Tz::from_str(tz).is_err() {
                errors.push(format!("{label}: unknown IANA timezone '{tz}'"));
            }
        }
        if !spec.pipelines.contains_key(&s.pipeline) {
            errors.push(format!("{label}: unknown pipeline '{}'", s.pipeline));
        }
        if s.chat == 0 {
            errors.push(format!("{label}: chat must be a real Telegram chat id"));
        }
        if let Some(args) = &s.args {
            for (k, v) in args {
                check_template(v, &format!("{label} arg '{k}'"), expr, errors);
            }
        }
    }
}

fn validate_handlers(spec: &BotSpec, expr: &Expr, errors: &mut Vec<String>) {
    let mut fallback_count = 0usize;
    let mut commands: Vec<String> = Vec::new();
    let mut texts: Vec<String> = Vec::new();
    let mut callbacks: Vec<String> = Vec::new();
    let mut patterns: Vec<String> = Vec::new();

    for (i, h) in spec.handlers.iter().enumerate() {
        let label = match (&h.description, first_trigger_word(h)) {
            (Some(d), _) => format!("handler #{i} ('{d}')"),
            (None, Some(w)) => format!("handler #{i} ('{w}')"),
            (None, None) => format!("handler #{i}"),
        };

        // Trigger resolution and duplicate detection.
        match h.on.resolve() {
            Ok(resolved) => {
                if matches!(resolved.base, BaseTrigger::Fallback) {
                    fallback_count += 1;
                    if fallback_count > 1 {
                        errors.push(format!("{label}: only one fallback handler is allowed"));
                    }
                }
                match &resolved.base {
                    BaseTrigger::Command(cmds) => {
                        for c in cmds {
                            if commands.contains(c) {
                                errors.push(format!(
                                    "{label}: duplicate command '/{c}' (first match wins, this handler is unreachable)"
                                ));
                            }
                            commands.push(c.clone());
                        }
                    }
                    BaseTrigger::Text(t) => {
                        for t in t {
                            if texts.contains(t) {
                                errors.push(format!("{label}: duplicate text trigger '{t}'"));
                            }
                            texts.push(t.clone());
                        }
                    }
                    BaseTrigger::Callback(cb) => {
                        if cb.len() > CALLBACK_DATA_LIMIT {
                            errors.push(format!(
                                "{label}: callback trigger is {} bytes, over the Telegram limit of {CALLBACK_DATA_LIMIT}",
                                cb.len()
                            ));
                        }
                        if callbacks.contains(cb) {
                            errors.push(format!("{label}: duplicate callback trigger '{cb}'"));
                        }
                        callbacks.push(cb.clone());
                    }
                    BaseTrigger::Regex(_) => {
                        let src = h.on.regex.clone().unwrap_or_default();
                        if patterns.contains(&src) {
                            errors.push(format!(
                                "{label}: duplicate regex trigger '{src}'"
                            ));
                        }
                        patterns.push(src);
                    }
                    BaseTrigger::Fallback => {}
                }
            }
            Err(e) => errors.push(format!("{label}: {e}")),
        }

        // Trigger state conditions.
        for c in &h.on.state {
            let n = [c.present.is_some(), c.eq.is_some(), c.neq.is_some()]
                .into_iter()
                .filter(|v| *v)
                .count();
            if n != 1 {
                errors.push(format!(
                    "{label}: state condition for key '{}' must define exactly one of present/eq/neq",
                    c.key
                ));
            }
        }

        // Per-handler rate limit.
        if let Some(rate) = &h.rate {
            validate_rate(rate, &format!("{label} rate"), expr, errors);
        }

        // Action.
        if let Some(dialog) = &h.dialog {
            if !spec.dialogs.contains_key(dialog) {
                errors.push(format!("{label}: unknown dialog '{dialog}'"));
            }
            if h.reply.is_some() {
                errors.push(format!("{label}: 'dialog' cannot be combined with 'reply'"));
            }
            // The starting handler's pipeline is the one that runs when
            // the chain finishes (`finish_dialog` looks the handler up by
            // the dialog's stored index), so a chained dialog does not
            // move that requirement — and without a pipeline the collected
            // answers would be dropped.
            if h.pipeline.is_none() {
                errors.push(format!(
                    "{label}: 'dialog' requires 'pipeline' — the collected answers become its args (a chained dialog does not move that to the terminal handler)"
                ));
            }
        }
        match (h.pipeline.is_some(), h.reply.is_some()) {
            (false, false) => {
                // A dialog handler gets its own, more specific error above.
                if h.dialog.is_none() {
                    errors.push(format!("{label}: must define 'pipeline' or 'reply'"));
                }
            }
            (true, true) => errors.push(format!("{label}: cannot define both 'pipeline' and 'reply'")),
            (true, false) => {
                let p = h.pipeline.as_deref().unwrap_or_default();
                if !spec.pipelines.contains_key(p) {
                    errors.push(format!("{label}: unknown pipeline '{p}'"));
                }
                if let Some(args) = &h.args {
                    for (k, v) in args {
                        check_template(v, &format!("{label} arg '{k}'"), expr, errors);
                    }
                }
                if let Some(progress) = &h.progress {
                    check_template(progress, &format!("{label} progress"), expr, errors);
                }
            }
            (false, true) => {
                if h.progress.is_some() {
                    errors.push(format!("{label}: 'progress' is only valid with a pipeline"));
                }
                if let Some(reply) = &h.reply {
                    check_template(&reply.text, &format!("{label} reply text"), expr, errors);
                    validate_markup(reply.markup.as_ref(), &label, errors);
                }
            }
        }

        // Context op: exactly one of set/delete.
        if let Some(ctx) = &h.context {
            let n = [ctx.set.is_some(), ctx.delete.is_some()].into_iter().filter(|v| *v).count();
            if n != 1 {
                errors.push(format!("{label}: context must define exactly one of set/delete"));
            }
            if let Some(v) = &ctx.set {
                check_template(v, &format!("{label} context.set"), expr, errors);
            }
        }

        // State op: at least one of set/delete.
        if let Some(st) = &h.state {
            if st.set.is_none() && st.delete.is_none() {
                errors.push(format!("{label}: state must define set and/or delete"));
            }
            if let Some(set) = &st.set {
                for (k, v) in set {
                    check_template(v, &format!("{label} state.set '{k}'"), expr, errors);
                }
            }
        }
    }
}

fn validate_markup(markup: Option<&MarkupSpec>, label: &str, errors: &mut Vec<String>) {
    let Some(m) = markup else { return };
    if m.keyboard.is_some() && m.inline.is_some() {
        errors.push(format!("{label}: markup cannot define both keyboard and inline"));
    }
    if let Some(rows) = &m.keyboard {
        for row in rows {
            if row.is_empty() {
                errors.push(format!("{label}: markup keyboard rows must not be empty"));
            }
        }
    }
    if let Some(rows) = &m.inline {
        for (ri, row) in rows.iter().enumerate() {
            for (bi, b) in row.iter().enumerate() {
                let n = [b.url.is_some(), b.callback.is_some()].into_iter().filter(|v| *v).count();
                if n != 1 {
                    errors.push(format!(
                        "{label}: inline button [{ri}][{bi}] must define exactly one of url/callback"
                    ));
                }
                if let Some(u) = &b.url {
                    if reqwest::Url::parse(u).is_err() {
                        errors.push(format!("{label}: inline button [{ri}][{bi}] has invalid url '{u}'"));
                    }
                }
                if let Some(cb) = &b.callback
                    && cb.len() > CALLBACK_DATA_LIMIT
                {
                    errors.push(format!(
                        "{label}: inline button [{ri}][{bi}] callback data is {} bytes, over the Telegram limit of {CALLBACK_DATA_LIMIT}",
                        cb.len()
                    ));
                }
            }
        }
    }
}

fn validate_persistence(spec: &BotSpec, errors: &mut Vec<String>) {
    let backend = spec.persistence.backend;
    let url = spec.persistence.url.as_deref();
    match backend {
        PersistenceBackend::Memory => {
            if url.is_some() {
                errors.push(
                    "persistence: 'url' is only valid with the sqlite/postgres backends"
                        .to_string(),
                );
            }
        }
        PersistenceBackend::Sqlite => {
            if !cfg!(feature = "sqlite") {
                errors.push(
                    "persistence: the sqlite backend is not compiled in — enable the 'sqlite' \
                     feature"
                        .to_string(),
                );
            }
            match url {
                None => errors.push("persistence: sqlite backend requires 'url'".to_string()),
                Some(u) if !u.trim_start().starts_with("sqlite:") => errors.push(format!(
                    "persistence: sqlite backend requires a 'sqlite://...' url, got '{u}'"
                )),
                Some(_) => {}
            }
        }
        PersistenceBackend::Postgres => {
            if !cfg!(feature = "postgres") {
                errors.push(
                    "persistence: the postgres backend is not compiled in — enable the 'postgres' \
                     feature"
                        .to_string(),
                );
            }
            match url {
                None => errors.push("persistence: postgres backend requires 'url'".to_string()),
                Some(u)
                    if !u.trim_start().starts_with("postgres:")
                        && !u.trim_start().starts_with("postgresql:") =>
                {
                    errors.push(format!(
                        "persistence: postgres backend requires a 'postgres://...' url, got '{u}'"
                    ))
                }
                Some(_) => {}
            }
        }
    }
}

/// Placeholders `$1, $2, ...` used by a query, as a set of indices. `$$`
/// (dollar quoting) is not a placeholder.
fn sql_placeholders(sql: &str) -> HashSet<usize> {
    let bytes = sql.as_bytes();
    let mut out = HashSet::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                i += 2;
                continue;
            }
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end > start {
                if let Ok(n) = sql[start..end].parse::<usize>() {
                    out.insert(n);
                }
                i = end;
                continue;
            }
        }
        i += 1;
    }
    out
}

/// Cross-check the `$N` placeholders of a query against its declared
/// `params`: an undeclared placeholder fails at the driver, and an unused
/// parameter makes the driver complain about the bind count.
fn check_sql_params(sql: &str, params: &[String], label: &str, errors: &mut Vec<String>) {
    let used = sql_placeholders(sql);
    for n in &used {
        if *n == 0 || *n > params.len() {
            errors.push(format!(
                "{label}: placeholder ${n} has no declared parameter (params: {params:?})"
            ));
        }
    }
    for (i, name) in params.iter().enumerate() {
        if !used.contains(&(i + 1)) {
            errors.push(format!(
                "{label}: parameter '{name}' is declared but ${} is not used in the SQL",
                i + 1
            ));
        }
    }
}

/// `redis://[user:password@]host[:port][/db]` — the db index must be
/// numeric. Checked here so `validate` reports it instead of the process
/// failing at startup.
fn redis_url_is_well_formed(url: &str) -> bool {
    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("redis://")
        .or_else(|| trimmed.strip_prefix("rediss://"));
    let Some(rest) = rest else { return false };
    let (authority, path) = match rest.split_once('/') {
        Some((a, p)) => (a, Some(p)),
        None => (rest, None),
    };
    // Strip the credentials.
    let host = authority.rsplit('@').next().unwrap_or(authority);
    if host.is_empty() {
        return false;
    }
    // host[:port] — an IPv6 literal keeps its brackets.
    if let Some((_, port)) = host.rsplit_once(':')
        && !host.ends_with(']')
        && port.parse::<u16>().is_err()
    {
        return false;
    }
    match path {
        None => true,
        Some(p) => p.is_empty() || p.parse::<u32>().is_ok(),
    }
}

fn first_trigger_word(h: &super::handler::HandlerSpec) -> Option<String> {
    if let Some(cmds) = &h.on.command {
        return cmds.to_vec().first().cloned();
    }
    if let Some(texts) = &h.on.text {
        return texts.to_vec().first().cloned();
    }
    h.on.regex.clone().or_else(|| h.on.callback.clone())
}

/// Shared rules for `bot.limits.rate` and a handler's `rate`.
fn validate_rate(rate: &super::RateSpec, label: &str, expr: &Expr, errors: &mut Vec<String>) {
    if rate.window.0.is_zero() {
        errors.push(format!("{label}: window must be positive"));
    }
    if rate.max == 0 {
        errors.push(format!("{label}: max must be positive (omit 'rate' for no limit)"));
    }
    if let Some(message) = &rate.message {
        check_template(message, &format!("{label} message"), expr, errors);
    }
}

fn check_template(template: &str, where_: &str, expr: &Expr, errors: &mut Vec<String>) {
    if template.trim().is_empty() {
        return;
    }
    if let Err(e) = expr.check_template(template) {
        errors.push(format!("{where_}: {e}"));
    }
}

fn check_expr(expr_src: &str, where_: &str, expr: &Expr, errors: &mut Vec<String>) {
    if let Err(e) = expr.check_expr(expr_src) {
        errors.push(format!("{where_}: {e}"));
    }
}
