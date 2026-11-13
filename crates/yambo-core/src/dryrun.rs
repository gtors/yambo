//! Dry-run: execute a pipeline against mock datasource responses — no
//! external calls, nothing delivered (the Ansible check-mode analog for
//! bots). Every spec datasource is replaced by a [`crate::ds::MockDatasource`];
//! a call without a mock fails with the datasource and operation names, so
//! coverage gaps surface immediately. LLM and exec steps are anonymous
//! (no op name) and mock via the `default` entry.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::cache::TtlCache;
use crate::ds::DsRegistry;
use crate::engine::Engine;
use crate::expr::Expr;
use crate::metrics::MetricsRegistry;
use crate::spec::BotSpec;
use crate::state::MemoryStateStore;

/// Mock responses per datasource and operation, parsed from YAML:
///
/// ```yaml
/// analytics:
///   stats: {rows: [{cnt: 42}]}   # named op
/// brain:
///   default: "Summary text..."   # anonymous LLM/exec call
/// ```
#[derive(Debug, Clone, Default)]
pub struct DryRunMocks {
    map: BTreeMap<String, BTreeMap<String, Value>>,
}

impl DryRunMocks {
    pub fn from_yaml_str(raw: &str) -> Result<Self, String> {
        let map: BTreeMap<String, BTreeMap<String, Value>> =
            serde_yaml_ng::from_str(raw).map_err(|e| format!("invalid mock file: {e}"))?;
        Ok(Self { map })
    }

    pub fn for_datasource(&self, name: &str) -> Option<&BTreeMap<String, Value>> {
        self.map.get(name)
    }
}

/// A dry-run result: the rendered output or the pipeline error, plus the
/// resolved step outputs for inspection (CI assertions, debugging).
#[derive(Debug)]
pub struct DryRunOutput {
    pub pipeline: String,
    pub output: Option<String>,
    pub error: Option<String>,
    pub steps: Value,
}

/// Run `pipeline` from `spec` against mocks. The context mirrors a
/// scheduled run: no `user`/`message` identity (templates referencing
/// `message.*` fail loudly), empty chat state, args from the caller.
pub async fn dry_run_pipeline(
    spec: Arc<BotSpec>,
    pipeline: &str,
    args: Value,
    mocks: DryRunMocks,
) -> DryRunOutput {
    let fail = |error: String| DryRunOutput {
        pipeline: pipeline.to_string(),
        output: None,
        error: Some(error),
        steps: Value::Null,
    };
    if !spec.pipelines.contains_key(pipeline) {
        return fail(format!("unknown pipeline '{pipeline}'"));
    }
    if !args.is_object() {
        return fail("--args must be a JSON object".to_string());
    }
    let metrics = Arc::new(MetricsRegistry::new());
    let registry = DsRegistry::build_mock(&spec, &mocks);
    let expr = Arc::new(Expr::with_i18n(spec.bot.i18n.clone().map(Arc::new)));
    let engine = Engine::new(
        spec.clone(),
        registry,
        Arc::new(TtlCache::new()),
        expr,
        metrics,
        Arc::new(MemoryStateStore::new()),
        // Dry-run never competes with real work.
        Arc::new(crate::limits::Concurrency::default()),
    );
    let mut ctx = json!({
        "args": args,
        "user": {
            "id": 0,
            "chat_id": 0,
            "is_admin": false,
            "username": "dryrun",
            "first_name": "Dry Run"
        },
        "message": Value::Null,
        "state": {},
        "steps": {},
        "run_id": crate::ids::new_id("dryrun"),
    });
    match engine.run_pipeline(pipeline, &mut ctx).await {
        Ok(output) => DryRunOutput {
            pipeline: pipeline.to_string(),
            output: Some(output),
            error: None,
            steps: ctx["steps"].clone(),
        },
        Err(e) => DryRunOutput {
            pipeline: pipeline.to_string(),
            output: None,
            error: Some(e.to_string()),
            steps: ctx["steps"].clone(),
        },
    }
}
