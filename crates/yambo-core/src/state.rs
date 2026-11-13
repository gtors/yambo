//! Per-chat state, context and dialog persistence: the `StateStore` trait,
//! the in-memory backend and the shared sqlite/postgres backend.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;
use sqlx::Row;

use crate::dialog::DialogRuntimeState;

/// Budget counters are keyed `llm_budget/<datasource>#<user>/<YYYY-MM-DD>`
/// (see the engine), so days long past can be dropped by parsing the key.
const COUNTER_RETENTION_DAYS: i64 = 7;
/// Prune cadence in `incr_counter` calls.
const COUNTER_PRUNE_EVERY: u64 = 512;

/// Whether a counter key is a budget counter from more than
/// `COUNTER_RETENTION_DAYS` days ago.
fn is_stale_budget_key(key: &str, today: chrono::NaiveDate) -> bool {
    if !key.starts_with("llm_budget/") {
        return false;
    }
    let Some(day) = key.rsplit('/').next() else {
        return false;
    };
    match chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d") {
        Ok(date) => (today - date).num_days() > COUNTER_RETENTION_DAYS,
        Err(_) => false,
    }
}

fn prune_stale_counters(map: &mut HashMap<String, u64>) {
    let today = chrono::Utc::now().date_naive();
    let before = map.len();
    map.retain(|key, _| !is_stale_budget_key(key, today));
    let removed = before - map.len();
    if removed > 0 {
        tracing::debug!(removed, "pruned stale budget counters");
    }
}

/// Storage for per-chat key/value state, the single-slot context mode and
/// the active dialog.
#[async_trait]
pub trait StateStore: Send + Sync {
    async fn load_state(&self, chat: i64) -> BTreeMap<String, String>;
    /// Like [`load_state`](Self::load_state), but `None` when the backend
    /// could not read. A caller that writes state back must not treat a
    /// failed read as an empty map — that would wipe the chat's keys.
    async fn try_load_state(&self, chat: i64) -> Option<BTreeMap<String, String>> {
        Some(self.load_state(chat).await)
    }
    /// Apply `set` and `delete` to the chat's state without touching keys
    /// the caller never read, so concurrent runs cannot clobber each other.
    async fn mutate_state(
        &self,
        chat: i64,
        set: &BTreeMap<String, String>,
        delete: &[String],
    );
    async fn load_context(&self, chat: i64) -> Option<String>;
    async fn save_context(&self, chat: i64, context: Option<String>);
    async fn load_dialog(&self, chat: i64) -> Option<DialogRuntimeState>;
    async fn save_dialog(&self, chat: i64, dialog: DialogRuntimeState);
    async fn clear_dialog(&self, chat: i64);
    /// Drop every active dialog (used on config reload: dialog state
    /// references handler positions of the previous spec generation).
    async fn clear_all_dialogs(&self);
    /// Per-chat language override (i18n user choice).
    async fn load_language(&self, chat: i64) -> Option<String>;
    async fn save_language(&self, chat: i64, language: Option<String>);
    /// Atomically increment a named counter (used for persisted LLM
    /// budgets; keys embed the UTC day so they roll over naturally).
    /// Returns the new value.
    async fn incr_counter(&self, key: &str) -> u64;
    /// Last successful output of a schedule with `notify: changed_only`
    /// (delivery dedupe marker). `None` = never recorded.
    async fn load_schedule_output(&self, schedule: &str) -> Option<String>;
    /// Record the last successful output of a schedule.
    async fn save_schedule_output(&self, schedule: &str, output: &str);
}

#[derive(Default)]
struct ChatEntry {
    state: BTreeMap<String, String>,
    context: Option<String>,
    dialog: Option<DialogRuntimeState>,
    language: Option<String>,
}

/// In-memory named counters (persisted backends use their own tables).
#[derive(Default)]
struct Counters {
    map: HashMap<String, u64>,
    /// `incr_counter` calls so far; drives periodic pruning.
    ops: u64,
}

/// In-memory store; all data is lost on restart.
#[derive(Default)]
pub struct MemoryStateStore {
    chats: Mutex<HashMap<i64, ChatEntry>>,
    counters: Mutex<Counters>,
    schedule_outputs: Mutex<HashMap<String, String>>,
}

impl MemoryStateStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl StateStore for MemoryStateStore {
    async fn load_state(&self, chat: i64) -> BTreeMap<String, String> {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .get(&chat)
            .map(|e| e.state.clone())
            .unwrap_or_default()
    }

    async fn mutate_state(
        &self,
        chat: i64,
        set: &BTreeMap<String, String>,
        delete: &[String],
    ) {
        // One lock for the whole read-modify-write.
        let mut chats = self.chats.lock().expect("state lock poisoned");
        let state = &mut chats.entry(chat).or_default().state;
        for key in delete {
            state.remove(key);
        }
        for (key, value) in set {
            state.insert(key.clone(), value.clone());
        }
    }

    async fn load_context(&self, chat: i64) -> Option<String> {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .get(&chat)
            .and_then(|e| e.context.clone())
    }

    async fn save_context(&self, chat: i64, context: Option<String>) {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .entry(chat)
            .or_default()
            .context = context;
    }

    async fn load_dialog(&self, chat: i64) -> Option<DialogRuntimeState> {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .get(&chat)
            .and_then(|e| e.dialog.clone())
    }

    async fn save_dialog(&self, chat: i64, dialog: DialogRuntimeState) {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .entry(chat)
            .or_default()
            .dialog = Some(dialog);
    }

    async fn clear_dialog(&self, chat: i64) {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .entry(chat)
            .or_default()
            .dialog = None;
    }

    async fn clear_all_dialogs(&self) {
        for entry in self.chats.lock().expect("state lock poisoned").values_mut() {
            entry.dialog = None;
        }
    }

    async fn load_language(&self, chat: i64) -> Option<String> {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .get(&chat)
            .and_then(|e| e.language.clone())
    }

    async fn save_language(&self, chat: i64, language: Option<String>) {
        self.chats
            .lock()
            .expect("state lock poisoned")
            .entry(chat)
            .or_default()
            .language = language;
    }

    async fn incr_counter(&self, key: &str) -> u64 {
        let mut counters = self.counters.lock().expect("counters lock poisoned");
        let value = counters.map.entry(key.to_string()).or_insert(0);
        *value += 1;
        let new_value = *value;
        counters.ops += 1;
        if counters.ops % COUNTER_PRUNE_EVERY == 0 {
            prune_stale_counters(&mut counters.map);
        }
        new_value
    }

    async fn load_schedule_output(&self, schedule: &str) -> Option<String> {
        self.schedule_outputs
            .lock()
            .expect("schedule outputs lock poisoned")
            .get(schedule)
            .cloned()
    }

    async fn save_schedule_output(&self, schedule: &str, output: &str) {
        self.schedule_outputs
            .lock()
            .expect("schedule outputs lock poisoned")
            .insert(schedule.to_string(), output.to_string());
    }
}

/// State store over `sqlx::AnyPool`: one portable schema shared by the
/// sqlite and postgres backends. Dialog state is stored as a JSON blob.
///
/// Schema (created on connect):
/// - `yambo_chat_state (chat_id, key, value)` — the per-chat key/value map
/// - `yambo_chat_context (chat_id, context)` — the single-slot context mode
/// - `yambo_chat_dialog (chat_id, dialog)` — the active dialog, JSON
pub struct SqlStateStore {
    pool: sqlx::AnyPool,
    /// `incr_counter` calls since start; drives periodic counter pruning.
    ops: std::sync::atomic::AtomicU64,
}

impl SqlStateStore {
    /// Connect and create the schema if it does not exist yet.
    pub async fn connect(url: &str) -> Result<Self, String> {
        sqlx::any::install_default_drivers();
        let url = adjust_sqlite_url(url);
        let pool = sqlx::any::AnyPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .map_err(|e| {
                // The url may carry a password: never echo it verbatim.
                format!("persistence: connect to '{}' failed: {e}", redact_url(&url))
            })?;
        let store = SqlStateStore {
            pool,
            ops: std::sync::atomic::AtomicU64::new(0),
        };
        store.init_schema().await?;
        store.prune_counters().await;
        Ok(store)
    }

    async fn init_schema(&self) -> Result<(), String> {
        for ddl in [
            "CREATE TABLE IF NOT EXISTS yambo_chat_state (chat_id BIGINT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (chat_id, key))",
            "CREATE TABLE IF NOT EXISTS yambo_chat_context (chat_id BIGINT PRIMARY KEY, context TEXT)",
            "CREATE TABLE IF NOT EXISTS yambo_chat_dialog (chat_id BIGINT PRIMARY KEY, dialog TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS yambo_chat_lang (chat_id BIGINT PRIMARY KEY, lang TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS yambo_counters (key TEXT PRIMARY KEY, value BIGINT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS yambo_schedule_outputs (schedule TEXT PRIMARY KEY, output TEXT NOT NULL)",
        ] {
            sqlx::query(ddl)
                .execute(&self.pool)
                .await
                .map_err(|e| format!("persistence: schema init failed: {e}"))?;
        }
        Ok(())
    }

    /// Drop persisted budget counters whose day is long past, so
    /// `yambo_counters` stays bounded for a long-running bot.
    async fn prune_counters(&self) {
        let today = chrono::Utc::now().date_naive();
        let rows = sqlx::query("SELECT key FROM yambo_counters WHERE key LIKE 'llm_budget/%'")
            .fetch_all(&self.pool)
            .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, "failed to scan counters for pruning");
                return;
            }
        };
        for row in rows {
            let Ok(key) = row.try_get::<String, _>(0) else {
                continue;
            };
            if !is_stale_budget_key(&key, today) {
                continue;
            }
            if let Err(e) = sqlx::query("DELETE FROM yambo_counters WHERE key = $1")
                .bind(&key)
                .execute(&self.pool)
                .await
            {
                tracing::warn!(key, error = %e, "failed to prune stale counter");
            }
        }
    }
}

/// Connection url with the password replaced by `***`, safe to log or
/// print. Urls without userinfo (sqlite, or a passwordless postgres dsn)
/// are returned unchanged.
pub fn redact_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let (scheme, rest) = url.split_at(scheme_end + 3);
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let Some(at) = authority.rfind('@') else {
        return url.to_string();
    };
    let (userinfo, host) = authority.split_at(at);
    let user = userinfo.split(':').next().unwrap_or(userinfo);
    // `host` still carries the '@' that separated it from the userinfo.
    format!("{scheme}{user}:***{host}{tail}")
}

/// SQLite database files are created when missing unless the url opts out
/// (`mode=` present) or is the in-memory form.
fn adjust_sqlite_url(url: &str) -> String {
    let trimmed = url.trim();
    if !trimmed.starts_with("sqlite:") || trimmed.contains("mode=") || trimmed == "sqlite::memory:" {
        return trimmed.to_string();
    }
    let sep = if trimmed.contains('?') { '&' } else { '?' };
    format!("{trimmed}{sep}mode=rwc")
}

/// Run `f` inside a transaction, logging (not panicking) on failure — the
/// trait surface is infallible and the memory backend never fails either.
macro_rules! with_tx {
    ($pool:expr, $chat:expr, $what:expr, $body:expr) => {{
        let result = async {
            let mut tx = $pool.begin().await?;
            sqlx::query(concat!("DELETE FROM ", $what, " WHERE chat_id = $1"))
                .bind($chat)
                .execute(&mut *tx)
                .await?;
            let body = $body;
            body(&mut tx).await?;
            tx.commit().await?;
            Ok::<(), sqlx::Error>(())
        }
        .await;
        if let Err(e) = result {
            tracing::error!(chat = $chat, table = $what, error = %e, "failed to persist chat state");
        }
    }};
}

#[async_trait]
impl StateStore for SqlStateStore {
    async fn load_state(&self, chat: i64) -> BTreeMap<String, String> {
        self.try_load_state(chat).await.unwrap_or_default()
    }

    async fn try_load_state(&self, chat: i64) -> Option<BTreeMap<String, String>> {
        let rows = sqlx::query("SELECT key, value FROM yambo_chat_state WHERE chat_id = $1")
            .bind(chat)
            .fetch_all(&self.pool)
            .await;
        match rows {
            Ok(rows) => Some(
                rows.into_iter()
                    .filter_map(|r| match (r.try_get::<String, _>(0), r.try_get::<String, _>(1)) {
                        (Ok(k), Ok(v)) => Some((k, v)),
                        (k_err, v_err) => {
                            tracing::error!(chat, "failed to decode chat state row: {k_err:?} {v_err:?}");
                            None
                        }
                    })
                    .collect(),
            ),
            Err(e) => {
                // A failed read is not an empty map: callers that write back
                // must skip the write instead of deleting every key.
                tracing::error!(chat, error = %e, "failed to load chat state");
                None
            }
        }
    }

    async fn mutate_state(
        &self,
        chat: i64,
        set: &BTreeMap<String, String>,
        delete: &[String],
    ) {
        // Per-key statements in one transaction: keys this caller never
        // touched survive a concurrent run.
        let result: Result<(), sqlx::Error> = async {
            let mut tx = self.pool.begin().await?;
            for key in delete {
                sqlx::query("DELETE FROM yambo_chat_state WHERE chat_id = $1 AND key = $2")
                    .bind(chat)
                    .bind(key)
                    .execute(&mut *tx)
                    .await?;
            }
            for (key, value) in set {
                sqlx::query(
                    "INSERT INTO yambo_chat_state (chat_id, key, value) VALUES ($1, $2, $3) \
                     ON CONFLICT (chat_id, key) DO UPDATE SET value = excluded.value",
                )
                .bind(chat)
                .bind(key)
                .bind(value)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::error!(chat, error = %e, "failed to mutate chat state");
        }
    }

    async fn load_context(&self, chat: i64) -> Option<String> {
        let row = sqlx::query("SELECT context FROM yambo_chat_context WHERE chat_id = $1")
            .bind(chat)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()?;
        row.try_get::<Option<String>, _>(0).ok().flatten()
    }

    async fn save_context(&self, chat: i64, context: Option<String>) {
        let body = async |tx: &mut sqlx::AnyConnection| -> Result<(), sqlx::Error> {
            sqlx::query("INSERT INTO yambo_chat_context (chat_id, context) VALUES ($1, $2)")
                .bind(chat)
                .bind(context)
                .execute(&mut *tx)
                .await?;
            Ok(())
        };
        with_tx!(self.pool, chat, "yambo_chat_context", body);
    }

    async fn load_dialog(&self, chat: i64) -> Option<DialogRuntimeState> {
        let row = sqlx::query("SELECT dialog FROM yambo_chat_dialog WHERE chat_id = $1")
            .bind(chat)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()?;
        let raw: String = row.try_get(0).ok()?;
        match serde_json::from_str(&raw) {
            Ok(state) => Some(state),
            Err(e) => {
                tracing::error!(chat, error = %e, "corrupt dialog state; dropping");
                None
            }
        }
    }

    async fn save_dialog(&self, chat: i64, dialog: DialogRuntimeState) {
        let Ok(raw) = serde_json::to_string(&dialog) else {
            tracing::error!(chat, "failed to serialize dialog state");
            return;
        };
        let body = async |tx: &mut sqlx::AnyConnection| -> Result<(), sqlx::Error> {
            sqlx::query("INSERT INTO yambo_chat_dialog (chat_id, dialog) VALUES ($1, $2)")
                .bind(chat)
                .bind(raw)
                .execute(&mut *tx)
                .await?;
            Ok(())
        };
        with_tx!(self.pool, chat, "yambo_chat_dialog", body);
    }

    async fn clear_dialog(&self, chat: i64) {
        if let Err(e) = sqlx::query("DELETE FROM yambo_chat_dialog WHERE chat_id = $1")
            .bind(chat)
            .execute(&self.pool)
            .await
        {
            tracing::error!(chat, error = %e, "failed to clear dialog");
        }
    }

    async fn clear_all_dialogs(&self) {
        if let Err(e) = sqlx::query("DELETE FROM yambo_chat_dialog")
            .execute(&self.pool)
            .await
        {
            tracing::error!(error = %e, "failed to clear all dialogs");
        }
    }

    async fn load_language(&self, chat: i64) -> Option<String> {
        let row = sqlx::query("SELECT lang FROM yambo_chat_lang WHERE chat_id = $1")
            .bind(chat)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()?;
        row.try_get::<Option<String>, _>(0).ok().flatten()
    }

    async fn save_language(&self, chat: i64, language: Option<String>) {
        let result: Result<(), sqlx::Error> = async {
            let mut tx = self.pool.begin().await?;
            sqlx::query("DELETE FROM yambo_chat_lang WHERE chat_id = $1")
                .bind(chat)
                .execute(&mut *tx)
                .await?;
            if let Some(lang) = &language {
                sqlx::query("INSERT INTO yambo_chat_lang (chat_id, lang) VALUES ($1, $2)")
                    .bind(chat)
                    .bind(lang)
                    .execute(&mut *tx)
                    .await?;
            }
            tx.commit().await?;
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::error!(chat, error = %e, "failed to save chat language");
        }
    }

    async fn incr_counter(&self, key: &str) -> u64 {
        // Atomic UPSERT+RETURNING works on both sqlite (3.35+) and postgres.
        let row = sqlx::query(
            "INSERT INTO yambo_counters (key, value) VALUES ($1, 1) \
             ON CONFLICT(key) DO UPDATE SET value = value + 1 RETURNING value",
        )
        .bind(key)
        .fetch_one(&self.pool)
        .await;
        let result = match row.and_then(|r| r.try_get::<i64, _>(0)) {
            Ok(v) => u64::try_from(v).unwrap_or(u64::MAX),
            Err(e) => {
                tracing::error!(key, error = %e, "failed to increment counter");
                u64::MAX // fail closed: the caller treats this as exhausted
            }
        };
        let ops = self
            .ops
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        if ops % COUNTER_PRUNE_EVERY == 0 {
            self.prune_counters().await;
        }
        result
    }

    async fn load_schedule_output(&self, schedule: &str) -> Option<String> {
        let row = sqlx::query("SELECT output FROM yambo_schedule_outputs WHERE schedule = $1")
            .bind(schedule)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()?;
        row.try_get::<String, _>(0).ok()
    }

    async fn save_schedule_output(&self, schedule: &str, output: &str) {
        // UPSERT works on both sqlite (3.35+) and postgres.
        let result = sqlx::query(
            "INSERT INTO yambo_schedule_outputs (schedule, output) VALUES ($1, $2) \
             ON CONFLICT(schedule) DO UPDATE SET output = $2",
        )
        .bind(schedule)
        .bind(output)
        .execute(&self.pool)
        .await;
        if let Err(e) = result {
            tracing::error!(schedule, error = %e, "failed to save schedule output marker");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_hides_the_password() {
        assert_eq!(
            redact_url("postgres://user:p@ss@host:5432/db"),
            "postgres://user:***@host:5432/db"
        );
        assert_eq!(redact_url("postgres://user@host/db"), "postgres://user:***@host/db");
        assert_eq!(redact_url("postgres://host/db"), "postgres://host/db");
        assert_eq!(redact_url("sqlite://./state.db"), "sqlite://./state.db");
        assert!(!redact_url("postgres://user:secret@host/db").contains("secret"));
    }

    #[tokio::test]
    async fn mutate_state_touches_only_the_given_keys() {
        let store = MemoryStateStore::new();
        store
            .mutate_state(
                1,
                &BTreeMap::from([
                    ("keep".to_string(), "1".to_string()),
                    ("drop".to_string(), "2".to_string()),
                ]),
                &[],
            )
            .await;
        store
            .mutate_state(
                1,
                &BTreeMap::from([("new".to_string(), "3".to_string())]),
                &["drop".to_string()],
            )
            .await;
        let state = store.load_state(1).await;
        assert_eq!(state.get("keep").map(String::as_str), Some("1"));
        assert_eq!(state.get("new").map(String::as_str), Some("3"));
        assert_eq!(state.get("drop"), None);
    }

    #[tokio::test]
    async fn concurrent_mutations_do_not_clobber_each_other() {
        let store = std::sync::Arc::new(MemoryStateStore::new());
        store
            .mutate_state(1, &BTreeMap::from([("base".to_string(), "0".to_string())]), &[])
            .await;
        let a = store.clone();
        let b = store.clone();
        let ta = tokio::spawn(async move {
            a.mutate_state(1, &BTreeMap::from([("a".to_string(), "1".to_string())]), &[])
                .await;
        });
        let tb = tokio::spawn(async move {
            b.mutate_state(1, &BTreeMap::from([("b".to_string(), "2".to_string())]), &[])
                .await;
        });
        ta.await.unwrap();
        tb.await.unwrap();
        let state = store.load_state(1).await;
        assert_eq!(state.get("base").map(String::as_str), Some("0"));
        assert_eq!(state.get("a").map(String::as_str), Some("1"));
        assert_eq!(state.get("b").map(String::as_str), Some("2"));
    }

    #[tokio::test]
    async fn sqlite_mutate_state_is_per_key() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(sqlite_store(&dir, "mutate.db").await);
        store
            .mutate_state(
                1,
                &BTreeMap::from([
                    ("keep".to_string(), "1".to_string()),
                    ("drop".to_string(), "2".to_string()),
                ]),
                &[],
            )
            .await;
        let a = store.clone();
        let b = store.clone();
        let ta = tokio::spawn(async move {
            a.mutate_state(1, &BTreeMap::from([("a".to_string(), "1".to_string())]), &[])
                .await;
        });
        let tb = tokio::spawn(async move {
            b.mutate_state(
                1,
                &BTreeMap::from([("b".to_string(), "2".to_string())]),
                &["drop".to_string()],
            )
            .await;
        });
        ta.await.unwrap();
        tb.await.unwrap();
        let state = store.load_state(1).await;
        assert_eq!(state.get("keep").map(String::as_str), Some("1"));
        assert_eq!(state.get("a").map(String::as_str), Some("1"));
        assert_eq!(state.get("b").map(String::as_str), Some("2"));
        assert_eq!(state.get("drop"), None);
    }

    #[test]
    fn stale_budget_keys_are_detected() {
        let today = chrono::NaiveDate::from_ymd_opt(2026, 12, 3).expect("valid date");
        assert!(is_stale_budget_key("llm_budget/brain#1/2026-11-01", today));
        assert!(!is_stale_budget_key("llm_budget/brain#1/2026-12-03", today));
        assert!(!is_stale_budget_key("llm_budget/brain#1/2026-12-01", today));
        assert!(!is_stale_budget_key("other/key/2020-01-01", today));
        assert!(!is_stale_budget_key("llm_budget/brain#1/not-a-date", today));
    }

    #[tokio::test]
    async fn memory_counters_are_pruned() {
        let store = MemoryStateStore::new();
        let old_day = (chrono::Utc::now().date_naive() - chrono::Duration::days(30))
            .format("%Y-%m-%d")
            .to_string();
        let stale = format!("llm_budget/brain#1/{old_day}");
        store.incr_counter(&stale).await;
        store.incr_counter("llm_budget/brain#1/not-a-date").await;
        for _ in 0..COUNTER_PRUNE_EVERY {
            store.incr_counter("probe").await;
        }
        // The stale day was pruned and starts over; unparsable and
        // non-budget keys survive.
        assert_eq!(store.incr_counter(&stale).await, 1);
        assert_eq!(store.incr_counter("llm_budget/brain#1/not-a-date").await, 2);
    }

    #[tokio::test]
    async fn roundtrip() {
        let store = MemoryStateStore::new();
        assert_eq!(store.load_state(1).await, BTreeMap::new());
        assert_eq!(store.load_context(1).await, None);
        assert_eq!(store.load_dialog(1).await, None);

        let state = BTreeMap::from([("k".to_string(), "v".to_string())]);
        store.mutate_state(1, &state, &[]).await;
        store.save_context(1, Some("mode".to_string())).await;

        assert_eq!(store.load_state(1).await.get("k").map(String::as_str), Some("v"));
        assert_eq!(store.load_context(1).await.as_deref(), Some("mode"));

        store.save_context(1, None).await;
        assert_eq!(store.load_context(1).await, None);

        store.save_schedule_output("daily", "report v1").await;
        assert_eq!(store.load_schedule_output("daily").await.as_deref(), Some("report v1"));
        store.save_schedule_output("daily", "report v2").await;
        assert_eq!(store.load_schedule_output("daily").await.as_deref(), Some("report v2"));
        assert_eq!(store.load_schedule_output("other").await, None);
    }

    #[tokio::test]
    async fn dialog_roundtrip() {
        let store = MemoryStateStore::new();
        let dstate = DialogRuntimeState {
            dialog: "report_args".into(),
            dialog_id: "dlg-test".into(),
            handler: 2,
            step: 1,
            user_id: 1,
            answers: BTreeMap::from([("from".into(), "2026-11-01".into())]),
            started_at_unix: crate::dialog::now_unix(),
        };
        store.save_dialog(5, dstate).await;
        let loaded = store.load_dialog(5).await.unwrap();
        assert_eq!(loaded.dialog, "report_args");
        assert_eq!(loaded.step, 1);
        assert_eq!(loaded.answers.get("from").map(String::as_str), Some("2026-11-01"));

        store.clear_dialog(5).await;
        assert_eq!(store.load_dialog(5).await, None);
    }

    // ---- sqlite backend ----

    async fn sqlite_store(dir: &tempfile::TempDir, file: &str) -> SqlStateStore {
        SqlStateStore::connect(&format!("sqlite://{}/{}", dir.path().display(), file))
            .await
            .expect("sqlite store connects and creates the schema")
    }

    #[tokio::test]
    async fn sqlite_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = sqlite_store(&dir, "one.db").await;
        assert_eq!(store.load_state(7).await, BTreeMap::new());
        assert_eq!(store.load_context(7).await, None);
        assert_eq!(store.load_dialog(7).await, None);

        let state = BTreeMap::from([("mode".to_string(), "armed".to_string())]);
        store.mutate_state(7, &state, &[]).await;
        store.save_context(7, Some("quiz".to_string())).await;
        let dstate = DialogRuntimeState {
            dialog: "form".into(),
            dialog_id: "dlg-test".into(),
            handler: 3,
            step: 2,
            user_id: 1,
            answers: BTreeMap::from([("name".into(), "ada".into())]),
            started_at_unix: crate::dialog::now_unix(),
        };
        store.save_dialog(7, dstate).await;

        assert_eq!(store.load_state(7).await, state);
        assert_eq!(store.load_context(7).await.as_deref(), Some("quiz"));
        let loaded = store.load_dialog(7).await.unwrap();
        assert_eq!(loaded.dialog, "form");
        assert_eq!(loaded.step, 2);
        assert_eq!(loaded.answers.get("name").map(String::as_str), Some("ada"));

        // Mutations are per key: a key the caller never touched survives,
        // an explicit delete removes it.
        store
            .mutate_state(
                7,
                &BTreeMap::from([("other".to_string(), "x".to_string())]),
                &["mode".to_string()],
            )
            .await;
        assert!(store.load_state(7).await.get("mode").is_none());
        assert_eq!(store.load_state(7).await.get("other").map(String::as_str), Some("x"));

        store.save_context(7, None).await;
        assert_eq!(store.load_context(7).await, None);
        store.clear_dialog(7).await;
        assert_eq!(store.load_dialog(7).await, None);
    }

    #[tokio::test]
    async fn language_roundtrip() {
        let store = MemoryStateStore::new();
        assert_eq!(store.load_language(1).await, None);
        store.save_language(1, Some("ru".to_string())).await;
        assert_eq!(store.load_language(1).await.as_deref(), Some("ru"));
        store.save_language(1, None).await;
        assert_eq!(store.load_language(1).await, None);
    }

    #[tokio::test]
    async fn counter_increments_atomically() {
        let store = MemoryStateStore::new();
        assert_eq!(store.incr_counter("llm_budget/brain#1/2026-11-14").await, 1);
        assert_eq!(store.incr_counter("llm_budget/brain#1/2026-11-14").await, 2);
        assert_eq!(store.incr_counter("llm_budget/brain#1/2026-11-14").await, 3);
        // Different key → independent counter.
        assert_eq!(store.incr_counter("llm_budget/brain#2/2026-11-14").await, 1);
    }

    #[tokio::test]
    async fn sqlite_schedule_output_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = sqlite_store(&dir, "sched.db").await;
        assert_eq!(store.load_schedule_output("daily").await, None);
        store.save_schedule_output("daily", "report v1").await;
        assert_eq!(
            store.load_schedule_output("daily").await.as_deref(),
            Some("report v1")
        );
        store.save_schedule_output("daily", "report v2").await;
        assert_eq!(
            store.load_schedule_output("daily").await.as_deref(),
            Some("report v2")
        );
        assert_eq!(store.load_schedule_output("other").await, None);
    }

    #[tokio::test]
    async fn sqlite_survives_reconnect() {
        let dir = tempfile::tempdir().unwrap();
        let store = sqlite_store(&dir, "two.db").await;
        store
            .mutate_state(9, &BTreeMap::from([("k".to_string(), "v".to_string())]), &[])
            .await;
        store.save_context(9, Some("ctx".to_string())).await;
        drop(store);

        // A fresh connection over the same file sees the data.
        let reopened = sqlite_store(&dir, "two.db").await;
        assert_eq!(reopened.load_state(9).await.get("k").map(String::as_str), Some("v"));
        assert_eq!(reopened.load_context(9).await.as_deref(), Some("ctx"));
    }
}

#[tokio::test]
async fn clear_all_dialogs_drops_every_chat() {
    let store = MemoryStateStore::new();
    for chat in [1, 2, 3] {
        let dstate = DialogRuntimeState {
            dialog: "form".into(),
            dialog_id: format!("dlg-{chat}"),
            handler: 0,
            step: 0,
            user_id: 1,
            answers: BTreeMap::new(),
            started_at_unix: crate::dialog::now_unix(),
        };
        store.save_dialog(chat, dstate).await;
    }
    // State maps survive; dialogs do not.
    store
        .mutate_state(1, &BTreeMap::from([("keep".to_string(), "1".to_string())]), &[])
        .await;

    store.clear_all_dialogs().await;
    assert_eq!(store.load_dialog(1).await, None);
    assert_eq!(store.load_dialog(2).await, None);
    assert_eq!(store.load_dialog(3).await, None);
    assert_eq!(store.load_state(1).await.get("keep").map(String::as_str), Some("1"));
}
