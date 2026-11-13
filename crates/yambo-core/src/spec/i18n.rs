//! i18n specification: a message catalog with per-language literals, a
//! default language and the resolution order (stored user choice →
//! Telegram `language_code` → default).

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct I18nSpec {
    /// Language used when nothing better is known; must be listed in
    /// `languages`.
    #[serde(default = "default_language")]
    pub default: String,
    /// Supported language codes (BCP-47-ish, e.g. `en`, `ru`, `pt-BR`).
    pub languages: Vec<String>,
    /// Message catalog: key → language → literal text. Catalog values are
    /// literals, not templates — dynamic content goes through normal
    /// interpolation next to `{{ t("key") }}`.
    pub messages: BTreeMap<String, BTreeMap<String, String>>,
}

fn default_language() -> String {
    "en".to_string()
}

impl I18nSpec {
    /// Resolve a message key for a language: exact match, then the catalog
    /// default language. Returns None when the key is unknown entirely.
    pub fn resolve(&self, key: &str, lang: &str) -> Option<String> {
        let entry = self.messages.get(key)?;
        entry.get(lang).cloned().or_else(|| entry.get(&self.default).cloned())
    }

    /// Pick the best language for a user: an explicit stored choice, then
    /// the prefix of Telegram's `language_code` (`en-US` → `en`), then the
    /// default.
    pub fn pick_language(
        &self,
        stored: Option<&str>,
        telegram_code: Option<&str>,
    ) -> String {
        if let Some(stored) = stored {
            if self.languages.iter().any(|l| l == stored) {
                return stored.to_string();
            }
        }
        if let Some(code) = telegram_code {
            let lower = code.to_lowercase();
            for lang in &self.languages {
                let l = lang.to_lowercase();
                if lower == l || lower.starts_with(&format!("{l}-")) {
                    return lang.clone();
                }
            }
        }
        self.default.clone()
    }
}
