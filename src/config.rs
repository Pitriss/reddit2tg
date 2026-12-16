use std::{fs, path::Path};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub reddit: RedditConfig,
    pub telegram: TelegramConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub bridge: BridgeConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RedditConfig {
    #[serde(default)]
    pub session: String,
    #[serde(default = "default_homeserver")]
    pub homeserver: String,
}

impl Default for RedditConfig {
    fn default() -> Self {
        Self { session: String::new(), homeserver: default_homeserver() }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramConfig {
    pub bot_token: String,
    #[serde(default)]
    pub chat_id: i64,
    #[serde(default)]
    pub operator_user_id: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_db_path")]
    pub path: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            path: default_db_path(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct BridgeConfig {
    #[serde(default = "default_matrix_timeout_ms")]
    pub matrix_timeout_ms: u64,
    #[serde(default = "default_telegram_timeout_secs")]
    pub telegram_timeout_secs: u64,
    #[serde(default = "default_refresh_before_secs")]
    pub refresh_before_secs: u64,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            matrix_timeout_ms: default_matrix_timeout_ms(),
            telegram_timeout_secs: default_telegram_timeout_secs(),
            refresh_before_secs: default_refresh_before_secs(),
        }
    }
}

fn default_homeserver() -> String {
    "https://matrix.redditspace.com".to_owned()
}

fn default_db_path() -> String {
    "/var/lib/reddit2tg/reddit2tg.sqlite3".to_owned()
}

const fn default_matrix_timeout_ms() -> u64 {
    10_000
}
const fn default_telegram_timeout_secs() -> u64 {
    45
}
const fn default_refresh_before_secs() -> u64 {
    3_600
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("cannot read config {}", path.display()))?;
        let cfg: Self =
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        if self.telegram.bot_token.trim().is_empty()
            || self.telegram.bot_token.contains("PASTE_BOT_TOKEN")
        {
            bail!("configure telegram.bot_token before starting the bot");
        }
        if self.telegram.chat_id > 0 {
            bail!("telegram.chat_id must be a supergroup ID or 0 for setup");
        }
        if self.telegram.operator_user_id < 0 {
            bail!("telegram.operator_user_id must be positive or 0 for setup");
        }
        if self.bridge.matrix_timeout_ms < 1_000 || self.bridge.matrix_timeout_ms > 60_000 {
            bail!("bridge.matrix_timeout_ms must be in 1000..60000");
        }
        if self.bridge.telegram_timeout_secs < 1 || self.bridge.telegram_timeout_secs > 50 {
            bail!("bridge.telegram_timeout_secs must be in 1..50");
        }
        Ok(())
    }

    pub fn has_reddit_session(&self) -> bool {
        self.reddit_cookie_header().split(';').any(|pair| {
            pair.trim().split_once('=').is_some_and(|(key, value)| {
                key.trim() == "reddit_session" && !value.trim().is_empty()
            })
        })
    }

    pub fn reddit_cookie_header(&self) -> String {
        let raw = self.reddit.session.trim();
        if raw.is_empty() || raw == "PASTE_TOML_ESCAPED_COOKIE_HEADER_HERE" {
            return String::new();
        }
        if raw.contains('=') {
            raw.to_owned()
        } else {
            format!("reddit_session={raw}")
        }
    }
}
