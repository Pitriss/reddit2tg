use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::Deserialize;

use crate::{config::Config, db::Db, reddit::RedditClient, telegram::{Message, TelegramClient}};

const MAX_IMPORT: u64 = 128 * 1024;
const IMPORT_FORMAT: &str = "reddit2tg-session-v1";
const IMPORT_ORIGIN: &str = "https://www.reddit.com/chat/";

#[derive(Deserialize)]
struct SessionExport {
    format: String,
    origin: String,
    cookie_header: String,
}

fn unix_time() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

fn random_code() -> Result<String> {
    let mut bytes = [0u8; 18];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn session_path(cfg: &Config) -> PathBuf {
    let mut path = PathBuf::from(&cfg.storage.path);
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".reddit-session");
    path.set_file_name(name);
    path
}

fn validate_header(header: &str) -> Result<()> {
    ensure!(!header.is_empty() && header.len() <= 65536, "invalid cookie header size");
    ensure!(!header.contains(['\r', '\n', '\0']), "invalid cookie header");
    ensure!(reqwest::header::HeaderValue::from_str(header).is_ok(), "invalid cookie header");
    ensure!(header.split(';').any(|pair| pair.trim().split_once('=')
        .is_some_and(|(key, value)| key.trim() == "reddit_session" && !value.trim().is_empty())),
        "reddit_session cookie is missing");
    Ok(())
}

fn parse_import(raw: &str, plain: bool) -> Result<String> {
    let header = if plain {
        raw.trim().to_owned()
    } else {
        let data: SessionExport = serde_json::from_str(raw)
            .map_err(|_| anyhow::anyhow!("invalid browser session export"))?;
        ensure!(data.format == IMPORT_FORMAT && data.origin == IMPORT_ORIGIN,
            "unsupported browser session export format or origin");
        data.cookie_header
    };
    validate_header(&header)?;
    Ok(header)
}

fn read_imported(cfg: &Config) -> Result<Option<String>> {
    let path = session_path(cfg);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(value) => value,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(metadata.is_file() && metadata.permissions().mode() & 0o077 == 0,
        "imported Reddit session must be a regular owner-only file");
    ensure!(metadata.len() <= 65536, "imported Reddit session file is too large");
    let header = fs::read_to_string(path)?;
    validate_header(&header)?;
    Ok(Some(header))
}

fn atomic_write(path: &Path, header: &str) -> Result<()> {
    let temporary = path.with_extension(format!("session-tmp-{}", random_code()?));
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary)?;
        file.write_all(header.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn meta_id(db: &Db, key: &str) -> Result<i64> {
    match db.get_meta(key)? {
        Some(value) => value.parse().context("invalid saved Telegram setup ID"),
        None => Ok(0),
    }
}

pub fn effective_config(base: &Config, db: &Db) -> Result<Config> {
    let mut cfg = base.clone();
    if cfg.telegram.operator_user_id == 0 {
        cfg.telegram.operator_user_id = meta_id(db, "setup_operator_id")?;
    }
    if cfg.telegram.chat_id == 0 {
        cfg.telegram.chat_id = meta_id(db, "setup_chat_id")?;
    }
    if let Some(header) = read_imported(&cfg)? {
        cfg.reddit.session = header;
    }
    Ok(cfg)
}

pub fn require_ready(cfg: &Config) -> Result<()> {
    ensure!(cfg.telegram.operator_user_id > 0, "Telegram operator is not paired; use setup-code");
    ensure!(cfg.telegram.chat_id < 0, "Telegram forum is not bound; use /bind");
    ensure!(cfg.has_reddit_session(), "Reddit is not configured; use import-session or reddit.session");
    Ok(())
}

pub fn print_pairing_code(cfg: &Config, db: &Db) -> Result<()> {
    ensure!(cfg.telegram.operator_user_id == 0, "operator is already configured");
    let code = random_code()?;
    db.issue_setup_code(&code, unix_time() + 600)?;
    println!("Send this one-time command in the private chat with your bot (expires in 10 minutes):");
    println!("/start {code}");
    Ok(())
}

pub async fn import_session(base: &Config, db: &Db, raw: bool) -> Result<()> {
    let mut input = String::new();
    io::stdin().take(MAX_IMPORT + 1).read_to_string(&mut input)
        .map_err(|_| anyhow::anyhow!("could not read session import from stdin"))?;
    ensure!((input.len() as u64) <= MAX_IMPORT, "session import too large");
    let header = parse_import(&input, raw)?;
    let mut cfg = base.clone();
    cfg.reddit.session = header.clone();
    // Require a fresh Reddit -> Matrix login; an existing SQLite access token is
    // deliberately insufficient to accept the supplied cookie.
    let verified = RedditClient::new(&cfg, db.clone())?.probe_browser_session().await
        .map_err(|_| anyhow::anyhow!("Reddit session validation failed; open Reddit Chat in the browser, sign in and export again"))?;
    let known = db.get_meta("reddit_account_id")?
        .or(db.load_matrix_session()?.map(|session| session.user_id));
    if let Some(id) = known {
        ensure!(id == verified.user_id, "Reddit account differs from the existing database; import rejected");
    } else if !db.rooms()?.is_empty() {
        bail!("existing database has chat mappings but no verifiable Reddit account identity; use the existing configuration or a separate database");
    }
    // Never store the long-lived browser cookie in Telegram or the SQLite database.
    // Pin the verified identity before publishing the local credential file.
    db.set_meta("reddit_account_id", &verified.user_id)?;
    atomic_write(&session_path(&cfg), &header)?;
    println!("Reddit session verified for {} and installed. The running bridge will reload it.", verified.user_id);
    Ok(())
}

pub async fn wait_for_session_change(cfg: &Config) {
    loop {
        tokio::time::sleep(Duration::from_secs(3)).await;
        match read_imported(cfg) {
            Ok(Some(header)) if header != cfg.reddit_cookie_header() => return,
            Ok(_) => {}
            Err(_) => tracing::warn!("cannot read imported Reddit session; keeping current credentials"),
        }
    }
}

fn telegram_client(cfg: &Config) -> Result<TelegramClient> {
    TelegramClient::new(&cfg.telegram.bot_token, cfg.telegram.chat_id, cfg.telegram.operator_user_id)
}

fn guide(cfg: &Config, db: &Db, active: bool) -> Result<String> {
    let mut text = String::from("reddit2tg standalone — nastavení\n\nTelegram bot: připojen.\n");
    if cfg.telegram.chat_id == 0 {
        text.push_str("1. Vytvoř soukromou Telegram superskupinu, zapni Témata (Topics), přidej tohoto bota jako správce s právem spravovat témata. Potom v General napiš /bind.\n");
    } else {
        text.push_str("Telegram fórum: nastaveno (při startu se ověřují oprávnění).\n");
    }
    if !cfg.has_reddit_session() || db.auth_alert_active()? {
        text.push_str("\nReddit: vyžaduje aktivaci nebo obnovu.\n2. V prohlížeči otevři https://www.reddit.com/chat/ a přihlas se. Rozšíření reddit2tg uloží soubor reddit2tg-session.json.\n3. Na serveru spusť jako uživatel služby:\nsudo -u reddit2tg reddit2tg import-session < reddit2tg-session.json\nPři vzdáleném serveru předej soubor přes SSH. Soubor obsahuje přihlašovací údaje; nikdy jej neposílej botovi. Původní reddit.session v config.toml a Firefox helper zůstávají podporované.\n");
    } else if active {
        text.push_str("\nReddit: relace je nastavena; runtime případnou chybu autentizace oznámí.\n");
    } else {
        text.push_str("\nReddit: relace je nastavena, čekám na ověření Telegram fóra.\n");
    }
    text.push_str("\n/status — stav\n/setup — tento průvodce\n/reauth — návod k obnově Reddit relace");
    Ok(text)
}

async fn handle_command(base: &Config, db: &Db, telegram: &TelegramClient, message: &Message, active: bool) -> Result<bool> {
    let Some(from) = message.from.as_ref().filter(|user| !user.is_bot) else { return Ok(false); };
    let Some(text) = message.text.as_deref() else { return Ok(false); };
    let mut parts = text.split_whitespace();
    let Some(first) = parts.next() else { return Ok(false); };
    let command = first.split('@').next().unwrap_or(first);
    let private = message.chat.id > 0 && message.chat.id == from.id;
    let general = message.chat.id < 0 && message.message_thread_id.is_none_or(|id| id == 1);
    let cfg = effective_config(base, db)?;
    if cfg.telegram.operator_user_id == 0 {
        if !private || command != "/start" {
            return Ok(false);
        }
        let paired = if let Some(code) = parts.next().filter(|_| parts.next().is_none()) {
            db.claim_setup_operator(code, from.id, unix_time())?
        } else {
            false
        };
        if !paired {
            telegram.send_setup_reply(message, "Pro spárování spusť na serveru jako uživatel služby: reddit2tg setup-code. Potom sem vlož pouze vygenerovaný jednorázový příkaz /start. Neposílej token ani cookies.").await?;
        } else {
            let cfg = effective_config(base, db)?;
            telegram.send_setup_reply(message, &format!("Operátor bezpečně spárován.\n\n{}", guide(&cfg, db, false)?)).await?;
        }
        return Ok(true);
    }
    if from.id != cfg.telegram.operator_user_id {
        return Ok(false);
    }
    if !active && command == "/bind" {
        if !general {
            telegram.send_setup_reply(message, "Příkaz /bind spusť v General soukromé superskupiny se zapnutými tématy.").await?;
        } else if cfg.telegram.chat_id != 0 && cfg.telegram.chat_id != message.chat.id {
            telegram.send_setup_reply(message, "Jiné fórum je již nastavené; změna skupiny vyžaduje místní konfiguraci a kontrolu databáze.").await?;
        } else {
            let mut candidate = cfg.clone();
            candidate.telegram.chat_id = message.chat.id;
            match telegram_client(&candidate)?.probe().await {
                Ok(_) => {
                    db.set_meta("setup_chat_id", &message.chat.id.to_string())?;
                    telegram.send_setup_reply(message, &format!("Fórum a oprávnění ověřeny.\n\n{}", guide(&candidate, db, false)?)).await?;
                }
                Err(_) => {
                    telegram.send_setup_reply(message, "Fórum nelze ověřit. Zkontroluj, že jde o superskupinu s Topics a bot je správce s právem Manage Topics. Poté zopakuj /bind.").await?;
                }
            }
        }
        return Ok(true);
    }
    if !(private || (general && message.chat.id == cfg.telegram.chat_id)) {
        return Ok(false);
    }
    if matches!(command, "/start" | "/setup" | "/status" | "/reauth") || (!active || private) && command == "/help" {
        let response = if command == "/reauth" {
            String::from("Otevři Reddit Chat v prohlížeči, přihlas se a exportuj relaci rozšířením. Na serveru ji ověř a nainstaluj:\nsudo -u reddit2tg reddit2tg import-session < reddit2tg-session.json\nBot nikdy nepotřebuje obdržet cookies jako zprávu. Původní postup s config.toml je také možný (po změně restartuj službu).")
        } else {
            guide(&cfg, db, active)?
        };
        telegram.send_setup_reply(message, &response).await?;
        return Ok(true);
    }
    Ok(false)
}

pub async fn handle_active_command(cfg: &Config, db: &Db, telegram: &TelegramClient, message: &Message) -> Result<bool> {
    handle_command(cfg, db, telegram, message, true).await
}

pub async fn wait_until_ready(base: &Config, db: &Db) -> Result<Option<Config>> {
    let telegram = telegram_client(base)?;
    telegram.probe_bot().await.map_err(|_| anyhow::anyhow!("Telegram bot token/webhook check failed; check the token and disable any webhook"))?;
    loop {
        let cfg = effective_config(base, db)?;
        if require_ready(&cfg).is_ok() {
            if telegram_client(&cfg)?.probe().await.is_ok() {
                return Ok(Some(cfg));
            }
            tracing::warn!("Telegram forum probe failed; staying in setup mode");
        }
        let offset = meta_id(db, "telegram_offset")?;
        let updates = tokio::select! {
            result = telegram.get_updates(offset, 5) => result,
            _ = tokio::signal::ctrl_c() => return Ok(None),
        };
        match updates {
            Ok(updates) => {
                for update in updates {
                    if let Some(message) = update.message.as_ref() {
                        if handle_command(base, db, &telegram, message, false).await.is_err() {
                            tracing::warn!("Telegram setup command failed; retry the command");
                        }
                    }
                    db.set_meta("telegram_offset", &update.update_id.saturating_add(1).to_string())?;
                }
            }
            Err(_) => {
                tracing::warn!("Telegram setup polling failed; retrying");
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_accepts_only_the_expected_origin_and_cookie() {
        let json = r#"{"format":"reddit2tg-session-v1","origin":"https://www.reddit.com/chat/","cookie_header":"reddit_session=test; csrf_token=x"}"#;
        assert!(parse_import(json, false).is_ok());
        assert!(parse_import(&json.replace("www.reddit.com", "example.org"), false).is_err());
        assert!(parse_import("csrf_token=x", true).is_err());
        assert!(parse_import("reddit_session=test\r\nX-Injected: y", true).is_err());
        assert!(parse_import("reddit_session=legacy", true).is_ok());
    }

    #[test]
    fn pairing_is_expiring_and_single_use() {
        let dir = std::env::temp_dir().join(format!("reddit2tg-test-{}", random_code().unwrap()));
        fs::create_dir(&dir).unwrap();
        let db = Db::new(dir.join("test.sqlite")).unwrap();
        db.issue_setup_code("sample", 100).unwrap();
        assert!(!db.claim_setup_operator("wrong", 12, 90).unwrap());
        assert!(!db.claim_setup_operator("sample", 12, 101).unwrap());
        assert!(db.claim_setup_operator("sample", 12, 99).unwrap());
        assert!(!db.claim_setup_operator("sample", 13, 99).unwrap());
        assert!(db.issue_setup_code("second", 200).is_err());
        assert_eq!(meta_id(&db, "setup_operator_id").unwrap(), 12);
        fs::remove_dir_all(dir).unwrap();
    }
}
