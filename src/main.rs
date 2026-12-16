mod bridge;
mod config;
mod db;
mod reddit;
mod setup;
mod telegram;

use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use clap::{Parser, Subcommand};
use tokio::time::sleep;
use tracing::error;
use tracing_subscriber::EnvFilter;

use crate::{
    bridge::Bridge, config::Config, db::Db, reddit::RedditClient, telegram::TelegramClient,
};

#[derive(Debug, Parser)]
#[command(name = "reddit2tg", version, about = "Reddit Chat <-> Telegram bridge")]
struct Cli {
    #[arg(
        long,
        default_value = "/etc/reddit2tg/config.toml",
        env = "REDDIT2TG_CONFIG"
    )]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    Run,
    Check,
    /// Print a short-lived, single-use Telegram operator pairing code.
    SetupCode,
    /// Validate and install a browser session from stdin (never from arguments).
    ImportSession {
        /// Accept a raw Cookie header instead of the extension's JSON export.
        #[arg(long)]
        raw: bool,
    },
    ReconcileNames {
        #[arg(long)]
        dry_run: bool,
    },
}

const RUNTIME_RECOVERY_DELAY_SECS: u64 = 5;

fn build_bridge(cfg: &Config, db: &Db) -> Result<Bridge> {
    let reddit = RedditClient::new(cfg, db.clone())?;
    let telegram = TelegramClient::new(
        &cfg.telegram.bot_token,
        cfg.telegram.chat_id,
        cfg.telegram.operator_user_id,
    )?;
    Ok(Bridge::new(cfg.clone(), db.clone(), reddit, telegram))
}

async fn run_supervised(cfg: &Config, db: &Db) -> Result<()> {
    let mut recovery_generation = 0u64;
    loop {
        let Some(effective) = setup::wait_until_ready(cfg, db).await? else {
            return Ok(());
        };
        let bridge = build_bridge(&effective, db)?;
        match bridge.run().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                recovery_generation = recovery_generation.saturating_add(1);
                error!(
                    error = %format!("{error:#}"),
                    recovery_generation,
                    delay_secs = RUNTIME_RECOVERY_DELAY_SECS,
                    "bridge runtime unhealthy; recreating Reddit and Telegram clients"
                );
                sleep(Duration::from_secs(RUNTIME_RECOVERY_DELAY_SECS)).await;
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .compact()
        .init();

    let cli = Cli::parse();
    let cfg = Config::load(&cli.config)?;
    let db = Db::new(&cfg.storage.path)?;

    match cli.command.unwrap_or(Command::Run) {
        Command::Run => run_supervised(&cfg, &db).await,
        Command::SetupCode => setup::print_pairing_code(&cfg, &db),
        Command::ImportSession { raw } => setup::import_session(&cfg, &db, raw).await,
        Command::Check => {
            let effective = setup::effective_config(&cfg, &db)?;
            setup::require_ready(&effective)?;
            build_bridge(&effective, &db)?.check().await
        }
        Command::ReconcileNames { dry_run } => {
            let effective = setup::effective_config(&cfg, &db)?;
            setup::require_ready(&effective)?;
            let report = build_bridge(&effective, &db)?.reconcile_names(dry_run).await?;
            println!("{report}");
            Ok(())
        }
    }
}
