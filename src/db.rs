use std::{
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

#[derive(Debug, Clone)]
pub struct Db {
    path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct RoomMap {
    pub matrix_room_id: String,
    pub telegram_thread_id: i64,
    pub title: String,
    pub status: String,
}

#[derive(Debug, Clone)]
pub struct StoredMatrixSession {
    pub access_token: String,
    pub user_id: String,
    pub expires_at_ms: Option<i64>,
}

struct MessageMapInsert<'a> {
    event_id: &'a str,
    room_id: &'a str,
    thread_id: i64,
    message_id: i64,
    direction: &'a str,
    message_kind: &'a str,
    part_index: i64,
}

#[derive(Debug, Clone)]
pub struct TelegramDelivery {
    pub message_id: i64,
    pub direction: String,
    pub message_kind: String,
    pub part_index: i64,
}

#[derive(Debug, Clone)]
pub struct MessageSnapshot {
    pub rendered_text: Option<String>,
    pub media_file_id: Option<String>,
    pub media_type: Option<String>,
}

impl Db {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("cannot create {}", parent.display()))?;
        }
        let db = Self { path };
        db.init()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&db.path, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("cannot chmod 0600 {}", db.path.display()))?;
        }
        Ok(db)
    }

    fn connect(&self) -> Result<Connection> {
        let conn = Connection::open(&self.path)
            .with_context(|| format!("cannot open sqlite {}", self.path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }

    fn init(&self) -> Result<()> {
        let conn = self.connect()?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS meta (
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS rooms (
              matrix_room_id TEXT PRIMARY KEY,
              telegram_thread_id INTEGER NOT NULL UNIQUE,
              title TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'joined',
              updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS seen_matrix_events (
              event_id TEXT PRIMARY KEY,
              matrix_room_id TEXT NOT NULL,
              created_at INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_seen_matrix_room
              ON seen_matrix_events(matrix_room_id, created_at);

            CREATE TABLE IF NOT EXISTS matrix_auth (
              singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
              access_token TEXT NOT NULL,
              user_id TEXT NOT NULL,
              expires_at_ms INTEGER,
              updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS pending_read_receipts (
              matrix_room_id TEXT PRIMARY KEY,
              event_id TEXT NOT NULL,
              updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS archived_topics (
              telegram_thread_id INTEGER PRIMARY KEY,
              title TEXT NOT NULL,
              archived_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS profile_intro_messages (
              telegram_thread_id INTEGER PRIMARY KEY,
              telegram_message_id INTEGER NOT NULL,
              message_kind TEXT NOT NULL,
              intro_text TEXT NOT NULL,
              updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS room_settings (
              matrix_room_id TEXT PRIMARY KEY,
              allow_delete INTEGER NOT NULL DEFAULT 1,
              updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS message_snapshots (
              matrix_event_id TEXT NOT NULL,
              telegram_thread_id INTEGER NOT NULL,
              telegram_message_id INTEGER NOT NULL,
              rendered_text TEXT,
              media_file_id TEXT,
              media_type TEXT,
              created_at INTEGER NOT NULL,
              PRIMARY KEY(matrix_event_id, telegram_thread_id, telegram_message_id)
            );

            CREATE TABLE IF NOT EXISTS matrix_reply_edges (
              matrix_room_id TEXT NOT NULL,
              child_event_id TEXT NOT NULL,
              parent_event_id TEXT NOT NULL,
              created_at INTEGER NOT NULL,
              PRIMARY KEY(matrix_room_id, child_event_id)
            );

            CREATE INDEX IF NOT EXISTS idx_matrix_reply_edges_parent
              ON matrix_reply_edges(matrix_room_id, parent_event_id);

            CREATE TABLE IF NOT EXISTS message_map (
              matrix_event_id TEXT NOT NULL,
              matrix_room_id TEXT NOT NULL,
              telegram_thread_id INTEGER NOT NULL,
              telegram_message_id INTEGER NOT NULL,
              direction TEXT NOT NULL,
              message_kind TEXT NOT NULL DEFAULT 'text',
              part_index INTEGER NOT NULL DEFAULT 0,
              created_at INTEGER NOT NULL,
              PRIMARY KEY(matrix_event_id, telegram_thread_id, telegram_message_id),
              UNIQUE(telegram_thread_id, telegram_message_id)
            );

            CREATE INDEX IF NOT EXISTS idx_message_map_matrix
              ON message_map(matrix_event_id, telegram_thread_id);

            CREATE INDEX IF NOT EXISTS idx_message_map_room
              ON message_map(matrix_room_id, created_at);
            "#,
        )?;
        Ok(())
    }

    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
                row.get(0)
            })
            .optional()?)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO meta(key, value) VALUES(?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // Pairing is single-use even if multiple polling/CLI processes race.
    pub fn issue_setup_code(&self, code: &str, expires_at: i64) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let paired: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM meta WHERE key = 'setup_operator_id')",
            [], |row| row.get(0),
        )?;
        anyhow::ensure!(!paired, "operator already paired");
        tx.execute(
            "INSERT INTO meta(key,value) VALUES('setup_pairing',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            [format!("{expires_at}:{code}")],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn claim_setup_operator(&self, code: &str, operator_id: i64, now: i64) -> Result<bool> {
        if operator_id <= 0 {
            return Ok(false);
        }
        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let paired: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM meta WHERE key = 'setup_operator_id')",
            [], |row| row.get(0),
        )?;
        let pending: Option<String> = tx.query_row(
            "SELECT value FROM meta WHERE key = 'setup_pairing'",
            [], |row| row.get(0),
        ).optional()?;
        let valid = !paired && pending.as_deref().and_then(|value| value.split_once(':'))
            .is_some_and(|(expiry, secret)| {
                expiry.parse::<i64>().is_ok_and(|deadline| deadline >= now)
                    && secret == code
            });
        if !valid {
            return Ok(false);
        }
        tx.execute("INSERT INTO meta(key,value) VALUES('setup_operator_id',?1)", [operator_id.to_string()])?;
        tx.execute("DELETE FROM meta WHERE key = 'setup_pairing'", [])?;
        tx.commit()?;
        Ok(true)
    }

    pub fn auth_alert_active(&self) -> Result<bool> {
        Ok(self.get_meta("auth_alert_active")?.as_deref() == Some("1"))
    }

    pub fn set_auth_alert_active(&self, active: bool) -> Result<()> {
        self.set_meta("auth_alert_active", if active { "1" } else { "0" })
    }

    pub fn record_archived_topic(&self, thread_id: i64, title: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO archived_topics(telegram_thread_id, title, archived_at) VALUES(?1, ?2, ?3) ON CONFLICT(telegram_thread_id) DO UPDATE SET title = excluded.title, archived_at = excluded.archived_at",
            params![thread_id, title, now_unix()],
        )?;
        Ok(())
    }

    pub fn archived_topics(&self) -> Result<Vec<(i64, String)>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT telegram_thread_id, title FROM archived_topics ORDER BY archived_at, telegram_thread_id",
        )?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn remove_archived_topic(&self, thread_id: i64) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "DELETE FROM archived_topics WHERE telegram_thread_id = ?1",
            [thread_id],
        )?;
        Ok(())
    }

    pub fn load_matrix_session(&self) -> Result<Option<StoredMatrixSession>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                "SELECT access_token, user_id, expires_at_ms FROM matrix_auth WHERE singleton = 1",
                [],
                |row| {
                    Ok(StoredMatrixSession {
                        access_token: row.get(0)?,
                        user_id: row.get(1)?,
                        expires_at_ms: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn bind_imported_reddit_account(&self, user_id: &str) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let known: Option<String> = tx.query_row(
            "SELECT value FROM meta WHERE key='reddit_account_id'", [], |row| row.get(0)
        ).optional()?;
        let stored: Option<String> = tx.query_row(
            "SELECT user_id FROM matrix_auth WHERE singleton=1", [], |row| row.get(0)
        ).optional()?;
        for identity in [known.as_deref(), stored.as_deref()].into_iter().flatten() {
            anyhow::ensure!(identity == user_id, "Reddit account differs from the existing database; import rejected");
        }
        if known.is_none() && stored.is_none() {
            let has_rooms: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM rooms)", [], |row| row.get(0))?;
            anyhow::ensure!(!has_rooms, "existing database has chat mappings but no verifiable Reddit account identity; use the existing configuration or a separate database");
        }
        tx.execute("INSERT OR IGNORE INTO meta(key,value) VALUES('reddit_account_id',?1)", [user_id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn save_matrix_session(&self, session: &StoredMatrixSession) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bound: Option<String> = tx.query_row(
            "SELECT value FROM meta WHERE key='reddit_account_id'", [], |row| row.get(0)
        ).optional()?;
        anyhow::ensure!(bound.as_deref().is_none_or(|id| id == session.user_id),
            "Reddit account differs from the account bound to this database; use a separate database");
        tx.execute(
            "INSERT OR IGNORE INTO meta(key,value) VALUES('reddit_account_id',?1)",
            [&session.user_id],
        )?;
        tx.execute(
            r#"INSERT INTO matrix_auth(singleton, access_token, user_id, expires_at_ms, updated_at)
               VALUES(1, ?1, ?2, ?3, ?4)
               ON CONFLICT(singleton) DO UPDATE SET
                 access_token = excluded.access_token,
                 user_id = excluded.user_id,
                 expires_at_ms = excluded.expires_at_ms,
                 updated_at = excluded.updated_at"#,
            params![
                &session.access_token,
                &session.user_id,
                session.expires_at_ms,
                now_unix()
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn clear_matrix_session(&self) -> Result<()> {
        let conn = self.connect()?;
        conn.execute("DELETE FROM matrix_auth WHERE singleton = 1", [])?;
        Ok(())
    }

    pub fn room_by_matrix(&self, room_id: &str) -> Result<Option<RoomMap>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                "SELECT matrix_room_id, telegram_thread_id, title, status FROM rooms WHERE matrix_room_id = ?1",
                [room_id],
                room_from_row,
            )
            .optional()?)
    }

    pub fn room_by_thread(&self, thread_id: i64) -> Result<Option<RoomMap>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                "SELECT matrix_room_id, telegram_thread_id, title, status FROM rooms WHERE telegram_thread_id = ?1",
                [thread_id],
                room_from_row,
            )
            .optional()?)
    }

    pub fn rooms(&self) -> Result<Vec<RoomMap>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT matrix_room_id, telegram_thread_id, title, status FROM rooms ORDER BY telegram_thread_id",
        )?;
        let rows = stmt.query_map([], room_from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn upsert_room(
        &self,
        room_id: &str,
        thread_id: i64,
        title: &str,
        status: &str,
    ) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO rooms(matrix_room_id, telegram_thread_id, title, status, updated_at)
               VALUES(?1, ?2, ?3, ?4, ?5)
               ON CONFLICT(matrix_room_id) DO UPDATE SET
                 telegram_thread_id = excluded.telegram_thread_id,
                 title = excluded.title,
                 status = excluded.status,
                 updated_at = excluded.updated_at"#,
            params![room_id, thread_id, title, status, now_unix()],
        )?;
        Ok(())
    }

    pub fn set_room_status(&self, room_id: &str, status: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "UPDATE rooms SET status = ?2, updated_at = ?3 WHERE matrix_room_id = ?1",
            params![room_id, status, now_unix()],
        )?;
        Ok(())
    }

    pub fn set_room_title(&self, room_id: &str, title: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "UPDATE rooms SET title = ?2, updated_at = ?3 WHERE matrix_room_id = ?1",
            params![room_id, title, now_unix()],
        )?;
        Ok(())
    }

    pub fn profile_intro_message(&self, thread_id: i64) -> Result<Option<(i64, String, String)>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                "SELECT telegram_message_id, message_kind, intro_text FROM profile_intro_messages WHERE telegram_thread_id = ?1",
                [thread_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?)
    }

    pub fn set_profile_intro_message(
        &self,
        thread_id: i64,
        message_id: i64,
        message_kind: &str,
        intro_text: &str,
    ) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO profile_intro_messages(
                 telegram_thread_id, telegram_message_id, message_kind, intro_text, updated_at
               )
               VALUES(?1, ?2, ?3, ?4, ?5)
               ON CONFLICT(telegram_thread_id) DO UPDATE SET
                 telegram_message_id = excluded.telegram_message_id,
                 message_kind = excluded.message_kind,
                 intro_text = excluded.intro_text,
                 updated_at = excluded.updated_at"#,
            params![thread_id, message_id, message_kind, intro_text, now_unix()],
        )?;
        Ok(())
    }

    pub fn allow_delete(&self, room_id: &str) -> Result<bool> {
        let conn = self.connect()?;
        let value: Option<i64> = conn
            .query_row(
                "SELECT allow_delete FROM room_settings WHERE matrix_room_id = ?1",
                [room_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value.unwrap_or(1) != 0)
    }

    pub fn set_allow_delete(&self, room_id: &str, allow_delete: bool) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO room_settings(matrix_room_id, allow_delete, updated_at)
               VALUES(?1, ?2, ?3)
               ON CONFLICT(matrix_room_id) DO UPDATE SET
                 allow_delete = excluded.allow_delete,
                 updated_at = excluded.updated_at"#,
            params![room_id, i64::from(allow_delete), now_unix()],
        )?;
        Ok(())
    }

    pub fn save_message_snapshot(
        &self,
        event_id: &str,
        thread_id: i64,
        message_id: i64,
        rendered_text: Option<&str>,
        media_file_id: Option<&str>,
        media_type: Option<&str>,
    ) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO message_snapshots(
                 matrix_event_id, telegram_thread_id, telegram_message_id,
                 rendered_text, media_file_id, media_type, created_at
               )
               VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
               ON CONFLICT(matrix_event_id, telegram_thread_id, telegram_message_id) DO UPDATE SET
                 rendered_text = excluded.rendered_text,
                 media_file_id = excluded.media_file_id,
                 media_type = excluded.media_type,
                 created_at = excluded.created_at"#,
            params![
                event_id,
                thread_id,
                message_id,
                rendered_text,
                media_file_id,
                media_type,
                now_unix()
            ],
        )?;
        Ok(())
    }

    pub fn message_snapshot(
        &self,
        event_id: &str,
        thread_id: i64,
        message_id: i64,
    ) -> Result<Option<MessageSnapshot>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                r#"SELECT rendered_text, media_file_id, media_type
                   FROM message_snapshots
                   WHERE matrix_event_id = ?1
                     AND telegram_thread_id = ?2
                     AND telegram_message_id = ?3"#,
                params![event_id, thread_id, message_id],
                |row| {
                    Ok(MessageSnapshot {
                        rendered_text: row.get(0)?,
                        media_file_id: row.get(1)?,
                        media_type: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn record_matrix_reply(
        &self,
        room_id: &str,
        child_event_id: &str,
        parent_event_id: &str,
    ) -> Result<()> {
        if child_event_id.is_empty()
            || parent_event_id.is_empty()
            || child_event_id == parent_event_id
        {
            return Ok(());
        }
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO matrix_reply_edges(
                 matrix_room_id, child_event_id, parent_event_id, created_at
               )
               VALUES(?1, ?2, ?3, ?4)
               ON CONFLICT(matrix_room_id, child_event_id) DO UPDATE SET
                 parent_event_id = excluded.parent_event_id,
                 created_at = excluded.created_at"#,
            params![room_id, child_event_id, parent_event_id, now_unix()],
        )?;
        Ok(())
    }

    pub fn matrix_reply_subtree(&self, room_id: &str, root_event_id: &str) -> Result<Vec<String>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            r#"WITH RECURSIVE subtree(event_id) AS (
                 SELECT ?2
                 UNION
                 SELECT e.child_event_id
                 FROM matrix_reply_edges e
                 JOIN subtree s ON e.parent_event_id = s.event_id
                 WHERE e.matrix_room_id = ?1
               )
               SELECT event_id
               FROM subtree
               ORDER BY CASE WHEN event_id = ?2 THEN 0 ELSE 1 END, event_id"#,
        )?;
        let rows = stmt.query_map(params![room_id, root_event_id], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<String>>>()?)
    }

    pub fn matrix_event_seen(&self, event_id: &str) -> Result<bool> {
        let conn = self.connect()?;
        let found: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM seen_matrix_events WHERE event_id = ?1",
                [event_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    pub fn mark_matrix_event_seen(&self, event_id: &str, room_id: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "INSERT OR IGNORE INTO seen_matrix_events(event_id, matrix_room_id, created_at) VALUES(?1, ?2, ?3)",
            params![event_id, room_id, now_unix()],
        )?;
        Ok(())
    }

    pub fn record_matrix_delivery_kind(
        &self,
        room_id: &str,
        event_id: &str,
        thread_id: i64,
        telegram_message_ids: &[i64],
        message_kind: &str,
    ) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO seen_matrix_events(event_id, matrix_room_id, created_at) VALUES(?1, ?2, ?3)",
            params![event_id, room_id, now_unix()],
        )?;
        for (part_index, message_id) in telegram_message_ids.iter().enumerate() {
            insert_message_map(
                &tx,
                MessageMapInsert {
                    event_id,
                    room_id,
                    thread_id,
                    message_id: *message_id,
                    direction: "matrix_to_telegram",
                    message_kind,
                    part_index: part_index as i64,
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn record_telegram_delivery(
        &self,
        room_id: &str,
        event_id: &str,
        thread_id: i64,
        telegram_message_id: i64,
    ) -> Result<()> {
        self.record_telegram_delivery_kind(
            room_id,
            event_id,
            thread_id,
            telegram_message_id,
            "text",
        )
    }

    pub fn record_telegram_delivery_kind(
        &self,
        room_id: &str,
        event_id: &str,
        thread_id: i64,
        telegram_message_id: i64,
        message_kind: &str,
    ) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO seen_matrix_events(event_id, matrix_room_id, created_at) VALUES(?1, ?2, ?3)",
            params![event_id, room_id, now_unix()],
        )?;
        insert_message_map(
            &tx,
            MessageMapInsert {
                event_id,
                room_id,
                thread_id,
                message_id: telegram_message_id,
                direction: "telegram_to_matrix",
                message_kind,
                part_index: 0,
            },
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn telegram_message_for_matrix(
        &self,
        matrix_event_id: &str,
        thread_id: i64,
    ) -> Result<Option<i64>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                r#"SELECT telegram_message_id
                   FROM message_map
                   WHERE matrix_event_id = ?1 AND telegram_thread_id = ?2
                   ORDER BY telegram_message_id DESC
                   LIMIT 1"#,
                params![matrix_event_id, thread_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn telegram_deliveries_for_matrix(
        &self,
        matrix_event_id: &str,
        thread_id: i64,
    ) -> Result<Vec<TelegramDelivery>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            r#"SELECT telegram_message_id, direction, message_kind, part_index
               FROM message_map
               WHERE matrix_event_id = ?1 AND telegram_thread_id = ?2
               ORDER BY part_index, telegram_message_id"#,
        )?;
        let rows = stmt.query_map(params![matrix_event_id, thread_id], |row| {
            Ok(TelegramDelivery {
                message_id: row.get(0)?,
                direction: row.get(1)?,
                message_kind: row.get(2)?,
                part_index: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn matrix_event_for_telegram(
        &self,
        thread_id: i64,
        telegram_message_id: i64,
    ) -> Result<Option<String>> {
        let conn = self.connect()?;
        Ok(conn
            .query_row(
                r#"SELECT matrix_event_id
                   FROM message_map
                   WHERE telegram_thread_id = ?1 AND telegram_message_id = ?2
                   LIMIT 1"#,
                params![thread_id, telegram_message_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn replace_room_mapping_and_record_deliveries(
        &self,
        room_id: &str,
        thread_id: i64,
        title: &str,
        status: &str,
        deliveries: &[(String, i64, i64, String)],
    ) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            r#"INSERT INTO rooms(matrix_room_id, telegram_thread_id, title, status, updated_at)
               VALUES(?1, ?2, ?3, ?4, ?5)
               ON CONFLICT(matrix_room_id) DO UPDATE SET
                 telegram_thread_id = excluded.telegram_thread_id,
                 title = excluded.title,
                 status = excluded.status,
                 updated_at = excluded.updated_at"#,
            params![room_id, thread_id, title, status, now_unix()],
        )?;
        for (event_id, message_id, part_index, message_kind) in deliveries {
            tx.execute(
                "INSERT OR IGNORE INTO seen_matrix_events(event_id, matrix_room_id, created_at) VALUES(?1, ?2, ?3)",
                params![event_id, room_id, now_unix()],
            )?;
            insert_message_map(
                &tx,
                MessageMapInsert {
                    event_id,
                    room_id,
                    thread_id,
                    message_id: *message_id,
                    direction: "matrix_to_telegram",
                    message_kind,
                    part_index: *part_index,
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn queue_read_receipt(&self, room_id: &str, event_id: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            r#"INSERT INTO pending_read_receipts(matrix_room_id, event_id, updated_at)
               VALUES(?1, ?2, ?3)
               ON CONFLICT(matrix_room_id) DO UPDATE SET
                 event_id = excluded.event_id,
                 updated_at = excluded.updated_at"#,
            params![room_id, event_id, now_unix()],
        )?;
        Ok(())
    }

    pub fn pending_read_receipts(&self) -> Result<Vec<(String, String)>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT matrix_room_id, event_id FROM pending_read_receipts ORDER BY updated_at",
        )?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn clear_read_receipt(&self, room_id: &str, event_id: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "DELETE FROM pending_read_receipts WHERE matrix_room_id = ?1 AND event_id = ?2",
            params![room_id, event_id],
        )?;
        Ok(())
    }

    pub fn prune_seen_events(&self, older_than_secs: i64) -> Result<usize> {
        let conn = self.connect()?;
        let cutoff = now_unix().saturating_sub(older_than_secs);
        Ok(conn.execute(
            "DELETE FROM seen_matrix_events WHERE created_at < ?1",
            [cutoff],
        )?)
    }
}

fn insert_message_map(tx: &rusqlite::Transaction<'_>, entry: MessageMapInsert<'_>) -> Result<()> {
    tx.execute(
        r#"INSERT INTO message_map(
             matrix_event_id, matrix_room_id, telegram_thread_id,
             telegram_message_id, direction, message_kind, part_index, created_at
           )
           VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
           ON CONFLICT(telegram_thread_id, telegram_message_id) DO UPDATE SET
             matrix_event_id = excluded.matrix_event_id,
             matrix_room_id = excluded.matrix_room_id,
             direction = excluded.direction,
             message_kind = excluded.message_kind,
             part_index = excluded.part_index,
             created_at = excluded.created_at"#,
        params![
            entry.event_id,
            entry.room_id,
            entry.thread_id,
            entry.message_id,
            entry.direction,
            entry.message_kind,
            entry.part_index,
            now_unix()
        ],
    )?;
    Ok(())
}

fn room_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RoomMap> {
    Ok(RoomMap {
        matrix_room_id: row.get(0)?,
        telegram_thread_id: row.get(1)?,
        title: row.get(2)?,
        status: row.get(3)?,
    })
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
