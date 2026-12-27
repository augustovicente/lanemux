//! Durable state: SQLite in WAL mode, versioned migrations, off-thread writes.
//!
//! The request hot path never touches SQLite. It reads from the in-memory
//! ledgers in [`crate::state`] and hands write operations to [`Writer`], which
//! owns the connection on its own thread.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};
use tracing::{error, warn};

use crate::clock::month_period;

pub const HEALTH_RETENTION_MS: i64 = 24 * 60 * 60 * 1_000;
pub const REQUEST_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

/// Migrations are applied in order, inside one transaction each, and recorded
/// in `PRAGMA user_version`. Adding a migration means appending to this list;
/// never editing an old entry.
const MIGRATIONS: &[&str] = &[
    // v1 — M2's tables, exactly as DESIGN § Storage describes them.
    r#"
    CREATE TABLE IF NOT EXISTS endpoints (
        provider        TEXT NOT NULL,
        model           TEXT NOT NULL,
        base_url        TEXT,
        context_length  INTEGER,
        price_in        REAL,
        price_out       REAL,
        price_source    TEXT,
        free            INTEGER NOT NULL DEFAULT 0,
        updated_at      INTEGER NOT NULL,
        PRIMARY KEY (provider, model)
    );

    CREATE TABLE IF NOT EXISTS health (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        provider    TEXT NOT NULL,
        model       TEXT NOT NULL,
        at          INTEGER NOT NULL,
        ok          INTEGER NOT NULL,
        status      INTEGER,
        kind        TEXT,
        latency_ms  INTEGER
    );
    CREATE INDEX IF NOT EXISTS health_at ON health(at);
    CREATE INDEX IF NOT EXISTS health_endpoint ON health(provider, model, at);

    CREATE TABLE IF NOT EXISTS quota_windows (
        provider         TEXT NOT NULL,
        kind             TEXT NOT NULL,
        window_start     INTEGER NOT NULL,
        limit_value      INTEGER,
        used             INTEGER NOT NULL,
        confidence       REAL NOT NULL,
        reset_at         INTEGER NOT NULL,
        exhausted_until  INTEGER,
        PRIMARY KEY (provider, kind)
    );

    CREATE TABLE IF NOT EXISTS spend (
        mode           TEXT NOT NULL,
        provider       TEXT NOT NULL,
        period         TEXT NOT NULL,
        usd            REAL NOT NULL,
        estimated_usd  REAL NOT NULL,
        requests       INTEGER NOT NULL,
        updated_at     INTEGER NOT NULL,
        PRIMARY KEY (mode, provider, period)
    );

    CREATE TABLE IF NOT EXISTS model_evidence (
        provider   TEXT NOT NULL,
        model      TEXT NOT NULL,
        version    TEXT NOT NULL,
        probe      TEXT NOT NULL,
        passed     INTEGER NOT NULL,
        at         INTEGER NOT NULL,
        detail     TEXT,
        PRIMARY KEY (provider, model, version, probe)
    );

    CREATE TABLE IF NOT EXISTS requests (
        id                INTEGER PRIMARY KEY AUTOINCREMENT,
        at                INTEGER NOT NULL,
        provider          TEXT NOT NULL,
        model             TEXT NOT NULL,
        mode              TEXT,
        prompt_tokens     INTEGER,
        completion_tokens INTEGER,
        cost_usd          REAL,
        estimated         INTEGER NOT NULL DEFAULT 0,
        latency_ms        INTEGER,
        outcome           TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS requests_at ON requests(at);
    "#,
    // v2 — admission probes distinguish definitive failure from inconclusive.
    r#"
    ALTER TABLE model_evidence ADD COLUMN status TEXT NOT NULL DEFAULT 'passed';
    UPDATE model_evidence SET status = CASE WHEN passed = 1 THEN 'passed' ELSE 'failed' END;
    "#,
    // v3 — remember Retry-After so a 429 sweep resumes when allowed.
    r#"
    ALTER TABLE model_evidence ADD COLUMN retry_at INTEGER;
    "#,
    // v4 — the request log carries the compression outcome, including `off`
    // when the master switch suppressed a request that asked for it.
    r#"
    ALTER TABLE requests ADD COLUMN compression TEXT;
    "#,
    // v5 — the last credential rejection per provider, so `doctor` (a separate
    // process) can show what the gateway already saw.
    r#"
    CREATE TABLE IF NOT EXISTS provider_rejections (
        provider   TEXT PRIMARY KEY,
        at         INTEGER NOT NULL,
        status     INTEGER NOT NULL,
        message    TEXT NOT NULL
    );
    "#,
];

/// One observed request outcome, the raw material of the breaker.
#[derive(Debug, Clone)]
pub struct OutcomeRecord {
    pub provider: String,
    pub model: String,
    pub at: i64,
    pub ok: bool,
    pub status: Option<u16>,
    pub kind: Option<String>,
    pub latency_ms: Option<u64>,
}

/// The last credential rejection a provider returned.
#[derive(Debug, Clone)]
pub struct RejectionRecord {
    pub provider: String,
    pub at: i64,
    pub status: u16,
    pub message: String,
}

/// A persisted quota window.
#[derive(Debug, Clone)]
pub struct QuotaRecord {
    pub provider: String,
    pub kind: String,
    pub window_start: i64,
    pub limit: Option<u64>,
    pub used: u64,
    pub confidence: f64,
    pub reset_at: i64,
    pub exhausted_until: Option<i64>,
}

/// A persisted spend roll-up.
#[derive(Debug, Clone)]
pub struct SpendRecord {
    pub mode: String,
    pub provider: String,
    pub period: String,
    pub usd: f64,
    pub estimated_usd: f64,
    pub requests: u64,
}

/// Per-model spend attribution, derived from request records.
#[derive(Debug, Clone)]
pub struct SpendByModelRecord {
    pub mode: String,
    pub provider: String,
    pub model: String,
    pub usd: f64,
    pub estimated_usd: f64,
    pub requests: u64,
}

/// A catalog snapshot row.
#[derive(Debug, Clone)]
pub struct EndpointRecord {
    pub provider: String,
    pub model: String,
    pub base_url: String,
    pub context_length: Option<u64>,
    pub price_in: Option<f64>,
    pub price_out: Option<f64>,
    pub price_source: Option<String>,
    pub free: bool,
    pub updated_at: i64,
}

/// One admission probe result.
#[derive(Debug, Clone)]
pub struct EvidenceRecord {
    pub provider: String,
    pub model: String,
    pub version: String,
    pub probe: String,
    /// `passed`, `failed` or `inconclusive`.
    pub status: String,
    pub passed: bool,
    pub at: i64,
    pub retry_at: Option<i64>,
    pub detail: Option<String>,
}

/// Request metadata. Never prompts or completions.
#[derive(Debug, Clone)]
pub struct RequestRecord {
    pub at: i64,
    pub provider: String,
    pub model: String,
    pub mode: Option<String>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub estimated: bool,
    pub latency_ms: Option<u64>,
    pub outcome: String,
    /// `compression=caveman before=… after=… saved=…%`, `compression=terse`
    /// or `compression=off`. `None` when the mode did not ask.
    pub compression: Option<String>,
}

/// Work handed to the writer thread.
#[derive(Debug)]
pub enum WriteOp {
    Outcome(OutcomeRecord),
    Quota(QuotaRecord),
    Spend(SpendRecord),
    Endpoints(Vec<EndpointRecord>),
    Request(RequestRecord),
    Evidence(EvidenceRecord),
    Rejection(RejectionRecord),
    Prune(i64),
    Flush(Sender<()>),
    Shutdown,
}

/// The SQLite schema and its statements.
pub struct Database {
    conn: Connection,
}

impl Database {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)?;
        Self::prepare(conn, true)
    }

    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::prepare(conn, false)
    }

    fn prepare(conn: Connection, wal: bool) -> rusqlite::Result<Self> {
        conn.busy_timeout(Duration::from_secs(5))?;
        if wal {
            // WAL is a persistent database property; setting it on every start
            // is idempotent.
            let _ = conn.pragma_update(None, "journal_mode", "WAL");
            let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        }
        let database = Self { conn };
        database.migrate()?;
        Ok(database)
    }

    fn migrate(&self) -> rusqlite::Result<()> {
        let mut version: i64 = self
            .conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))?;
        while version < MIGRATIONS.len() as i64 {
            let index = version as usize;
            let tx = self.conn.unchecked_transaction()?;
            tx.execute_batch(MIGRATIONS[index])?;
            tx.pragma_update(None, "user_version", version + 1)?;
            tx.commit()?;
            version += 1;
        }
        Ok(())
    }

    /// The schema version, exposed for tests and future `doctor`.
    pub fn schema_version(&self) -> rusqlite::Result<i64> {
        self.conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
    }

    fn apply(&self, op: &WriteOp) -> rusqlite::Result<()> {
        match op {
            WriteOp::Outcome(record) => {
                self.conn.execute(
                    "INSERT INTO health (provider, model, at, ok, status, kind, latency_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        record.provider,
                        record.model,
                        record.at,
                        record.ok,
                        record.status,
                        record.kind,
                        record.latency_ms.map(|value| value as i64),
                    ],
                )?;
            }
            WriteOp::Quota(record) => {
                self.conn.execute(
                    "INSERT INTO quota_windows
                        (provider, kind, window_start, limit_value, used, confidence, reset_at,
                         exhausted_until)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(provider, kind) DO UPDATE SET
                        window_start = excluded.window_start,
                        limit_value = excluded.limit_value,
                        used = excluded.used,
                        confidence = excluded.confidence,
                        reset_at = excluded.reset_at,
                        exhausted_until = excluded.exhausted_until",
                    params![
                        record.provider,
                        record.kind,
                        record.window_start,
                        record.limit.map(|value| value as i64),
                        record.used as i64,
                        record.confidence,
                        record.reset_at,
                        record.exhausted_until,
                    ],
                )?;
            }
            WriteOp::Spend(record) => {
                self.conn.execute(
                    "INSERT INTO spend
                        (mode, provider, period, usd, estimated_usd, requests, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(mode, provider, period) DO UPDATE SET
                        usd = spend.usd + excluded.usd,
                        estimated_usd = spend.estimated_usd + excluded.estimated_usd,
                        requests = spend.requests + excluded.requests,
                        updated_at = excluded.updated_at",
                    params![
                        record.mode,
                        record.provider,
                        record.period,
                        record.usd,
                        record.estimated_usd,
                        record.requests as i64,
                        now_for_spend(),
                    ],
                )?;
            }
            WriteOp::Endpoints(records) => {
                let tx = self.conn.unchecked_transaction()?;
                tx.execute("DELETE FROM endpoints", [])?;
                {
                    let mut statement = tx.prepare(
                        "INSERT INTO endpoints
                            (provider, model, base_url, context_length, price_in, price_out,
                             price_source, free, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    )?;
                    for record in records {
                        statement.execute(params![
                            record.provider,
                            record.model,
                            record.base_url,
                            record.context_length.map(|value| value as i64),
                            record.price_in,
                            record.price_out,
                            record.price_source,
                            record.free,
                            record.updated_at,
                        ])?;
                    }
                }
                tx.commit()?;
            }
            WriteOp::Evidence(record) => {
                self.conn.execute(
                    "INSERT INTO model_evidence
                        (provider, model, version, probe, status, passed, at, retry_at, detail)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                     ON CONFLICT(provider, model, version, probe) DO UPDATE SET
                        status = excluded.status,
                        passed = excluded.passed,
                        at = excluded.at,
                        retry_at = excluded.retry_at,
                        detail = excluded.detail",
                    params![
                        record.provider,
                        record.model,
                        record.version,
                        record.probe,
                        record.status,
                        record.passed,
                        record.at,
                        record.retry_at,
                        record.detail,
                    ],
                )?;
            }
            WriteOp::Request(record) => {
                self.conn.execute(
                    "INSERT INTO requests
                        (at, provider, model, mode, prompt_tokens, completion_tokens, cost_usd,
                         estimated, latency_ms, outcome, compression)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        record.at,
                        record.provider,
                        record.model,
                        record.mode,
                        record.prompt_tokens.map(|value| value as i64),
                        record.completion_tokens.map(|value| value as i64),
                        record.cost_usd,
                        record.estimated,
                        record.latency_ms.map(|value| value as i64),
                        record.outcome,
                        record.compression,
                    ],
                )?;
            }
            WriteOp::Prune(now) => self.prune(*now)?,
            WriteOp::Rejection(record) => {
                self.conn.execute(
                    "INSERT INTO provider_rejections (provider, at, status, message)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(provider) DO UPDATE SET
                        at = excluded.at,
                        status = excluded.status,
                        message = excluded.message",
                    params![
                        record.provider,
                        record.at,
                        i64::from(record.status),
                        record.message,
                    ],
                )?;
            }
            WriteOp::Flush(_) | WriteOp::Shutdown => {}
        }
        Ok(())
    }

    /// Drop rows past their retention. Called at startup and by the sync loop.
    pub fn prune(&self, now_ms: i64) -> rusqlite::Result<()> {
        self.conn.execute(
            "DELETE FROM health WHERE at < ?1",
            params![now_ms - HEALTH_RETENTION_MS],
        )?;
        self.conn.execute(
            "DELETE FROM requests WHERE at < ?1",
            params![now_ms - REQUEST_RETENTION_MS],
        )?;
        self.conn.execute(
            "DELETE FROM spend WHERE period < ?1",
            params![month_period(now_ms)],
        )?;
        Ok(())
    }

    /// The last outcomes per endpoint, oldest first, bounded by retention.
    pub fn load_outcomes(&self, now_ms: i64) -> rusqlite::Result<Vec<OutcomeRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT provider, model, at, ok, status, kind, latency_ms
             FROM health WHERE at >= ?1 ORDER BY at ASC, id ASC",
        )?;
        let rows = statement.query_map(params![now_ms - HEALTH_RETENTION_MS], |row| {
            Ok(OutcomeRecord {
                provider: row.get(0)?,
                model: row.get(1)?,
                at: row.get(2)?,
                ok: row.get::<_, i64>(3)? != 0,
                status: row.get::<_, Option<i64>>(4)?.map(|value| value as u16),
                kind: row.get(5)?,
                latency_ms: row.get::<_, Option<i64>>(6)?.map(|value| value as u64),
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn load_quota(&self) -> rusqlite::Result<Vec<QuotaRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT provider, kind, window_start, limit_value, used, confidence, reset_at,
                    exhausted_until
             FROM quota_windows",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(QuotaRecord {
                provider: row.get(0)?,
                kind: row.get(1)?,
                window_start: row.get(2)?,
                limit: row.get::<_, Option<i64>>(3)?.map(|value| value as u64),
                used: row.get::<_, i64>(4)? as u64,
                confidence: row.get(5)?,
                reset_at: row.get(6)?,
                exhausted_until: row.get(7)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    /// Drop one persisted quota window. Used when a config reload no longer
    /// declares that kind; `used` is deliberately not carried anywhere else.
    pub fn delete_quota(&self, provider: &str, kind: &str) -> rusqlite::Result<()> {
        self.conn.execute(
            "DELETE FROM quota_windows WHERE provider = ?1 AND kind = ?2",
            params![provider, kind],
        )?;
        Ok(())
    }

    pub fn load_evidence(&self) -> rusqlite::Result<Vec<EvidenceRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT provider, model, version, probe, status, passed, at, retry_at, detail
             FROM model_evidence",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(EvidenceRecord {
                provider: row.get(0)?,
                model: row.get(1)?,
                version: row.get(2)?,
                probe: row.get(3)?,
                status: row.get(4)?,
                passed: row.get::<_, i64>(5)? != 0,
                at: row.get(6)?,
                retry_at: row.get(7)?,
                detail: row.get(8)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn recent_requests(&self, limit: usize) -> rusqlite::Result<Vec<RequestRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT at, provider, model, mode, prompt_tokens, completion_tokens, cost_usd,
                    estimated, latency_ms, outcome, compression
             FROM requests ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = statement.query_map(params![limit as i64], |row| {
            Ok(RequestRecord {
                at: row.get(0)?,
                provider: row.get(1)?,
                model: row.get(2)?,
                mode: row.get(3)?,
                prompt_tokens: row.get::<_, Option<i64>>(4)?.map(|value| value as u64),
                completion_tokens: row.get::<_, Option<i64>>(5)?.map(|value| value as u64),
                cost_usd: row.get(6)?,
                estimated: row.get::<_, i64>(7)? != 0,
                latency_ms: row.get::<_, Option<i64>>(8)?.map(|value| value as u64),
                outcome: row.get(9)?,
                compression: row.get(10)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn load_rejections(&self) -> rusqlite::Result<Vec<RejectionRecord>> {
        let mut statement = self
            .conn
            .prepare("SELECT provider, at, status, message FROM provider_rejections")?;
        let rows = statement.query_map([], |row| {
            Ok(RejectionRecord {
                provider: row.get(0)?,
                at: row.get(1)?,
                status: row.get::<_, i64>(2)? as u16,
                message: row.get(3)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn load_spend(&self) -> rusqlite::Result<Vec<SpendRecord>> {
        let mut statement = self
            .conn
            .prepare("SELECT mode, provider, period, usd, estimated_usd, requests FROM spend")?;
        let rows = statement.query_map([], |row| {
            Ok(SpendRecord {
                mode: row.get(0)?,
                provider: row.get(1)?,
                period: row.get(2)?,
                usd: row.get(3)?,
                estimated_usd: row.get(4)?,
                requests: row.get::<_, i64>(5)? as u64,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    /// One row per (mode, provider) for the current month, the shape
    /// `lanemux spend` prints.
    pub fn spend_report(&self, period: &str) -> rusqlite::Result<Vec<SpendRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT mode, provider, period, usd, estimated_usd, requests FROM spend
             WHERE period = ?1 ORDER BY mode ASC, provider ASC",
        )?;
        let rows = statement.query_map(params![period], |row| {
            Ok(SpendRecord {
                mode: row.get(0)?,
                provider: row.get(1)?,
                period: row.get(2)?,
                usd: row.get(3)?,
                estimated_usd: row.get(4)?,
                requests: row.get::<_, i64>(5)? as u64,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    /// Per-model spend attribution for a month, derived from request records.
    pub fn spend_by_model_report(&self, period: &str) -> rusqlite::Result<Vec<SpendByModelRecord>> {
        let Some((start, end)) = period_bounds(period) else {
            return Ok(Vec::new());
        };
        let mut statement = self.conn.prepare(
            "SELECT COALESCE(mode, '(none)'), provider, model,
                    COALESCE(SUM(COALESCE(cost_usd, 0.0)), 0.0),
                    COALESCE(SUM(CASE WHEN estimated = 1 THEN COALESCE(cost_usd, 0.0) ELSE 0.0 END), 0.0),
                    COUNT(*)
             FROM requests
             WHERE at >= ?1 AND at < ?2
             GROUP BY COALESCE(mode, '(none)'), provider, model
             ORDER BY mode ASC, provider ASC, model ASC",
        )?;
        let rows = statement.query_map(params![start, end], |row| {
            Ok(SpendByModelRecord {
                mode: row.get(0)?,
                provider: row.get(1)?,
                model: row.get(2)?,
                usd: row.get(3)?,
                estimated_usd: row.get(4)?,
                requests: row.get::<_, i64>(5)? as u64,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    }

    /// Read the spend table without the writer, for the CLI.
    pub fn open_readonly(path: &Path) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        Ok(Self { conn })
    }

    /// Returns the id of the latest row for an endpoint, used by tests.
    pub fn last_outcome(&self) -> rusqlite::Result<Option<(String, String)>> {
        self.conn
            .query_row(
                "SELECT provider, model FROM health ORDER BY id DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
    }
}

fn now_for_spend() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// The handle the hot path holds. `send` is a channel push; the thread owns
/// the connection and applies operations out of band.
pub struct Writer {
    tx: Sender<WriteOp>,
    handle: Option<JoinHandle<()>>,
}

impl Writer {
    pub fn spawn(database: Database) -> Self {
        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("lanemux-store".to_owned())
            .spawn(move || run_writer(database, rx))
            .expect("spawning the store writer thread");
        Self {
            tx,
            handle: Some(handle),
        }
    }

    pub fn send(&self, op: WriteOp) {
        if self.tx.send(op).is_err() {
            warn!("store writer is gone; dropping a write");
        }
    }

    /// Block until every preceding write has been committed. Used at shutdown
    /// and by the restart test.
    pub fn flush(&self) {
        let (ack_tx, ack_rx) = mpsc::channel();
        if self.tx.send(WriteOp::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.recv_timeout(Duration::from_secs(5));
        }
    }

    pub fn flush_ms(&self) -> i64 {
        self.flush();
        now_for_spend()
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = self.tx.send(WriteOp::Shutdown);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_writer(database: Database, rx: Receiver<WriteOp>) {
    while let Ok(op) = rx.recv() {
        let mut pending = vec![op];
        // Drain a burst so one batch is one fsync instead of one per request.
        while pending.len() < 256 {
            match rx.try_recv() {
                Ok(next) => pending.push(next),
                Err(_) => break,
            }
        }

        let mut acks = Vec::new();
        let mut shutdown = false;
        for op in &pending {
            match op {
                WriteOp::Flush(ack) => {
                    let _ = database
                        .conn
                        .execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
                    acks.push(ack);
                }
                WriteOp::Shutdown => shutdown = true,
                _ => {
                    if let Err(error) = database.apply(op) {
                        error!(%error, "store write failed");
                    }
                }
            }
        }
        for ack in acks {
            let _ = ack.send(());
        }
        if shutdown {
            break;
        }
    }
}

/// A summary of what the store holds, for readiness checks and tests.
#[derive(Debug, Clone, Copy)]
pub struct StoreStats {
    pub endpoints: u64,
    pub outcomes: u64,
    pub spend_rows: u64,
}

impl Database {
    pub fn stats(&self) -> rusqlite::Result<StoreStats> {
        let count = |table: &str| -> rusqlite::Result<u64> {
            let sql = format!("SELECT COUNT(*) FROM {table}");
            self.conn
                .query_row(&sql, [], |row| row.get::<_, i64>(0))
                .map(|value| value as u64)
        };
        Ok(StoreStats {
            endpoints: count("endpoints")?,
            outcomes: count("health")?,
            spend_rows: count("spend")?,
        })
    }
}

/// The platform state directory.
pub fn state_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("LANEMUX_STATE_DIR") {
        return PathBuf::from(dir);
    }

    #[cfg(target_os = "macos")]
    {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join("Library")
                .join("Application Support")
                .join("lanemux");
        }
    }

    #[cfg(target_os = "windows")]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("lanemux");
        }
    }

    if let Some(state_home) = std::env::var_os("XDG_STATE_HOME") {
        return PathBuf::from(state_home).join("lanemux");
    }
    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("lanemux");
    }
    PathBuf::from(".lanemux-state")
}

pub fn default_db_path() -> PathBuf {
    state_dir().join("lanemux.db")
}

/// A read-only view of the spend table, used by `lanemux spend`.
/// Read every admission probe without starting the writer.
pub fn load_evidence(path: &Path) -> Result<Vec<EvidenceRecord>, rusqlite::Error> {
    let database = Database::open_readonly(path)?;
    database.load_evidence()
}

/// Append evidence through a short-lived connection. Used by `init` and
/// `admit`, which are one-shot commands rather than a running gateway.
pub fn append_evidence(path: &Path, records: &[EvidenceRecord]) -> anyhow::Result<()> {
    let database = Database::open(path)?;
    for record in records {
        database.apply(&WriteOp::Evidence(record.clone()))?;
    }
    Ok(())
}

pub fn spend_report(path: &Path, period: &str) -> Result<Vec<SpendRecord>, rusqlite::Error> {
    let database = Database::open_readonly(path)?;
    database.spend_report(period)
}

pub fn spend_by_model_report(
    path: &Path,
    period: &str,
) -> Result<Vec<SpendByModelRecord>, rusqlite::Error> {
    let database = Database::open_readonly(path)?;
    database.spend_by_model_report(period)
}

fn period_bounds(period: &str) -> Option<(i64, i64)> {
    let (year_s, month_s) = period.split_once('-')?;
    let year: i32 = year_s.parse().ok()?;
    let month: u32 = month_s.parse().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let start = ymd_to_epoch_ms(year, month, 1)?;
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let end = ymd_to_epoch_ms(next_year, next_month, 1)?;
    Some((start, end))
}

fn ymd_to_epoch_ms(year: i32, month: u32, day: u32) -> Option<i64> {
    // Civil days since Unix epoch (1970-01-01).
    let y = if month <= 2 { year - 1 } else { year } as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let (mp, carry) = if month > 2 {
        (month - 3, 0i64)
    } else {
        (month + 9, 0i64)
    };
    let _ = carry;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe as i64 - 719468;
    Some(days * 86_400_000)
}

/// One display row: name, USD, estimated USD, request count.
pub type SpendRollup = Vec<(String, f64, f64, u64)>;

/// Group spend rows for display: totals per mode and per provider.
pub fn rollup(rows: &[SpendRecord]) -> (SpendRollup, SpendRollup) {
    let mut by_mode: HashMap<String, (f64, f64, u64)> = HashMap::new();
    let mut by_provider: HashMap<String, (f64, f64, u64)> = HashMap::new();
    for row in rows {
        let mode = by_mode.entry(row.mode.clone()).or_default();
        mode.0 += row.usd;
        mode.1 += row.estimated_usd;
        mode.2 += row.requests;
        let provider = by_provider.entry(row.provider.clone()).or_default();
        provider.0 += row.usd;
        provider.1 += row.estimated_usd;
        provider.2 += row.requests;
    }
    let mut modes = by_mode
        .into_iter()
        .map(|(name, (usd, estimated, requests))| (name, usd, estimated, requests))
        .collect::<Vec<_>>();
    modes.sort_by(|left, right| left.0.cmp(&right.0));
    let mut providers = by_provider
        .into_iter()
        .map(|(name, (usd, estimated, requests))| (name, usd, estimated, requests))
        .collect::<Vec<_>>();
    providers.sort_by(|left, right| left.0.cmp(&right.0));
    (modes, providers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::epoch_ms;

    fn temp_path(name: &str) -> PathBuf {
        let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&directory).expect("test tmp dir");
        directory.join(format!("{name}-{}.db", std::process::id()))
    }

    fn cleanup(path: &Path) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    #[test]
    fn migrations_are_idempotent() {
        let path = temp_path("migrations");
        cleanup(&path);
        {
            let database = Database::open(&path).expect("open");
            assert_eq!(
                database.schema_version().expect("version"),
                MIGRATIONS.len() as i64
            );
        }
        {
            let database = Database::open(&path).expect("reopen");
            assert_eq!(
                database.schema_version().expect("version"),
                MIGRATIONS.len() as i64
            );
        }
        cleanup(&path);
    }

    #[test]
    fn writes_survive_a_writer_restart() {
        let path = temp_path("writer-restart");
        cleanup(&path);
        let now = epoch_ms(2026, 12, 7);
        {
            let database = Database::open(&path).expect("open");
            let writer = Writer::spawn(database);
            writer.send(WriteOp::Spend(SpendRecord {
                mode: "low".to_owned(),
                provider: "acme".to_owned(),
                period: "2026-12".to_owned(),
                usd: 0.25,
                estimated_usd: 0.05,
                requests: 3,
            }));
            writer.send(WriteOp::Quota(QuotaRecord {
                provider: "acme".to_owned(),
                kind: "rpm".to_owned(),
                window_start: now,
                limit: Some(20),
                used: 7,
                confidence: 1.0,
                reset_at: now + 60_000,
                exhausted_until: None,
            }));
            writer.flush();
        }
        {
            let database = Database::open(&path).expect("reopen");
            let spend = database.load_spend().expect("spend");
            assert_eq!(spend.len(), 1);
            assert!((spend[0].usd - 0.25).abs() < f64::EPSILON);
            let quota = database.load_quota().expect("quota");
            assert_eq!(quota[0].used, 7);
        }
        cleanup(&path);
    }

    #[test]
    fn retention_prunes_old_rows() {
        let database = Database::open_in_memory().expect("memory");
        let now = epoch_ms(2026, 12, 7);
        database
            .apply(&WriteOp::Outcome(OutcomeRecord {
                provider: "a".to_owned(),
                model: "m".to_owned(),
                at: now - HEALTH_RETENTION_MS - 1,
                ok: true,
                status: Some(200),
                kind: None,
                latency_ms: None,
            }))
            .expect("old outcome");
        database
            .apply(&WriteOp::Outcome(OutcomeRecord {
                provider: "a".to_owned(),
                model: "m".to_owned(),
                at: now,
                ok: true,
                status: Some(200),
                kind: None,
                latency_ms: None,
            }))
            .expect("fresh outcome");
        database.prune(now).expect("prune");
        assert_eq!(database.load_outcomes(now).expect("outcomes").len(), 1);
    }

    #[test]
    fn spend_rollup_sums_modes_and_providers() {
        let rows = vec![
            SpendRecord {
                mode: "low".to_owned(),
                provider: "a".to_owned(),
                period: "2026-12".to_owned(),
                usd: 0.5,
                estimated_usd: 0.1,
                requests: 2,
            },
            SpendRecord {
                mode: "low".to_owned(),
                provider: "b".to_owned(),
                period: "2026-12".to_owned(),
                usd: 0.25,
                estimated_usd: 0.0,
                requests: 1,
            },
            SpendRecord {
                mode: "free".to_owned(),
                provider: "a".to_owned(),
                period: "2026-12".to_owned(),
                usd: 0.0,
                estimated_usd: 0.0,
                requests: 9,
            },
        ];
        let (modes, providers) = rollup(&rows);
        assert_eq!(modes[0], ("free".to_owned(), 0.0, 0.0, 9));
        assert_eq!(modes[1], ("low".to_owned(), 0.75, 0.1, 3));
        assert_eq!(providers[0], ("a".to_owned(), 0.5, 0.1, 11));
        assert_eq!(providers[1], ("b".to_owned(), 0.25, 0.0, 1));
    }

    #[test]
    fn spend_by_model_groups_requests_by_mode_provider_and_model() {
        let database = Database::open_in_memory().expect("db");
        let at = epoch_ms(2026, 12, 15); // mid Dec 2026
        for (mode, provider, model, cost, estimated) in [
            ("free", "openrouter", "google/gemma-3-27b:free", 0.0, false),
            ("free", "openrouter", "google/gemma-3-27b:free", 0.0, false),
            ("free", "openrouter", "meta/llama-3.1:free", 0.0, false),
            ("low", "groq", "llama-3.3-70b", 0.02, true),
        ] {
            database
                .apply(&WriteOp::Request(RequestRecord {
                    at,
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    mode: Some(mode.to_owned()),
                    prompt_tokens: Some(10),
                    completion_tokens: Some(20),
                    cost_usd: Some(cost),
                    estimated,
                    latency_ms: Some(100),
                    outcome: "ok".to_owned(),
                    compression: None,
                }))
                .expect("request");
        }

        let rows = database.spend_by_model_report("2026-12").expect("report");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].mode, "free");
        assert_eq!(rows[0].provider, "openrouter");
        assert_eq!(rows[0].model, "google/gemma-3-27b:free");
        assert_eq!(rows[0].requests, 2);
        assert!((rows[0].usd - 0.0).abs() < 1e-9);

        assert_eq!(rows[1].model, "meta/llama-3.1:free");
        assert_eq!(rows[1].requests, 1);

        assert_eq!(rows[2].mode, "low");
        assert_eq!(rows[2].provider, "groq");
        assert_eq!(rows[2].model, "llama-3.3-70b");
        assert_eq!(rows[2].requests, 1);
        assert!((rows[2].usd - 0.02).abs() < 1e-9);
        assert!((rows[2].estimated_usd - 0.02).abs() < 1e-9);

        // Different period returns nothing.
        let empty = database
            .spend_by_model_report("2026-11")
            .expect("empty period");
        assert!(empty.is_empty());
    }
}
