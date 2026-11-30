use crate::model::{
    Completion, Definition, Schedule, State, Tag, first_delivery, now, occurrence_id, tags_valid,
    unix_millis, unix_seconds,
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Database(Arc<Mutex<Connection>>);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS groups (name TEXT PRIMARY KEY, arn TEXT NOT NULL UNIQUE, created INTEGER NOT NULL, tags TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS deleting_groups (name TEXT PRIMARY KEY, requested INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS deleting_groups_due ON deleting_groups(requested,name);
CREATE TABLE IF NOT EXISTS schedules (
    group_name TEXT NOT NULL, name TEXT NOT NULL, schedule TEXT NOT NULL, revision TEXT NOT NULL, next_at INTEGER,
    PRIMARY KEY(group_name,name)
);
CREATE INDEX IF NOT EXISTS schedules_revision ON schedules(revision);
CREATE INDEX IF NOT EXISTS schedules_name ON schedules(name,group_name);
CREATE INDEX IF NOT EXISTS schedules_due ON schedules(next_at,group_name,name) WHERE next_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY, arn TEXT NOT NULL, revision TEXT NOT NULL, scheduled INTEGER NOT NULL, available INTEGER NOT NULL,
    target TEXT NOT NULL, phase INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    phase_attempts INTEGER NOT NULL DEFAULT 0, lease INTEGER NOT NULL DEFAULT 0, dlq_deadline INTEGER,
    outcome TEXT, finished INTEGER, error TEXT, message_id TEXT, target_error TEXT, retry_condition TEXT
);
CREATE INDEX IF NOT EXISTS runs_due ON runs(available,id) WHERE outcome IS NULL;
CREATE INDEX IF NOT EXISTS runs_revision ON runs(revision) WHERE outcome IS NULL;
CREATE INDEX IF NOT EXISTS runs_revision_scheduled ON runs(revision,scheduled);
CREATE INDEX IF NOT EXISTS runs_order ON runs(scheduled DESC,id DESC);
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT NOT NULL, number INTEGER NOT NULL, phase INTEGER NOT NULL, started INTEGER NOT NULL,
    finished INTEGER, outcome TEXT NOT NULL, error TEXT, PRIMARY KEY(id,number)
);
CREATE TABLE IF NOT EXISTS tokens (
    access TEXT NOT NULL, operation TEXT NOT NULL, token TEXT NOT NULL, fingerprint TEXT NOT NULL,
    expires INTEGER NOT NULL, answer TEXT NOT NULL, PRIMARY KEY(access,operation,token)
);
CREATE INDEX IF NOT EXISTS tokens_expiry ON tokens(expires);
";

const APP_TABLES: &[&str] = &[
    "groups",
    "schedules",
    "runs",
    "attempts",
    "tokens",
    "deleting_groups",
];

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_schema(path, SCHEMA)
    }

    pub fn open_with_schema(path: &Path, schema: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA busy_timeout=5000;")?;
        conn.execute_batch(schema)?;
        Ok(Self(Arc::new(Mutex::new(conn))))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            f(&mut db
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner))
        })
        .await?
    }

    pub fn seed_default(&self, arn: &str) -> Result<()> {
        self.0.lock().unwrap().execute(
            "INSERT OR IGNORE INTO groups VALUES('default',?1,0,'[]')",
            [arn],
        )?;
        Ok(())
    }

    pub fn backup(&self, output: &Path) -> Result<()> {
        // VACUUM INTO takes a consistent read transaction, including committed WAL state.
        // Build the backup under a temporary name, sync it, then publish it without overwriting.
        let tmp = output.with_extension(format!("partial-{}", Uuid::new_v4()));
        let result = (|| {
            let source = self.0.lock().unwrap();
            source.execute(
                "VACUUM INTO ?1",
                [tmp.to_str().context("invalid output path")?],
            )?;
            let backup = Connection::open(&tmp)?;
            backup.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA secure_delete=ON; DELETE FROM raft_log; DELETE FROM raft_meta; VACUUM;")?;
            drop(backup);
            std::fs::File::open(&tmp)?.sync_all()?;
            std::fs::hard_link(&tmp, output)?;
            sync_parent(output)
        })();
        if tmp.exists() {
            std::fs::remove_file(&tmp)?;
        }
        result
    }

    pub fn restore(&self, input: &Path) -> Result<()> {
        ensure!(input.is_file(), "backup file does not exist");
        let mut db = self.0.lock().unwrap();
        let backup = format!(
            "file:{}?mode=ro",
            percent_encoding::utf8_percent_encode(
                input
                    .canonicalize()?
                    .to_str()
                    .context("invalid input path")?,
                percent_encoding::NON_ALPHANUMERIC
            )
        );
        db.execute("ATTACH DATABASE ?1 AS source", [&backup])?;
        let restored = (|| {
            let tx = db.transaction()?;
            for table in APP_TABLES {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for table in ["raft_log", "raft_meta"] {
                let existing: u64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                ensure!(existing == 0, "restore requires a new data directory");
            }
            for table in APP_TABLES {
                if *table == "deleting_groups"
                    && !tx.query_row("SELECT EXISTS(SELECT 1 FROM source.sqlite_master WHERE type='table' AND name=?1)", [table], |r| r.get::<_,bool>(0))? {
                    continue;
                }
                tx.execute(
                    &format!("INSERT INTO {table} SELECT * FROM source.{table}"),
                    [],
                )?;
            }
            tx.commit()?;
            Ok(())
        })();
        db.execute_batch("DETACH DATABASE source")?;
        restored
    }
}

fn sync_parent(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Answer {
    pub status: u16,
    pub body: Value,
}

impl Answer {
    pub fn ok(body: Value) -> Self {
        Self { status: 200, body }
    }
    pub fn error(status: u16, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({"__type":code,"Message":message.into()}),
        }
    }
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::error(400, "ValidationException", msg)
    }
    pub fn missing() -> Self {
        Self::error(404, "ResourceNotFoundException", "Resource does not exist")
    }
    pub fn missing_group(name: &str) -> Self {
        Self::error(
            404,
            "ResourceNotFoundException",
            format!("Schedule group {name} does not exist."),
        )
    }
    pub fn missing_schedule(name: &str) -> Self {
        Self::error(
            404,
            "ResourceNotFoundException",
            format!("Schedule {name} does not exist."),
        )
    }
    pub fn conflict(msg: impl Into<String>) -> Self {
        Self::error(409, "ConflictException", msg)
    }
    pub fn unavailable() -> Self {
        Self::error(
            503,
            "ServiceUnavailableException",
            "Scheduler leader or durable quorum is unavailable",
        )
    }
}

#[derive(Deserialize, Serialize)]
pub struct Idempotency {
    pub access: String,
    pub operation: String,
    pub token: String,
    pub fingerprint: String,
}

#[derive(Deserialize, Serialize)]
pub enum Mutation {
    PutSchedule {
        schedule: Box<Schedule>,
        update: bool,
    },
    DeleteSchedule {
        group: String,
        name: String,
    },
    PutGroup {
        name: String,
        arn: String,
        tags: Vec<Tag>,
    },
    DeleteGroup {
        name: String,
    },
    Tags {
        arn: String,
        put: Vec<Tag>,
        remove: Vec<String>,
    },
}

#[derive(Deserialize, Serialize)]
pub enum Command {
    Manage {
        mutation: Mutation,
        token: Option<Idempotency>,
        time: i64,
        #[serde(default)]
        aws_lifecycle: bool,
    },
    Claim {
        time: i64,
        limit: usize,
    },
    Complete {
        outcome: CompletionReport,
    },
}

impl std::fmt::Debug for Command {
    fn fmt(&self, data: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        data.write_str(match self {
            Self::Manage { .. } => "Manage",
            Self::Claim { .. } => "Claim",
            Self::Complete { .. } => "Complete",
        })
    }
}

#[derive(Deserialize, Serialize)]
pub struct Work {
    pub id: String,
    pub arn: String,
    pub scheduled: i64,
    pub target: crate::model::Target,
    pub attempt: u32,
    pub phase_attempt: u32,
    pub dead_letter: bool,
    pub target_error: Option<String>,
    pub retry_condition: Option<String>,
    pub deadline: i64,
}

#[derive(Deserialize, Serialize)]
pub struct CompletionReport {
    pub id: String,
    pub attempt: u32,
    pub time: i64,
    pub result: DeliveryResult,
}

#[derive(Deserialize, Serialize)]
pub enum DeliveryResult {
    Accepted { message_id: String },
    Retry { error: String, uncertain: bool },
    Reject { error: String },
    Expired,
}

pub fn apply(tx: &Transaction<'_>, command: Command) -> Result<Answer> {
    match command {
        Command::Manage {
            mutation,
            token,
            time,
            aws_lifecycle,
        } => manage(tx, mutation, token, time, aws_lifecycle),
        Command::Claim { time, limit } => {
            sweep_deleting_groups(tx, time)?;
            if limit == 0 {
                return Ok(Answer::ok(json!([])));
            }
            materialize(tx, time, 128)?;
            Ok(Answer::ok(serde_json::to_value(claim(tx, time, limit)?)?))
        }
        Command::Complete { outcome } => {
            complete(tx, outcome)?;
            Ok(Answer::ok(json!({})))
        }
    }
}

fn manage(
    tx: &Transaction<'_>,
    mutation: Mutation,
    token: Option<Idempotency>,
    time: i64,
    aws_lifecycle: bool,
) -> Result<Answer> {
    // The legacy path remains for already committed Raft entries. In the AWS
    // lifecycle, a token is validated at ingress but does not cache mutations.
    let token = token.filter(|_| !aws_lifecycle);
    tx.execute("DELETE FROM tokens WHERE expires <= ?1", [time])?;
    if let Some(t) = &token {
        let existing = tx.query_row("SELECT fingerprint,answer FROM tokens WHERE access=?1 AND operation=?2 AND token=?3",
            params![t.access,t.operation,t.token], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?;
        if let Some((fingerprint, answer)) = existing {
            return Ok(if fingerprint == t.fingerprint {
                serde_json::from_str(&answer)?
            } else {
                Answer::conflict("ClientToken was used for a different request")
            });
        }
    }
    let answer = mutate(tx, mutation, time, aws_lifecycle)?;
    if let Some(t) = token.filter(|_| answer.status == 200) {
        tx.execute(
            "INSERT INTO tokens VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                t.access,
                t.operation,
                t.token,
                t.fingerprint,
                time + 86_400_000,
                serde_json::to_string(&answer)?
            ],
        )?;
    }
    Ok(answer)
}

fn mutate(
    tx: &Transaction<'_>,
    mutation: Mutation,
    time: i64,
    aws_lifecycle: bool,
) -> Result<Answer> {
    match mutation {
        Mutation::PutSchedule {
            mut schedule,
            update,
        } => {
            let group = &schedule.definition.group_name;
            match group_status(tx, group)? {
                None => {
                    return Ok(if aws_lifecycle {
                        Answer::missing_group(group)
                    } else {
                        Answer::missing()
                    });
                }
                Some(true) if aws_lifecycle => {
                    return Ok(if update {
                        Answer::missing_group(group)
                    } else {
                        Answer::invalid(format!(
                            "You cannot perform this operation because schedule group {group} is being deleted."
                        ))
                    });
                }
                Some(_) => {}
            }
            let previous = tx
                .query_row(
                    "SELECT schedule,next_at FROM schedules WHERE group_name=?1 AND name=?2",
                    params![group, schedule.name],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?)),
                )
                .optional()?;
            if update != previous.is_some() {
                return Ok(if update && aws_lifecycle {
                    Answer::missing_schedule(&schedule.name)
                } else if update {
                    Answer::missing()
                } else {
                    Answer::conflict(format!("Schedule {} already exists.", schedule.name))
                });
            }
            let definition = &schedule.definition;
            let mut next = if definition.state == State::Enabled {
                next_occurrence(definition, time, schedule.anchor)?
            } else {
                None
            };
            if let Some((old, cursor)) = previous {
                let old: Schedule = serde_json::from_str(&old)?;
                schedule.created = old.created;
                if old.definition.schedule_expression == definition.schedule_expression
                    && old.definition.schedule_expression_timezone
                        == definition.schedule_expression_timezone
                    && old.definition.start_date == definition.start_date
                {
                    schedule.anchor = old.anchor;
                    schedule.revision = old.revision;
                    if definition.state == State::Enabled {
                        let same_end = definition.end_date == old.definition.end_date;
                        next = if old.definition.state == State::Enabled && same_end {
                            cursor
                        } else if old.definition.state == State::Enabled
                            && cursor.is_none()
                            && definition.schedule_expression.starts_with("at(")
                        {
                            None
                        } else {
                            let last_scheduled: Option<i64> = tx.query_row(
                                "SELECT max(scheduled) FROM runs WHERE revision=?1",
                                [schedule.revision.to_string()],
                                |row| row.get(0),
                            )?;
                            let from = last_scheduled
                                .map_or(time, |last| time.max(last.saturating_add(1)));
                            next_occurrence(definition, from, schedule.anchor)?
                        };
                    }
                }
            }
            // A no-op update must not turn an already planned instant into a new occurrence ID.
            // Its target is captured when the run is materialized.
            tx.execute("INSERT INTO schedules VALUES(?1,?2,?3,?4,?5)
                ON CONFLICT(group_name,name) DO UPDATE SET schedule=excluded.schedule,revision=excluded.revision,next_at=excluded.next_at",
                params![group,schedule.name,serde_json::to_string(&schedule)?,schedule.revision.to_string(),next])?;
            Ok(Answer::ok(json!({"ScheduleArn":schedule.arn})))
        }
        Mutation::DeleteSchedule { group, name } => {
            if aws_lifecycle && group_status(tx, &group)?.is_none() {
                return Ok(Answer::missing_group(&group));
            }
            if tx.execute(
                "DELETE FROM schedules WHERE group_name=?1 AND name=?2",
                params![group, name],
            )? == 0
            {
                return Ok(if aws_lifecycle {
                    Answer::missing_schedule(&name)
                } else {
                    Answer::missing()
                });
            }
            Ok(Answer::ok(json!({})))
        }
        Mutation::PutGroup { name, arn, tags } => {
            if aws_lifecycle && name == "default" {
                return Ok(Answer::invalid(
                    "This operation cannot be performed on schedule group default.",
                ));
            }
            if tx.execute(
                "INSERT OR IGNORE INTO groups VALUES(?1,?2,?3,?4)",
                params![name, arn, time, serde_json::to_string(&tags)?],
            )? == 0
            {
                let reason = if !aws_lifecycle || tags.is_empty() {
                    format!("Schedule group {name} already exists.")
                } else {
                    format!("Schedule group {arn} was modified concurrently.")
                };
                return Ok(Answer::conflict(reason));
            }
            Ok(Answer::ok(json!({"ScheduleGroupArn":arn})))
        }
        Mutation::DeleteGroup { name } => {
            if name == "default" {
                return Ok(Answer::invalid(if aws_lifecycle {
                    "This operation cannot be performed on schedule group default."
                } else {
                    "The default schedule group cannot be deleted"
                }));
            }
            if aws_lifecycle {
                if group_status(tx, &name)?.is_none() {
                    return Ok(Answer::missing_group(&name));
                }
                tx.execute(
                    "INSERT OR IGNORE INTO deleting_groups VALUES (?1,?2)",
                    params![name, time],
                )?;
                return Ok(Answer::ok(json!({})));
            }
            if tx.execute("DELETE FROM groups WHERE name=?1", [&name])? == 0 {
                return Ok(Answer::missing());
            }
            tx.execute("DELETE FROM schedules WHERE group_name=?1", [name])?;
            Ok(Answer::ok(json!({})))
        }
        Mutation::Tags { arn, put, remove } => {
            let Some(raw) = tx
                .query_row("SELECT tags FROM groups WHERE arn=?1", [&arn], |r| {
                    r.get::<_, String>(0)
                })
                .optional()?
            else {
                return Ok(if aws_lifecycle {
                    Answer::missing_group(group_name(&arn))
                } else {
                    Answer::missing()
                });
            };
            let mut current: Vec<Tag> = serde_json::from_str(&raw)?;
            current.retain(|tag| {
                !remove.contains(&tag.key) && !put.iter().any(|other| other.key == tag.key)
            });
            current.extend(put);
            if !tags_valid(&current) {
                return Ok(Answer::invalid("A group can have at most 50 valid tags"));
            }
            current.sort_by(|a, b| a.key.cmp(&b.key));
            tx.execute(
                "UPDATE groups SET tags=?1 WHERE arn=?2",
                params![serde_json::to_string(&current)?, arn],
            )?;
            Ok(Answer::ok(json!({})))
        }
    }
}

pub fn group_name(arn: &str) -> &str {
    arn.rsplit('/').next().unwrap_or(arn)
}

pub fn group_status(db: &Connection, name: &str) -> Result<Option<bool>> {
    Ok(db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM deleting_groups WHERE name=?1) FROM groups WHERE name=?1",
            [name],
            |row| row.get(0),
        )
        .optional()?)
}

const GROUP_DELETE_DELAY_MS: i64 = 250;

fn sweep_deleting_groups(tx: &Transaction<'_>, time: i64) -> Result<()> {
    let group = tx
        .prepare_cached(
            "SELECT name FROM deleting_groups WHERE requested<=?1 ORDER BY requested,name LIMIT 1",
        )?
        .query_row([time.saturating_sub(GROUP_DELETE_DELAY_MS)], |r| {
            r.get::<_, String>(0)
        })
        .optional()?;
    let Some(group) = group else {
        return Ok(());
    };
    tx.execute(
        "DELETE FROM schedules WHERE group_name=?1 AND name IN
        (SELECT name FROM schedules WHERE group_name=?1 ORDER BY name LIMIT 128)",
        [&group],
    )?;
    let remaining = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM schedules WHERE group_name=?1)",
        [&group],
        |r| r.get::<_, bool>(0),
    )?;
    if !remaining {
        tx.execute("DELETE FROM groups WHERE name=?1", [&group])?;
        tx.execute("DELETE FROM deleting_groups WHERE name=?1", [&group])?;
    }
    Ok(())
}

fn next_occurrence(definition: &Definition, from: i64, anchor: i64) -> Result<Option<i64>> {
    Ok(definition
        .expression()?
        .next(from, anchor, definition.end_date.map(unix_millis)))
}

fn materialize(tx: &Transaction<'_>, time: i64, limit: usize) -> Result<()> {
    let mut stmt = tx.prepare("SELECT schedule,next_at FROM schedules WHERE next_at <= ?1 ORDER BY next_at,group_name,name LIMIT ?2")?;
    let batch = stmt
        .query_map(params![time, limit], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (raw, scheduled) in batch {
        let schedule: Schedule = serde_json::from_str(&raw)?;
        let id = occurrence_id(schedule.revision, scheduled);
        tx.execute(
            "INSERT INTO runs(id,arn,revision,scheduled,available,target)
            VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(id) DO NOTHING",
            params![
                id,
                schedule.arn,
                schedule.revision.to_string(),
                scheduled,
                first_delivery(&id, scheduled, &schedule.definition),
                serde_json::to_string(&schedule.definition.target)?
            ],
        )?;
        let next = next_occurrence(&schedule.definition, scheduled + 1, schedule.anchor)?;
        tx.execute(
            "UPDATE schedules SET next_at=?1 WHERE group_name=?2 AND name=?3",
            params![next, schedule.definition.group_name, schedule.name],
        )?;
    }
    Ok(())
}

struct Run {
    id: String,
    arn: String,
    revision: String,
    scheduled: i64,
    target: crate::model::Target,
    phase: u32,
    attempts: u32,
    phase_attempts: u32,
    lease: bool,
    dlq_deadline: Option<i64>,
    error: Option<String>,
    target_error: Option<String>,
    retry_condition: Option<String>,
}

const RUN_COLUMNS: &str = "id,arn,revision,scheduled,target,phase,attempts,phase_attempts,lease,dlq_deadline,error,target_error,retry_condition";
const SEND_LEASE_MS: i64 = 15_000;
const MAX_DLQ_ATTEMPTS: u32 = 12;

impl Run {
    fn deadline(&self) -> i64 {
        self.dlq_deadline.unwrap_or_else(|| {
            self.scheduled
                + i64::from(
                    self.target
                        .retry_policy
                        .unwrap_or_default()
                        .maximum_event_age_in_seconds,
                ) * 1000
        })
    }
    fn max_attempts(&self) -> u32 {
        if self.phase == 0 {
            self.target
                .retry_policy
                .unwrap_or_default()
                .maximum_retry_attempts
                + 1
        } else {
            MAX_DLQ_ATTEMPTS
        }
    }
}

fn read_run(r: &rusqlite::Row<'_>) -> rusqlite::Result<Run> {
    let target: String = r.get(4)?;
    Ok(Run {
        id: r.get(0)?,
        arn: r.get(1)?,
        revision: r.get(2)?,
        scheduled: r.get(3)?,
        target: serde_json::from_str(&target).map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, Box::new(err))
        })?,
        phase: r.get(5)?,
        attempts: r.get(6)?,
        phase_attempts: r.get(7)?,
        lease: r.get(8)?,
        dlq_deadline: r.get(9)?,
        error: r.get(10)?,
        target_error: r.get(11)?,
        retry_condition: r.get(12)?,
    })
}

fn claim(tx: &Transaction<'_>, time: i64, limit: usize) -> Result<Vec<Work>> {
    let mut stmt = tx.prepare(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE outcome IS NULL AND available <= ?1 ORDER BY available,id LIMIT ?2"))?;
    let candidates = stmt
        .query_map(params![time, limit], read_run)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut work = Vec::new();
    for mut run in candidates {
        if run.lease {
            let reason = "Previous attempt lost its lease; destination acceptance is unknown";
            tx.execute("UPDATE attempts SET finished=?1,outcome='unknown',error=?2 WHERE id=?3 AND number=?4",
                params![time,reason,run.id,run.attempts])?;
            run.error = Some(reason.into());
        }
        if time >= run.deadline() || run.phase_attempts >= run.max_attempts() {
            let expired = time >= run.deadline();
            let reason = run.error.as_deref().unwrap_or("Maximum event age elapsed");
            exhausted(
                tx,
                &run,
                time,
                Some(if expired {
                    "MaximumEventAgeInSeconds"
                } else {
                    "MaximumRetryAttempts"
                }),
                reason,
            )?;
            continue;
        }
        let attempt = run.attempts + 1;
        let phase_attempt = run.phase_attempts + 1;
        tx.execute(
            "INSERT INTO attempts VALUES(?1,?2,?3,?4,NULL,'in_flight',NULL)",
            params![run.id, attempt, run.phase, time],
        )?;
        tx.execute("UPDATE runs SET available=?1,attempts=?2,phase_attempts=?3,lease=1,error=?4 WHERE id=?5",
            params![time+SEND_LEASE_MS,attempt,phase_attempt,run.error,run.id])?;
        let deadline = run.deadline().min(time + SEND_LEASE_MS - 1000);
        work.push(Work {
            id: run.id,
            arn: run.arn,
            scheduled: run.scheduled,
            target: run.target,
            attempt,
            phase_attempt,
            dead_letter: run.phase == 1,
            target_error: run.target_error,
            retry_condition: run.retry_condition,
            deadline,
        });
    }
    Ok(work)
}

fn complete(tx: &Transaction<'_>, report: CompletionReport) -> Result<()> {
    let run = tx.query_row(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE id=?1 AND outcome IS NULL AND lease=1 AND attempts=?2"),
        params![report.id,report.attempt], read_run).optional()?;
    let Some(run) = run else { return Ok(()) };
    let (outcome, error) = match &report.result {
        DeliveryResult::Accepted { .. } => ("accepted", None),
        DeliveryResult::Retry { error, uncertain } => (
            if *uncertain { "unknown" } else { "retryable" },
            Some(error.as_str()),
        ),
        DeliveryResult::Reject { error } => ("rejected", Some(error.as_str())),
        DeliveryResult::Expired => ("expired", Some("Delivery deadline elapsed before send")),
    };
    tx.execute(
        "UPDATE attempts SET finished=?1,outcome=?2,error=?3 WHERE id=?4 AND number=?5",
        params![report.time, outcome, error, run.id, report.attempt],
    )?;
    match &report.result {
        DeliveryResult::Accepted { message_id } => finish(
            tx,
            &run,
            report.time,
            if run.phase == 0 {
                "delivered"
            } else {
                "dead_lettered"
            },
            if run.phase == 0 {
                run.error.as_deref()
            } else {
                run.target_error.as_deref()
            },
            Some(message_id),
        ),
        DeliveryResult::Retry { error, .. }
            if run.phase_attempts < run.max_attempts() && report.time < run.deadline() =>
        {
            let delay = (1000_i64 << run.phase_attempts.saturating_sub(1).min(8)).min(60_000);
            let jitter = i64::from_str_radix(&run.id[..4], 16).unwrap_or(0) % (delay / 4 + 1);
            let available = (report.time + delay + jitter).min(run.deadline());
            tx.execute(
                "UPDATE runs SET available=?1,lease=0,error=?2 WHERE id=?3",
                params![available, error, run.id],
            )?;
            Ok(())
        }
        DeliveryResult::Retry { error, .. } => exhausted(
            tx,
            &run,
            report.time,
            Some(if report.time >= run.deadline() {
                "MaximumEventAgeInSeconds"
            } else {
                "MaximumRetryAttempts"
            }),
            error,
        ),
        DeliveryResult::Reject { error } => exhausted(tx, &run, report.time, None, error),
        DeliveryResult::Expired => exhausted(
            tx,
            &run,
            report.time,
            Some("MaximumEventAgeInSeconds"),
            error.unwrap(),
        ),
    }
}

fn exhausted(
    tx: &Transaction<'_>,
    run: &Run,
    time: i64,
    condition: Option<&str>,
    error: &str,
) -> Result<()> {
    if run.phase == 0 && run.target.dead_letter_config.is_some() {
        tx.execute("UPDATE runs SET phase=1,available=?1,phase_attempts=0,lease=0,dlq_deadline=?2,error=?3,target_error=?3,retry_condition=?4 WHERE id=?5",
            params![time,time + 86_400_000,error,condition,run.id])?;
        return Ok(());
    }
    let outcome = if run.phase == 1 {
        "dead_letter_failed"
    } else if condition == Some("MaximumEventAgeInSeconds") {
        "expired"
    } else {
        "failed"
    };
    finish(tx, run, time, outcome, Some(error), None)
}

fn finish(
    tx: &Transaction<'_>,
    run: &Run,
    time: i64,
    outcome: &str,
    error: Option<&str>,
    message_id: Option<&str>,
) -> Result<()> {
    tx.execute(
        "UPDATE runs SET lease=0,outcome=?1,finished=?2,error=?3,message_id=?4 WHERE id=?5",
        params![outcome, time, error, message_id, run.id],
    )?;
    let last = tx
        .query_row(
            "SELECT schedule FROM schedules WHERE revision=?1 AND next_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM runs WHERE revision=?1 AND outcome IS NULL)",
            [&run.revision],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    if let Some(last) = last {
        let schedule: Schedule = serde_json::from_str(&last)?;
        if schedule.definition.action_after_completion == Completion::Delete
            && schedule.definition.state == State::Enabled
        {
            tx.execute(
                "DELETE FROM schedules WHERE group_name=?1 AND name=?2",
                params![schedule.definition.group_name, schedule.name],
            )?;
        }
    }
    Ok(())
}

pub async fn work_due(db: &Database) -> Result<(bool, bool)> {
    db.run(|conn| {
        let time = now();
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM schedules WHERE next_at <= ?1)
        OR EXISTS(SELECT 1 FROM runs WHERE outcome IS NULL AND available <= ?1),
        EXISTS(SELECT 1 FROM deleting_groups WHERE requested <= ?2)",
            params![time, time.saturating_sub(GROUP_DELETE_DELAY_MS)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    })
    .await
}

pub fn schedule_response(mut schedule: Schedule, summary: bool) -> Result<Value> {
    let mut value = if summary {
        json!({"GroupName":schedule.definition.group_name,"State":schedule.definition.state,
            "Target":{"Arn":schedule.definition.target.arn}})
    } else {
        schedule
            .definition
            .target
            .retry_policy
            .get_or_insert_default();
        serde_json::to_value(schedule.definition)?
    };
    value["Arn"] = json!(schedule.arn);
    value["Name"] = json!(schedule.name);
    value["CreationDate"] = json!(unix_seconds(schedule.created));
    value["LastModificationDate"] = json!(unix_seconds(schedule.modified));
    Ok(value)
}

pub fn group_response(name: &str, arn: &str, created: i64, deleting: Option<i64>) -> Value {
    let state = if deleting.is_some() {
        "DELETING"
    } else {
        "ACTIVE"
    };
    let mut response = json!({"Name": name, "Arn": arn, "State": state});
    // The AWS-owned default group has no creation or modification dates.
    if name != "default" {
        response["CreationDate"] = json!(unix_seconds(created));
        response["LastModificationDate"] = json!(unix_seconds(deleting.unwrap_or(created)));
    }
    response
}

pub fn history(conn: &Connection, limit: usize, before: Option<(i64, String)>) -> Result<Value> {
    let (before_time, before_id) = before.unwrap_or((i64::MAX, String::new()));
    let mut statement = conn.prepare(
        "SELECT id,arn,scheduled,attempts,outcome,finished,error,message_id FROM runs
        WHERE (scheduled,id) < (?1,?2) ORDER BY scheduled DESC,id DESC LIMIT ?3",
    )?;
    let mut rows = statement.query(params![before_time, before_id, limit + 1])?;
    let mut more = false;
    let mut runs = Vec::new();
    let mut next = None;
    while let Some(row) = rows.next()? {
        if runs.len() == limit {
            more = true;
            break;
        }
        let id: String = row.get(0)?;
        let scheduled: i64 = row.get(2)?;
        let mut attempts = conn.prepare_cached("SELECT number,phase,started,finished,outcome,error FROM attempts WHERE id=?1 ORDER BY number")?;
        let attempts = attempts
            .query_map([&id], |r| {
                Ok(json!({"number":r.get::<_,u32>(0)?,
            "destination":if r.get::<_,u32>(1)? == 0 {"target"} else {"dead_letter"},
            "started_at_ms":r.get::<_,i64>(2)?,"finished_at_ms":r.get::<_,Option<i64>>(3)?,
            "outcome":r.get::<_,String>(4)?,"error":r.get::<_,Option<String>>(5)?}))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        runs.push(json!({"id":id,"schedule_arn":row.get::<_,String>(1)?,"scheduled_at_ms":scheduled,
            "attempt_count":row.get::<_,u32>(3)?,"outcome":row.get::<_,Option<String>>(4)?.unwrap_or_else(|| "pending".into()),
            "finished_at_ms":row.get::<_,Option<i64>>(5)?,"error":row.get::<_,Option<String>>(6)?,
            "message_id":row.get::<_,Option<String>>(7)?,"attempts":attempts}));
        next = Some(format!("{scheduled}/{id}"));
    }
    Ok(json!({"runs":runs,"cursor":if more { next } else { None }}))
}

pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(serde_json::from_slice(bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_deletion_survives_backup_and_sweeps_in_bounded_batches() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("scheduler-delete-test-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let result = (|| -> Result<()> {
            let database = Database::open(&dir.join("original.sqlite"))?;
            let group = "pending";
            {
                let mut conn = database.0.lock().unwrap();
                let tx = conn.transaction()?;
                tx.execute("INSERT INTO groups VALUES(?1,'group',0,'[]')", [group])?;
                for n in 0..129 {
                    tx.execute("INSERT INTO schedules(group_name,name,schedule,revision) VALUES(?1,?2,'{}',?2)",
                        params![group,n.to_string()])?;
                }
                let response = apply(
                    &tx,
                    Command::Manage {
                        mutation: Mutation::DeleteGroup { name: group.into() },
                        token: None,
                        time: 1_000,
                        aws_lifecycle: true,
                    },
                )?;
                assert_eq!(response.status, 200);
                tx.commit()?;
            }
            let backup = dir.join("backup.sqlite");
            database.backup(&backup)?;
            let restored = Database::open(&dir.join("restored.sqlite"))?;
            restored.restore(&backup)?;
            let mut conn = restored.0.lock().unwrap();
            let tx = conn.transaction()?;
            let count =
                || tx.query_row("SELECT count(*) FROM schedules", [], |r| r.get::<_, i64>(0));
            sweep_deleting_groups(&tx, 1_249)?;
            assert_eq!(count()?, 129);
            sweep_deleting_groups(&tx, 1_250)?;
            assert_eq!(count()?, 1);
            sweep_deleting_groups(&tx, 1_251)?;
            assert_eq!(count()?, 0);
            assert_eq!(
                tx.query_row("SELECT count(*) FROM groups", [], |r| r.get::<_, i64>(0))?,
                0
            );
            assert_eq!(
                tx.query_row("SELECT count(*) FROM deleting_groups", [], |r| r
                    .get::<_, i64>(0))?,
                0
            );
            Ok(())
        })();
        std::fs::remove_dir_all(dir)?;
        result
    }

    #[test]
    fn reenable_after_clock_correction_keeps_occurrences_monotonic() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        let tx = db.transaction()?;
        tx.execute("INSERT INTO groups VALUES('default','default',0,'[]')", [])?;
        let definition = serde_json::from_value(json!({
            "ScheduleExpression": "rate(1 minute)",
            "FlexibleTimeWindow": {"Mode":"OFF"},
            "Target": {
                "Arn":"arn:aws:sqs:us-east-1:000000000000:jobs",
                "RoleArn":"arn:aws:iam::000000000000:role/test"
            },
        }))?;
        let mut schedule = Schedule {
            arn: "arn:aws:scheduler:us-east-1:000000000000:schedule/default/test".into(),
            name: "test".into(),
            definition,
            revision: Uuid::new_v4(),
            created: 10_000,
            modified: 10_000,
            anchor: 10_000,
        };
        let put = |schedule: &Schedule, update, time| -> Result<()> {
            let answer = apply(
                &tx,
                Command::Manage {
                    aws_lifecycle: false,
                    mutation: Mutation::PutSchedule {
                        schedule: Box::new(schedule.clone()),
                        update,
                    },
                    token: None,
                    time,
                },
            )?;
            assert_eq!(answer.status, 200);
            Ok(())
        };
        put(&schedule, false, 10_000)?;
        materialize(&tx, 10_000, 1)?;
        materialize(&tx, 70_000, 1)?;
        schedule.definition.state = State::Disabled;
        put(&schedule, true, 71_000)?;
        schedule.definition.state = State::Enabled;
        put(&schedule, true, 68_000)?;
        let cursor = || {
            tx.query_row("SELECT next_at FROM schedules", [], |row| {
                row.get::<_, i64>(0)
            })
        };
        assert_eq!(cursor()?, 130_000);

        // A cursor already saved by an older binary may still point at an existing run.
        tx.execute("UPDATE schedules SET next_at=70000", [])?;
        materialize(&tx, 70_000, 1)?;
        assert_eq!(cursor()?, 130_000);
        materialize(&tx, 130_000, 1)?;
        let times = tx
            .prepare("SELECT scheduled FROM runs ORDER BY scheduled")?
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(times, [10_000, 70_000, 130_000]);
        Ok(())
    }

    #[test]
    fn late_occurrences_are_recorded_and_cannot_send_past_event_age() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        let tx = db.transaction()?;
        let definition = serde_json::from_value(json!({
            "ScheduleExpression": "rate(1 minute)",
            "FlexibleTimeWindow": {"Mode":"OFF"},
            "Target": {
                "Arn":"arn:aws:sqs:us-east-1:000000000000:jobs",
                "RoleArn":"arn:aws:iam::000000000000:role/test",
                "RetryPolicy":{"MaximumEventAgeInSeconds":60,"MaximumRetryAttempts":5}
            },
        }))?;
        let schedule = Schedule {
            arn: "arn:aws:scheduler:us-east-1:000000000000:schedule/default/test".into(),
            name: "test".into(),
            definition,
            revision: Uuid::new_v4(),
            created: 10_000,
            modified: 10_000,
            anchor: 10_000,
        };
        tx.execute("INSERT INTO groups VALUES('default','default',0,'[]')", [])?;
        let created = apply(
            &tx,
            Command::Manage {
                aws_lifecycle: false,
                mutation: Mutation::PutSchedule {
                    schedule: Box::new(schedule),
                    update: false,
                },
                token: None,
                time: 10_000,
            },
        )?;
        assert_eq!(created.status, 200);

        let first = apply(
            &tx,
            Command::Claim {
                time: 140_000,
                limit: 16,
            },
        )?;
        let second = apply(
            &tx,
            Command::Claim {
                time: 140_000,
                limit: 16,
            },
        )?;
        let third = apply(
            &tx,
            Command::Claim {
                time: 140_000,
                limit: 16,
            },
        )?;
        assert_eq!(first.body, json!([]));
        assert_eq!(second.body, json!([]));
        assert_eq!(third.body[0]["scheduled"], 130_000);
        let history = history(&tx, 10, None)?;
        assert_eq!(history["runs"][0]["attempt_count"], 1);
        for row in &history["runs"].as_array().unwrap()[1..] {
            assert_eq!(row["outcome"], "expired");
            assert_eq!(row["attempt_count"], 0);
        }
        Ok(())
    }
}
