use crate::{model, store::Database};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRequestParts, Path, State},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::get,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap, os::unix::process::ExitStatusExt, path::PathBuf, process::Stdio,
    sync::Arc, time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    task::JoinSet,
};
use uuid::Uuid;

pub const MAX_INPUT: usize = 512 * 1024;
const MAX_LOG: usize = 16 * 1024;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS worker_runs (
    id TEXT PRIMARY KEY, job TEXT NOT NULL, input TEXT NOT NULL, state TEXT NOT NULL,
    received INTEGER NOT NULL, started INTEGER, finished INTEGER, executions INTEGER NOT NULL DEFAULT 0,
    exit_code INTEGER, signal INTEGER, error TEXT, stdout TEXT, stderr TEXT, logs_truncated INTEGER
);
CREATE INDEX IF NOT EXISTS worker_ready ON worker_runs(received,id) WHERE state='queued';
";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    jobs: BTreeMap<String, Job>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    argv: Vec<String>,
    cwd: Option<PathBuf>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default = "default_timeout")]
    timeout_seconds: u64,
}

fn default_timeout() -> u64 {
    900
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(!self.jobs.is_empty(), "at least one job is required");
        for (name, job) in &self.jobs {
            ensure!(model::valid_name(name), "invalid job name");
            ensure!(
                job.argv
                    .first()
                    .is_some_and(|exe| std::path::Path::new(exe).is_absolute()),
                "job {name} requires an absolute executable"
            );
            ensure!(
                job.cwd.as_ref().is_none_or(|cwd| cwd.is_absolute()),
                "job {name} requires an absolute cwd"
            );
            ensure!(
                (1..=86_400).contains(&job.timeout_seconds),
                "job {name} timeout must be 1–86400 seconds"
            );
            ensure!(
                job.argv.iter().all(|s| !s.contains('\0')),
                "job {name} argument contains NUL"
            );
            ensure!(
                job.env.iter().all(|(key, value)| !key.is_empty()
                    && !key.contains(['=', '\0'])
                    && !value.contains('\0')),
                "job {name} has an invalid environment"
            );
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Worker {
    db: Database,
    config: Arc<Config>,
    token: Arc<str>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub job: String,
    pub input: String,
}

struct Authorized;

impl FromRequestParts<Worker> for Authorized {
    type Rejection = StatusCode;
    async fn from_request_parts(parts: &mut Parts, state: &Worker) -> Result<Self, StatusCode> {
        let token = parts
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or_default();
        if bool::from(token.as_bytes().ct_eq(state.token.as_bytes())) {
            Ok(Self)
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

impl Worker {
    pub async fn open(path: &std::path::Path, config: Config, token: String) -> Result<Self> {
        config.validate()?;
        ensure!(
            model::worker_token_valid(&token),
            "worker token must contain at least 32 printable non-space bytes"
        );
        let db = Database::open_with_schema(path, SCHEMA)?;
        // A queued or interrupted command can execute again with its original ID.
        db.run(|db| {
            db.execute(
                "UPDATE worker_runs SET state='queued' WHERE state='running'",
                [],
            )?;
            Ok(())
        })
        .await?;
        Ok(Self {
            db,
            config: Arc::new(config),
            token: token.into(),
        })
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
            .route("/v1/runs/{id}", get(status).post(submit))
            // JSON escaping can expand the rendered input before transport.
            .layer(DefaultBodyLimit::max(MAX_INPUT * 6 + 1024))
            .with_state(self)
    }

    pub async fn run(self, concurrency: usize) -> Result<()> {
        let mut jobs = JoinSet::new();
        loop {
            if jobs.len() < concurrency
                && let Some((id, submission)) = self.claim().await?
            {
                let worker = self.clone();
                jobs.spawn(async move {
                    let result = match worker.config.jobs.get(&submission.job) {
                        Some(job) => execute(job, &id, submission.input).await,
                        None => Outcome::error("Job was removed from worker configuration"),
                    };
                    worker.complete(id, result).await
                });
                continue;
            }
            tokio::select! {
                result = jobs.join_next(), if !jobs.is_empty() => {
                    result.context("worker join set ended unexpectedly")???;
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }

    async fn claim(&self) -> Result<Option<(String, Submission)>> {
        self.db.run(|db| {
            let tx = db.transaction()?;
            let run = tx.query_row(
                "SELECT id,job,input FROM worker_runs WHERE state='queued' ORDER BY received,id LIMIT 1", [],
                |r| Ok((r.get::<_,String>(0)?, Submission { job: r.get(1)?, input: r.get(2)? }))
            ).optional()?;
            if let Some((id, _)) = &run {
                tx.execute("UPDATE worker_runs SET state='running',started=?1,executions=executions+1 WHERE id=?2",
                    params![model::now(), id])?;
            }
            tx.commit()?;
            Ok(run)
        }).await
    }

    async fn complete(&self, id: String, result: Outcome) -> Result<()> {
        self.db
            .run(move |db| {
                db.execute(
                    "UPDATE worker_runs SET state=?1,finished=?2,exit_code=?3,signal=?4,
                error=?5,stdout=?6,stderr=?7,logs_truncated=?8 WHERE id=?9",
                    params![
                        if result.exit_code == Some(0) && result.error.is_none() {
                            "succeeded"
                        } else {
                            "failed"
                        },
                        model::now(),
                        result.exit_code,
                        result.signal,
                        result.error,
                        result.stdout,
                        result.stderr,
                        result.logs_truncated,
                        id
                    ],
                )?;
                Ok(())
            })
            .await
    }
}

async fn submit(
    _: Authorized,
    State(worker): State<Worker>,
    Path(id): Path<Uuid>,
    Json(input): Json<Submission>,
) -> StatusCode {
    if input.input.len() > MAX_INPUT {
        return StatusCode::PAYLOAD_TOO_LARGE;
    }
    let id = id.to_string();
    let configured = worker.config.jobs.contains_key(&input.job);
    let result = worker.db.run(move |db| {
        let tx = db.transaction()?;
        let existing = tx.query_row("SELECT job FROM worker_runs WHERE id=?1", [&id], |r|r.get::<_,String>(0)).optional()?;
        let status = match existing {
            Some(job) if job == input.job => StatusCode::ACCEPTED,
            Some(_) => StatusCode::CONFLICT,
            None if !configured => StatusCode::NOT_FOUND,
            None => {
                tx.execute("INSERT INTO worker_runs(id,job,input,state,received) VALUES(?1,?2,?3,'queued',?4)",
                    params![id,input.job,input.input,model::now()])?;
                StatusCode::ACCEPTED
            }
        };
        tx.commit()?;
        Ok(status)
    }).await;
    result.unwrap_or_else(|e| {
        eprintln!("Worker could not persist its receipt: {e:#}");
        StatusCode::SERVICE_UNAVAILABLE
    })
}

async fn status(_: Authorized, State(worker): State<Worker>, Path(id): Path<Uuid>) -> Response {
    let id = id.to_string();
    let result = worker.db.run(move |db| Ok(db.query_row(
        "SELECT job,state,received,started,finished,executions,exit_code,signal,error,stdout,stderr,logs_truncated
        FROM worker_runs WHERE id=?1", [&id], |r| Ok(json!({
            "occurrence_id":id,"job":r.get::<_,String>(0)?,"state":r.get::<_,String>(1)?,
            "received_at_ms":r.get::<_,i64>(2)?,"started_at_ms":r.get::<_,Option<i64>>(3)?,
            "finished_at_ms":r.get::<_,Option<i64>>(4)?,"executions":r.get::<_,i64>(5)?,
            "exit_code":r.get::<_,Option<i32>>(6)?,"signal":r.get::<_,Option<i32>>(7)?,
            "error":r.get::<_,Option<String>>(8)?,"stdout":r.get::<_,Option<String>>(9)?,
            "stderr":r.get::<_,Option<String>>(10)?,"logs_truncated":r.get::<_,Option<bool>>(11)?,
        }))).optional()?)).await;
    match result {
        Ok(Some(body)) => Json(body).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            eprintln!("Worker could not read run history: {e:#}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

#[derive(Default)]
struct Outcome {
    exit_code: Option<i32>,
    signal: Option<i32>,
    error: Option<String>,
    stdout: String,
    stderr: String,
    logs_truncated: bool,
}

impl Outcome {
    fn error(message: impl Into<String>) -> Self {
        Self {
            error: Some(message.into()),
            ..Self::default()
        }
    }
}

async fn execute(job: &Job, id: &str, input: String) -> Outcome {
    let mut command = tokio::process::Command::new(&job.argv[0]);
    command
        .args(&job.argv[1..])
        .env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .envs(&job.env)
        .env("WEENY_OCCURRENCE_ID", id)
        .kill_on_drop(true)
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &job.cwd {
        command.current_dir(cwd);
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => return Outcome::error(format!("Could not start process: {e}")),
    };
    let mut stdin = child.stdin.take().expect("piped stdin");
    let input_task = tokio::spawn(async move {
        let _ = stdin.write_all(input.as_bytes()).await;
    });
    let mut stdout = tokio::spawn(drain(child.stdout.take().expect("piped stdout")));
    let mut stderr = tokio::spawn(drain(child.stderr.take().expect("piped stderr")));
    let result = tokio::time::timeout(Duration::from_secs(job.timeout_seconds), child.wait()).await;
    let mut outcome = match result {
        Ok(Ok(status)) => Outcome {
            exit_code: status.code(),
            signal: status.signal(),
            ..Outcome::default()
        },
        Ok(Err(e)) => {
            kill_group(&mut child).await;
            Outcome::error(format!("Could not wait for process: {e}"))
        }
        Err(_) => {
            kill_group(&mut child).await;
            Outcome::error("Process timed out")
        }
    };
    input_task.abort();
    let logs = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(&mut stdout, &mut stderr)
    })
    .await;
    if let Ok((Ok(out), Ok(err))) = logs {
        outcome.stdout = out.0;
        outcome.stderr = err.0;
        outcome.logs_truncated = out.1 || err.1;
    } else {
        stdout.abort();
        stderr.abort();
        outcome.logs_truncated = true;
    }
    outcome
}

async fn kill_group(child: &mut tokio::process::Child) {
    if let Some(id) = child.id() {
        // Each job starts in its own Unix process group with the child as leader.
        unsafe {
            libc::kill(-(id as libc::pid_t), libc::SIGKILL);
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn drain(mut pipe: impl AsyncRead + Unpin) -> (String, bool) {
    let mut saved = Vec::new();
    let mut buffer = [0u8; 4096];
    let mut truncated = false;
    loop {
        match pipe.read(&mut buffer).await {
            Ok(0) => break,
            Ok(count) => {
                let save = count.min(MAX_LOG - saved.len());
                saved.extend_from_slice(&buffer[..save]);
                truncated |= save < count;
            }
            Err(_) => {
                truncated = true;
                break;
            }
        }
    }
    (String::from_utf8_lossy(&saved).into_owned(), truncated)
}
