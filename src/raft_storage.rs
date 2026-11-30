use crate::store::{self, Answer, Command, Database, decode, encode};
use anyhow::{Context, Result};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
    Vote,
    storage::{LogFlushed, RaftLogStorage, RaftStateMachine},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Seek},
    ops::{Bound, RangeBounds},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[path = "raft_snapshot.rs"]
mod snapshot;

openraft::declare_raft_types!(pub TypeConfig: D = Command, R = Answer, SnapshotData = tokio::fs::File);

pub type Raft = openraft::Raft<TypeConfig>;
type Membership = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type StoreResult<T> = Result<T, StorageError<u64>>;

fn storage_error(err: anyhow::Error) -> StorageError<u64> {
    StorageIOError::new(
        ErrorSubject::Store,
        ErrorVerb::Read,
        &std::io::Error::other(format!("{err:#}")),
    )
    .into()
}

#[derive(Clone)]
pub struct Storage(pub Database);

impl Storage {
    pub async fn open(db: Database) -> Result<Self> {
        db.run(|db| {
            let current = get::<Uuid>(db, "snapshot_file")?;
            for entry in fs::read_dir(snapshot_dir(db)?)? {
                let entry = entry?;
                let name = entry.file_name();
                let id = name
                    .to_str()
                    .and_then(|name| name.strip_prefix(SNAPSHOT_PREFIX))
                    .and_then(|suffix| Uuid::parse_str(suffix).ok());
                if id.is_some() && id != current {
                    fs::remove_file(entry.path())?;
                }
            }
            Ok(())
        })
        .await?;
        Ok(Self(db))
    }

    // The OpenRaft trait fixes the RPC and storage error types.
    #[allow(clippy::result_large_err)]
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> StoreResult<T> {
        self.0.run(f).await.map_err(storage_error)
    }
}

fn get_bytes(db: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(db
        .query_row("SELECT value FROM raft_meta WHERE key=?1", [key], |r| {
            r.get(0)
        })
        .optional()?)
}
fn put_bytes(db: &Connection, key: &str, value: &[u8]) -> Result<()> {
    db.execute(
        "INSERT INTO raft_meta VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    Ok(())
}
fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> Result<Option<T>> {
    get_bytes(db, key)?.map(|bytes| decode(&bytes)).transpose()
}
fn put<T: Serialize>(db: &Connection, key: &str, value: &T) -> Result<()> {
    put_bytes(db, key, &encode(value)?)
}

impl RaftLogReader<TypeConfig> for Storage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> StoreResult<Vec<Entry<TypeConfig>>> {
        let start = match range.start_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) => x.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) if *x == 0 => return Ok(Vec::new()),
            Bound::Excluded(x) => x - 1,
            Bound::Unbounded => i64::MAX as u64,
        };
        if start > i64::MAX as u64 || end < start {
            return Ok(Vec::new());
        }
        self.run(move |db| {
            let mut stmt = db.prepare_cached(
                "SELECT entry FROM raft_log WHERE idx BETWEEN ?1 AND ?2 ORDER BY idx",
            )?;
            let mut rows = stmt.query(params![start, end.min(i64::MAX as u64)])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(decode(&row.get::<_, Vec<u8>>(0)?)?);
            }
            Ok(out)
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for Storage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> StoreResult<LogState<TypeConfig>> {
        self.run(|db| {
            let last_purged_log_id = get(db, "purged")?;
            let last = db
                .query_row(
                    "SELECT entry FROM raft_log ORDER BY idx DESC LIMIT 1",
                    [],
                    |r| r.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            let last_log_id = match last {
                Some(raw) => Some(decode::<Entry<TypeConfig>>(&raw)?.log_id),
                None => last_purged_log_id,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> StoreResult<()> {
        let vote = *vote;
        self.run(move |db| put(db, "vote", &vote)).await
    }
    async fn read_vote(&mut self) -> StoreResult<Option<Vote<u64>>> {
        self.run(|db| get(db, "vote")).await
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> StoreResult<()>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let result = self.run(move |db| {
            let tx = db.transaction()?;
            let mut stmt = tx.prepare_cached("INSERT INTO raft_log VALUES(?1,?2) ON CONFLICT(idx) DO UPDATE SET entry=excluded.entry")?;
            for entry in entries { stmt.execute(params![entry.log_id.index,encode(&entry)?])?; }
            drop(stmt);
            tx.commit()?;
            Ok(())
        }).await;
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|err| std::io::Error::other(err.to_string())),
        );
        result
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db| {
            db.execute("DELETE FROM raft_log WHERE idx>=?1", [log_id.index])?;
            Ok(())
        })
        .await
    }
    async fn purge(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db| {
            let tx = db.transaction()?;
            put(&tx, "purged", &log_id)?;
            tx.execute("DELETE FROM raft_log WHERE idx<=?1", [log_id.index])?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for Storage {
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> StoreResult<(Option<LogId<u64>>, Membership)> {
        self.run(|db| {
            Ok((
                get(db, "applied")?,
                get(db, "membership")?.unwrap_or_default(),
            ))
        })
        .await
    }

    async fn apply<I>(&mut self, entries: I) -> StoreResult<Vec<Answer>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.run(move |db| {
            let tx = db.transaction()?;
            let mut results = Vec::with_capacity(entries.len());
            if let Some(last) = entries.last() {
                put(&tx, "applied", &last.log_id)?;
            }
            for entry in entries {
                let answer = match entry.payload {
                    EntryPayload::Blank => Answer::ok(serde_json::Value::Null),
                    EntryPayload::Membership(m) => {
                        put(&tx, "membership", &Membership::new(Some(entry.log_id), m))?;
                        Answer::ok(serde_json::Value::Null)
                    }
                    EntryPayload::Normal(command) => store::apply(&tx, command)?,
                };
                results.push(answer);
            }
            tx.commit()?;
            Ok(results)
        })
        .await
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn begin_receiving_snapshot(&mut self) -> StoreResult<Box<tokio::fs::File>> {
        let file = self.run(|db| temporary_snapshot(db)).await?;
        Ok(Box::new(tokio::fs::File::from_std(file)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        received: Box<tokio::fs::File>,
    ) -> StoreResult<()> {
        let meta = meta.clone();
        let mut received = received.into_std().await;
        self.run(move |db| {
            received.rewind()?;
            let tx = db.transaction()?;
            snapshot::read(BufReader::new(&mut received), &tx)?;
            if let Some(id) = meta.last_log_id {
                put(&tx, "applied", &id)?;
            } else {
                tx.execute("DELETE FROM raft_meta WHERE key='applied'", [])?;
            }
            put(&tx, "membership", &meta.last_membership)?;

            received.rewind()?;
            let (id, mut file) = new_snapshot(&tx)?;
            std::io::copy(&mut received, &mut file)?;
            save_snapshot(tx, &meta, id, &file)?;
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> StoreResult<Option<Snapshot<TypeConfig>>> {
        let result = self
            .run(|db| {
                let Some(meta) = get(db, "snapshot_meta")? else {
                    return Ok(None);
                };
                let file = if let Some(id) = get(db, "snapshot_file")? {
                    File::open(snapshot_path(db, id)?)?
                } else {
                    // An upgraded voter may still have its previous snapshot in SQLite.
                    let row = db
                        .query_row(
                            "SELECT rowid FROM raft_meta WHERE key='snapshot'",
                            [],
                            |row| row.get(0),
                        )
                        .context("legacy snapshot data missing")?;
                    let mut blob = db.blob_open("main", "raft_meta", "value", row, true)?;
                    let mut file = temporary_snapshot(db)?;
                    std::io::copy(&mut blob, &mut file)?;
                    file.rewind()?;
                    file
                };
                Ok(Some((meta, file)))
            })
            .await?;
        Ok(result.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        }))
    }
}

const SNAPSHOT_PREFIX: &str = "raft.snapshot-";

fn snapshot_dir(db: &Connection) -> Result<&Path> {
    Path::new(
        db.path()
            .context("snapshot storage requires a database file")?,
    )
    .parent()
    .filter(|dir| !dir.as_os_str().is_empty())
    .context("snapshot database requires a data directory")
}

fn snapshot_path(db: &Connection, id: Uuid) -> Result<PathBuf> {
    Ok(snapshot_dir(db)?.join(format!("{SNAPSHOT_PREFIX}{id}")))
}

fn new_snapshot(db: &Connection) -> Result<(Uuid, File)> {
    let id = Uuid::new_v4();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(snapshot_path(db, id)?)?;
    Ok((id, file))
}

fn temporary_snapshot(db: &Connection) -> Result<File> {
    let (id, file) = new_snapshot(db)?;
    fs::remove_file(snapshot_path(db, id)?)?;
    Ok(file)
}

fn save_snapshot(tx: rusqlite::Transaction<'_>, meta: &Meta, id: Uuid, file: &File) -> Result<()> {
    let old = get::<Uuid>(&tx, "snapshot_file")?
        .map(|id| snapshot_path(&tx, id))
        .transpose()?;
    // Make the new file durable before publishing its reference. Retain the old file
    // until commit so a crash leaves the database pointing to a complete snapshot.
    file.sync_all()?;
    File::open(snapshot_dir(&tx)?)?.sync_all()?;
    put(&tx, "snapshot_meta", meta)?;
    put(&tx, "snapshot_file", &id)?;
    tx.execute("DELETE FROM raft_meta WHERE key='snapshot'", [])?;
    tx.commit()?;
    if let Some(old) = old
        && let Err(error) = fs::remove_file(&old)
    {
        eprintln!(
            "Could not remove superseded snapshot {}: {error}",
            old.display()
        );
    }
    Ok(())
}

// Snapshot columns are versioned with the binary. Cast to text so the same codec serves
// both strings and SQLite integers, including millisecond timestamps.
const SNAPSHOT_TABLES: &[(&str, &str)] = &[
    ("groups", "name,arn,created,tags"),
    ("deleting_groups", "name,requested"),
    ("schedules", "group_name,name,schedule,revision,next_at"),
    (
        "runs",
        "id,arn,revision,scheduled,available,target,phase,attempts,phase_attempts,lease,dlq_deadline,outcome,finished,error,message_id,target_error,retry_condition",
    ),
    ("attempts", "id,number,phase,started,finished,outcome,error"),
    (
        "tokens",
        "access,operation,token,fingerprint,expires,answer",
    ),
];

impl RaftSnapshotBuilder<TypeConfig> for Storage {
    async fn build_snapshot(&mut self) -> StoreResult<Snapshot<TypeConfig>> {
        let (meta, file) = self
            .run(|db| {
                let tx = db.transaction()?;
                let last_log_id = get::<LogId<u64>>(&tx, "applied")?;
                let meta = Meta {
                    last_log_id,
                    last_membership: get(&tx, "membership")?.unwrap_or_default(),
                    snapshot_id: format!(
                        "{}-{}",
                        last_log_id.map_or(0, |id| id.index),
                        Uuid::new_v4()
                    ),
                };
                let (id, mut file) = new_snapshot(&tx)?;
                snapshot::write(BufWriter::new(&mut file), &tx)?;
                save_snapshot(tx, &meta, id, &file)?;
                file.rewind()?;
                Ok((meta, file))
            })
            .await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::{StoreBuilder, Suite};

    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct Builder;

    impl StoreBuilder<TypeConfig, Storage, Storage, Scratch> for Builder {
        async fn build(&self) -> StoreResult<(Scratch, Storage, Storage)> {
            let path =
                std::env::temp_dir().join(format!("scheduler-raft-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&path).map_err(|e| storage_error(e.into()))?;
            let guard = Scratch(path);
            let storage =
                Storage(Database::open(&guard.0.join("raft.sqlite")).map_err(storage_error)?);
            Ok((guard, storage.clone(), storage))
        }
    }

    #[tokio::test]
    async fn large_snapshot_streams_and_reopens_without_a_sqlite_blob() {
        use rusqlite::limits::Limit;
        use tokio::io::AsyncReadExt;

        let (_source_dir, mut source, _) = Builder.build().await.unwrap();
        let (_dest_dir, mut dest, _) = Builder.build().await.unwrap();
        let seed = |db: &mut Connection| -> Result<()> {
            db.set_limit(Limit::SQLITE_LIMIT_LENGTH, 128 * 1024)?;
            Ok(())
        };
        source
            .run(move |db| {
                seed(db)?;
                for id in ["a", "b", "c"] {
                    db.execute(
                        "INSERT INTO tokens VALUES('account','op',?1,'hash',0,?2)",
                        params![id, "x".repeat(60_000)],
                    )?;
                }
                Ok(())
            })
            .await
            .unwrap();
        dest.run(seed).await.unwrap();

        let mut snapshot = source.build_snapshot().await.unwrap();
        let mut bytes = Vec::new();
        snapshot.snapshot.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.len() > 128 * 1024);
        // A reader from the preceding release still understands the payload.
        let legacy: std::collections::BTreeMap<String, Vec<Vec<Option<String>>>> =
            decode(&bytes).unwrap();
        assert_eq!(legacy["tokens"].len(), 3);
        assert_eq!(legacy["tokens"][0][5].as_ref().unwrap().len(), 60_000);

        let current = source.get_current_snapshot().await.unwrap().unwrap();
        dest.install_snapshot(&snapshot.meta, current.snapshot)
            .await
            .unwrap();
        let mut reopened = Storage::open(dest.0.clone()).await.unwrap();
        reopened
            .run(|db| {
                let saved: i64 =
                    db.query_row("SELECT sum(length(answer)) FROM tokens", [], |r| r.get(0))?;
                assert_eq!(saved, 180_000);
                assert!(get_bytes(db, "snapshot")?.is_none());
                let id: Uuid = get(db, "snapshot_file")?.unwrap();
                assert!(snapshot_path(db, id)?.is_file());
                Ok(())
            })
            .await
            .unwrap();
        let got = reopened.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(got.meta, snapshot.meta);
    }

    #[tokio::test]
    async fn legacy_snapshot_can_be_installed_then_is_replaced_atomically() {
        use tokio::io::AsyncWriteExt;

        let (_source_dir, mut source, _) = Builder.build().await.unwrap();
        let (_dest_dir, mut dest, _) = Builder.build().await.unwrap();
        let legacy = br#"{"attempts":[],"groups":[["default","test","5","[]"]],"runs":[],"schedules":[],"tokens":[]}"#;
        let meta = Meta {
            last_log_id: None,
            last_membership: Membership::default(),
            snapshot_id: "legacy".into(),
        };
        let meta_to_save = meta.clone();
        source
            .run(move |db| {
                put(db, "snapshot_meta", &meta_to_save)?;
                put_bytes(db, "snapshot", legacy)
            })
            .await
            .unwrap();
        let legacy = source.get_current_snapshot().await.unwrap().unwrap();
        dest.install_snapshot(&meta, legacy.snapshot).await.unwrap();
        let (kept_id, kept_path) = dest
            .run(|db| {
                let id = get(db, "snapshot_file")?.unwrap();
                Ok((id, snapshot_path(db, id)?))
            })
            .await
            .unwrap();
        let mut malformed = dest.begin_receiving_snapshot().await.unwrap();
        malformed.write_all(br#"{"groups":[]}"#).await.unwrap();
        assert!(dest.install_snapshot(&meta, malformed).await.is_err());
        dest.run(move |db| {
            assert_eq!(get::<Uuid>(db, "snapshot_file")?, Some(kept_id));
            let group: String = db.query_row("SELECT arn FROM groups", [], |r| r.get(0))?;
            assert_eq!(group, "test");
            Ok(())
        })
        .await
        .unwrap();
        dest.build_snapshot().await.unwrap();
        assert!(!kept_path.exists());
    }

    #[test]
    fn openraft_storage_conformance() {
        Suite::test_all(Builder).unwrap();
    }
}
