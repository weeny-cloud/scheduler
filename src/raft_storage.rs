use crate::store::{self, Answer, Command, Database, decode, encode};
use anyhow::Result;
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
    Vote,
    storage::{LogFlushed, RaftLogStorage, RaftStateMachine},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    io::Cursor,
    ops::{Bound, RangeBounds},
};

openraft::declare_raft_types!(pub TypeConfig: D = Command, R = Answer);

pub type Raft = openraft::Raft<TypeConfig>;
type Membership = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type StoreResult<T> = Result<T, StorageError<u64>>;
type Table = Vec<Vec<Option<String>>>;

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
    async fn begin_receiving_snapshot(&mut self) -> StoreResult<Box<Cursor<Vec<u8>>>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> StoreResult<()> {
        let meta = meta.clone();
        let data = snapshot.into_inner();
        self.run(move |db| {
            let tables: BTreeMap<String, Table> = decode(&data)?;
            let tx = db.transaction()?;
            for (table, columns) in SNAPSHOT_TABLES {
                let rows = tables
                    .get(*table)
                    .ok_or_else(|| anyhow::anyhow!("snapshot is missing {table}"))?;
                tx.execute(&format!("DELETE FROM {table}"), [])?;
                let placeholders = vec!["?"; columns.split(',').count()].join(",");
                let mut stmt = tx.prepare(&format!(
                    "INSERT INTO {table}({columns}) VALUES({placeholders})"
                ))?;
                for row in rows {
                    stmt.execute(rusqlite::params_from_iter(row))?;
                }
            }
            if let Some(id) = meta.last_log_id {
                put(&tx, "applied", &id)?;
            } else {
                tx.execute("DELETE FROM raft_meta WHERE key='applied'", [])?;
            }
            put(&tx, "membership", &meta.last_membership)?;
            put(&tx, "snapshot_meta", &meta)?;
            put_bytes(&tx, "snapshot", &data)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> StoreResult<Option<Snapshot<TypeConfig>>> {
        self.run(|db| {
            let Some(meta) = get(db, "snapshot_meta")? else {
                return Ok(None);
            };
            let data = get_bytes(db, "snapshot")?
                .ok_or_else(|| anyhow::anyhow!("snapshot data missing"))?;
            Ok(Some(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(data)),
            }))
        })
        .await
    }
}

// Snapshot columns are versioned with the binary. Cast to text so the same codec serves
// both strings and SQLite integers, including millisecond timestamps.
const SNAPSHOT_TABLES: &[(&str, &str)] = &[
    ("groups", "name,arn,created,tags"),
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
        self.run(|db| {
            let tx = db.transaction()?;
            let last_log_id = get::<LogId<u64>>(&tx, "applied")?;
            let meta = Meta {
                last_log_id,
                last_membership: get(&tx, "membership")?.unwrap_or_default(),
                snapshot_id: format!(
                    "{}-{}",
                    last_log_id.map_or(0, |id| id.index),
                    uuid::Uuid::new_v4()
                ),
            };
            let mut tables = BTreeMap::new();
            for (table, columns) in SNAPSHOT_TABLES {
                let cast = columns
                    .split(',')
                    .map(|column| format!("CAST({column} AS TEXT)"))
                    .collect::<Vec<_>>()
                    .join(",");
                let mut stmt = tx.prepare(&format!("SELECT {cast} FROM {table}"))?;
                let count = stmt.column_count();
                let rows = stmt
                    .query_map([], |row| {
                        (0..count)
                            .map(|i| row.get(i))
                            .collect::<rusqlite::Result<_>>()
                    })?
                    .collect::<rusqlite::Result<Table>>()?;
                tables.insert(*table, rows);
            }
            let data = encode(&tables)?;
            put(&tx, "snapshot_meta", &meta)?;
            put_bytes(&tx, "snapshot", &data)?;
            tx.commit()?;
            Ok(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(data)),
            })
        })
        .await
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

    #[test]
    fn openraft_storage_conformance() {
        Suite::test_all(Builder).unwrap();
    }
}
