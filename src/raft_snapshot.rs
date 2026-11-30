use super::SNAPSHOT_TABLES;
use anyhow::Result;
use rusqlite::{Connection, Statement, params_from_iter};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use std::{
    fmt,
    io::{Read, Write},
};

// Match the legacy JSON object of table names and arrays of text-or-null rows.
// Serialize and install one row at a time so history size does not bound the heap.
pub(super) fn write(mut output: impl Write, db: &Connection) -> Result<()> {
    output.write_all(b"{")?;
    for (index, (table, columns)) in SNAPSHOT_TABLES.iter().enumerate() {
        if index != 0 {
            output.write_all(b",")?;
        }
        serde_json::to_writer(&mut output, table)?;
        output.write_all(b":[")?;
        let columns = columns
            .split(',')
            .map(|col| format!("CAST({col} AS TEXT)"))
            .collect::<Vec<_>>();
        let mut stmt = db.prepare(&format!("SELECT {} FROM {table}", columns.join(",")))?;
        let mut rows = stmt.query([])?;
        let mut first = true;
        while let Some(row) = rows.next()? {
            if !first {
                output.write_all(b",")?;
            }
            first = false;
            let values = (0..columns.len())
                .map(|i| row.get::<_, Option<String>>(i))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            serde_json::to_writer(&mut output, &values)?;
        }
        output.write_all(b"]")?;
    }
    output.write_all(b"}")?;
    output.flush()?;
    Ok(())
}

pub(super) fn read(input: impl Read, db: &Connection) -> Result<()> {
    let mut json = serde_json::Deserializer::from_reader(input);
    de::Deserializer::deserialize_map(&mut json, Tables(db))?;
    json.end()?;
    Ok(())
}

struct Tables<'a>(&'a Connection);

impl<'de> Visitor<'de> for Tables<'_> {
    type Value = ();

    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("an object containing all scheduler snapshot tables")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut seen = [false; SNAPSHOT_TABLES.len()];
        while let Some(key) = map.next_key::<String>()? {
            let (i, (table, columns)) = SNAPSHOT_TABLES
                .iter()
                .enumerate()
                .find(|(_, (table, _))| key == *table)
                .ok_or_else(|| de::Error::custom(format!("unknown snapshot table {key}")))?;
            if std::mem::replace(&mut seen[i], true) {
                return Err(de::Error::duplicate_field(table));
            }
            self.0
                .execute(&format!("DELETE FROM {table}"), [])
                .map_err(de::Error::custom)?;
            let placeholders = vec!["?"; columns.split(',').count()].join(",");
            let mut stmt = self
                .0
                .prepare(&format!(
                    "INSERT INTO {table}({columns}) VALUES({placeholders})"
                ))
                .map_err(de::Error::custom)?;
            map.next_value_seed(Rows(&mut stmt))?;
        }
        for ((table, _), present) in SNAPSHOT_TABLES.iter().zip(seen) {
            if !present {
                if *table == "deleting_groups" {
                    self.0
                        .execute("DELETE FROM deleting_groups", [])
                        .map_err(de::Error::custom)?;
                } else {
                    return Err(de::Error::missing_field(table));
                }
            }
        }
        Ok(())
    }
}

struct Rows<'a, 'db>(&'a mut Statement<'db>);

impl<'de> DeserializeSeed<'de> for Rows<'_, '_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Rows<'_, '_> {
    type Value = ();

    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("an array of scheduler snapshot rows")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while let Some(row) = seq.next_element::<Vec<Option<String>>>()? {
            self.0
                .execute(params_from_iter(row))
                .map_err(de::Error::custom)?;
        }
        Ok(())
    }
}
