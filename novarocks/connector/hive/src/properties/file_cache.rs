// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_config_value::{parse_data_size, parse_list};
use std::time::Duration;

#[derive(Clone, Debug)]
enum Pattern {
    All,
    Schema(String),
    Table(String, String),
}
impl Pattern {
    fn parse(key: &str, text: &str) -> Result<Self> {
        if text == "*" {
            return Ok(Self::All);
        }
        match text.trim_end_matches('.').split_once('.') {
            Some((db, name)) if !db.is_empty() && !name.is_empty() && !name.contains('.') => {
                Ok(if name == "*" {
                    Self::Schema(db.to_owned())
                } else {
                    Self::Table(db.to_owned(), name.to_owned())
                })
            }
            _ => anyhow::bail!("{key} requires *, schema.* or schema.table"),
        }
    }
    fn matches(&self, db: &str, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::Schema(schema) => schema == db,
            Self::Table(schema, table) => schema == db && table == name,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FileCacheSettings {
    pub(crate) ttl: Duration,
    pub(crate) shared_bytes: usize,
    pub(crate) query_bytes: usize,
    included: Vec<Pattern>,
    excluded: Vec<Pattern>,
}
impl FileCacheSettings {
    pub(super) fn parse(values: &BTreeMap<String, String>, ttl: Duration) -> Result<Self> {
        let patterns = |key: &str| {
            parse_list(values.get(key).map_or("", String::as_str))
                .into_iter()
                .map(|item| Pattern::parse(key, item))
                .collect::<Result<Vec<_>>>()
        };
        // Airlift resolves references before applying the legacy long setter.
        // HiveConfig budgets one KiB per entry for both legacy count settings.
        let size = |key: &str, count: &str, default: &str| -> Result<usize> {
            let bytes = match (values.get(key), values.get(count)) {
                (Some(_), Some(_)) => anyhow::bail!("Duplicate Hive property {key}"),
                (None, Some(text)) => text
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n >= 0)
                    .and_then(|n| n.checked_mul(1024))
                    .ok_or_else(|| anyhow::anyhow!("Invalid Hive cache size for {count}"))?
                    as u64,
                (value, None) => parse_data_size(value.map_or(default, String::as_str))
                    .map_err(|_| anyhow::anyhow!("Invalid Hive cache size for {key}"))?,
            };
            Ok(usize::try_from(bytes)?)
        };
        Ok(Self {
            ttl,
            shared_bytes: size(FILE_BYTES, FILE_COUNT, "1GB")?,
            query_bytes: size(QUERY_FILE_BYTES, QUERY_FILE_COUNT, "100MB")?,
            included: patterns(FILE_TABLES)?,
            excluded: patterns(FILE_EXCLUDED)?,
        })
    }

    pub(crate) fn enabled(&self, db: &str, table: &str) -> bool {
        self.included.iter().any(|p| p.matches(db, table))
            && !self.excluded.iter().any(|p| p.matches(db, table))
    }
}
