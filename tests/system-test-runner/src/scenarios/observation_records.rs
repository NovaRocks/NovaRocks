// SPDX-License-Identifier: Apache-2.0
//! Read selected role markers without changing their original field values.
use anyhow::{Context, Result};
use serde_json::{Value, json};

pub(super) fn records(log: &str, markers: &[&str]) -> Vec<Value> {
    log.lines()
        .filter_map(|line| {
            let mut parts = line.split_ascii_whitespace();
            let marker = parts.next()?;
            if !markers.contains(&marker) {
                return None;
            }
            let mut fields = json!({"marker":marker});
            for field in parts {
                if let Some((key, value)) = field.split_once('=') {
                    fields[key] = json!(value);
                }
            }
            Some(fields)
        })
        .collect()
}

pub(super) fn num(row: &Value, key: &str) -> Result<u64> {
    row[key]
        .as_u64()
        .or_else(|| row[key].as_str()?.parse().ok())
        .with_context(|| format!("missing {key} in {row}"))
}
