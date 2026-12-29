// SPDX-License-Identifier: Apache-2.0

//! Select the held process before launch, using only the Java file inventory.
//! The pressure fixture has twelve ranges. At least one of the three hosts
//! wins four, and three retained splits fill its 64 MiB window.
use super::connector::cache_affinity::{range_key, score};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) fn expected(case: &Value) -> Result<(usize, BTreeMap<String, usize>)> {
    let mut ranks = BTreeMap::new();
    let mut counts = [0; 3];
    for task in case["java_tasks"].as_array().context("pressure tasks")? {
        let start = task["split_start"].as_u64().context("first offset")?;
        let length = task["file_size"]
            .as_u64()
            .and_then(|n| n.checked_sub(start))
            .context("invalid pressure length")?;
        let key = range_key(task["path"].as_str().context("missing URI")?, start, length);
        let i = (0..3)
            .min_by_key(|i| (std::cmp::Reverse(score(&key, &format!("be-{i}"))), *i))
            .unwrap();
        ensure!(ranks.insert(key, i).is_none(), "duplicate pressure split");
        counts[i] += 1;
    }
    let held = counts
        .iter()
        .position(|n| *n >= 4)
        .context("no worker will overflow")?;
    Ok((held, ranks))
}
