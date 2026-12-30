// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::super::physical_table::{Cell, Compaction, PhysicalTable, Row, TableReader};
use super::{ManagedMvRestFixture, ScenarioContext};
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::path::Path;

// The independent VARCHAR hash vectors for east and west-1 share Iceberg bucket 5.
pub(in crate::scenarios::mv_recovery) const COMPACTION_COLD_KEY: &str = "west-1";

pub(in crate::scenarios::mv_recovery) struct CompactionOracle<'a> {
    pub state: &'a str,
    pub result: &'a str,
    /// The compaction that produced the T snapshot B applied its change to.
    pub compaction: &'a Compaction,
    pub applied_state: i64,
    pub result_snapshot: i64,
    pub count_column: &'a str,
    pub cold_key: &'a str,
    pub east_count: i64,
    pub east_total: i64,
    pub west_count: i64,
    pub west_total: i64,
}

/// Prove from the stored files that the applied T withdrew exactly the
/// compacted east row, and that S holds the matching complete bag.
pub(in crate::scenarios::mv_recovery) fn prove_positions(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    point: CompactionOracle<'_>,
    artifacts: &Path,
) -> Result<String> {
    let tables = TableReader::new(fixture);
    let proof = prove(context, &tables, &point);
    std::fs::write(
        artifacts.join("position-proof.json"),
        serde_json::to_vec_pretty(&json!({
            "compaction": point.compaction,
            "applied_state": point.applied_state,
            "result_snapshot": point.result_snapshot,
            "position": proof.as_ref().ok(),
            "failure": proof.as_ref().err().map(|error| format!("{error:#}")),
        }))?,
    )?;
    proof.context("independent position and pinned S proof")
}

fn prove(
    context: &ScenarioContext,
    tables: &TableReader,
    point: &CompactionOracle<'_>,
) -> Result<String> {
    let CompactionOracle {
        compaction,
        applied_state,
        result_snapshot,
        count_column,
        cold_key,
        ..
    } = *point;
    let (old_state, compacted_state) = (compaction.before, compaction.after);
    let mut originals = compaction
        .original_groups
        .iter()
        .filter(|row| row.cells[0] == Cell::text("east"));
    let original = originals.next().context("no original east group")?;
    ensure!(
        originals.next().is_none(),
        "more than one original east group"
    );

    let table = tables.open(context, "ns", point.state)?;
    table.require_window(applied_state, compacted_state)?;
    if table.has_snapshot(old_state) {
        let [east, _] = groups(&table, old_state, cold_key)?;
        ensure!(
            (&east.file, east.position) == (&original.file, original.position),
            "retained T changed the sampled position"
        );
    }
    let [east, survivor] = groups(&table, compacted_state, cold_key)?;
    ensure!(
        original.file != east.file,
        "the rewrite did not move the east group to a new data file"
    );
    let (hash, survivor_hash) = (east.cells[1].as_long()?, survivor.cells[1].as_long()?);
    ensure!(
        format!("{hash:016x}") == "e5c9803a9df78bba"
            && format!("{survivor_hash:016x}") == "931120c189c39246"
            && iceberg_bucket(hash, 16) == 5
            && iceberg_bucket(survivor_hash, 16) == 5,
        "the compacted groups did not preserve the independent same-bucket hash vectors"
    );
    ensure!(
        survivor.file == east.file && survivor.position != east.position,
        "the compaction did not put both distinct groups into the same physical file"
    );

    // B withdraws east from the compacted file and adds its successor row.
    let [_, retained] = groups(&table, applied_state, cold_key)?;
    ensure!(
        retained == survivor,
        "B did not retain the unaffected group at the same compacted physical position"
    );
    let applied = table.files(applied_state)?;
    let compacted_file = applied
        .get(&east.file)
        .context("B retired the compacted file that still holds the unaffected group")?;
    let [vector] = compacted_file.deletes.as_slice() else {
        anyhow::bail!("B did not publish one position proof for the compacted east file");
    };
    let vector = &vector.file;
    let deleted = table.deleted_positions(compacted_file)?;
    ensure!(
        deleted.cardinality() == 1 && deleted.contains(east.position),
        "B's actual DV does not delete exactly the compacted east position"
    );
    let position = format!(
        "NOVAROCKS_T_DV_EXACT parent={compacted_state} applied={applied_state} file={} position={} survivor_position={} prior_file={} prior_position={} puffin={} offset={} length={}",
        east.file,
        east.position,
        survivor.position,
        original.file,
        original.position,
        vector.file_path(),
        vector
            .content_offset()
            .context("B's Puffin has no blob offset")?,
        vector
            .content_size_in_bytes()
            .context("B's Puffin has no blob length")?,
    );

    let result = tables.open(context, "ns", point.result)?;
    result.require_head(result_snapshot)?;
    let columns = ["region", count_column, "total"];
    if count_column == "orders" {
        let mut rows = result.rows(result.parent(result_snapshot)?, &columns)?;
        rows.retain(|row| row.cells[0] == Cell::text("east"));
        let [previous] = rows.as_slice() else {
            anyhow::bail!("the previous S does not hold exactly one east row: {rows:?}");
        };
        ensure!(previous.cells[1..] == [Cell::Long(2), Cell::Decimal(38, 0, 30)]);
        if let Some(file) = result.files(result_snapshot)?.get(&previous.file) {
            ensure!(
                result.deleted_positions(file)?.contains(previous.position),
                "S did not withdraw its own previous east position"
            );
        }
    }
    let visible = result.bag(result_snapshot, &columns)?;
    let row = |key, count, total| {
        vec![
            Cell::text(key),
            Cell::Long(count),
            Cell::Decimal(38, 0, i128::from(total)),
        ]
    };
    ensure!(
        visible
            == [
                row("east", point.east_count, point.east_total),
                row(cold_key, point.west_count, point.west_total),
            ],
        "the independently pinned S bag differs: {visible:?}"
    );
    Ok(position)
}

/// The east row and the cold row, which must be the only two rows of T.
fn groups(table: &PhysicalTable, snapshot: i64, cold_key: &str) -> Result<[Row; 2]> {
    let mut rows = table.rows(snapshot, &["_mv_key_0", "_mv_group_hash"])?;
    rows.sort();
    let rows = <[Row; 2]>::try_from(rows).map_err(|rows| {
        anyhow::anyhow!("T snapshot {snapshot} does not hold two groups: {rows:?}")
    })?;
    ensure!(
        rows[0].cells[0] == Cell::text("east") && rows[1].cells[0] == Cell::text(cold_key),
        "T snapshot {snapshot} did not contain exactly one of each expected group"
    );
    Ok(rows)
}

/// The Iceberg bucket transform of a BIGINT: 32-bit Murmur3 with seed zero over
/// its little-endian bytes, without the sign bit, modulo the bucket count.
fn iceberg_bucket(value: i64, buckets: i32) -> i32 {
    let mut hash = 0_u32;
    // The low word comes first in little-endian order.
    let bits = value.cast_unsigned();
    for word in [bits as u32, (bits >> 32) as u32] {
        hash ^= word
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593);
        hash = hash
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    hash ^= 8;
    hash = (hash ^ (hash >> 16)).wrapping_mul(0x85eb_ca6b);
    hash = (hash ^ (hash >> 13)).wrapping_mul(0xc2b2_ae35);
    hash ^= hash >> 16;
    (hash & 0x7fff_ffff).cast_signed() % buckets
}
