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

//! Finds each column's most recent Theta sketch by walking a snapshot's ancestry.
//! Design: ADR-0081 (docs/adr/ADR-0081-statistics-are-versioned-and-may-be-stale.md)
//! Design: ADR-0388 (docs/adr/ADR-0388-reuse-each-columns-nearest-ndv-sketch.md)
//!
//! Statistics are published against the snapshot they were measured on, and the
//! table keeps moving afterwards, so the newest statistics file is rarely the
//! one that covers the column you asked about. The search is therefore **per
//! column**: each field id independently takes the first ancestor that has a
//! sketch for it.
//!
//! Taking the first ancestor with *any* statistics file — what Trino and
//! StarRocks do — would let a recent single-column ANALYZE mask complete
//! statistics published one snapshot earlier. Every other column would report
//! as missing while its data sat one hop further back.
//!
//! Queries, `SHOW STATS`, INSERT and ANALYZE share this one walk. It reads table
//! metadata only and never opens a Puffin file.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::convert::Infallible;
use std::ops::ControlFlow;

use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1;
use crate::iceberg::spec::{BlobMetadata, Schema, StatisticsFile, TableMetadata};
use crate::snapshot_history::SnapshotHistory;
use crate::stats_loader::{NDV_PROPERTY, parse_ndv_property};

/// What the caller needs from a registered sketch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SketchNeed {
    /// The registered `ndv` number. Iceberg makes the property optional, so a
    /// registration without one is passed over.
    RegisteredNdv,
    /// The sketch itself, usable whether or not `ndv` was registered.
    Body,
}

/// How far back a search may look.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SketchScope {
    /// The starting snapshot and all of its ancestors.
    History,
    /// Only what is registered on the starting snapshot. Which ancestors a
    /// catalog returns varies, so a caller that must not depend on them says so.
    StartSnapshot,
}

/// Where one column's nearest sketch is registered.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RegisteredSketch<'a> {
    pub(crate) snapshot_id: i64,
    pub(crate) file: &'a StatisticsFile,
    pub(crate) blob: &'a BlobMetadata,
}

#[derive(Debug)]
enum StopReason {
    CorruptRegistration(String),
    SnapshotAbsent,
}

struct NearestSketches<'a> {
    found: BTreeMap<i32, (RegisteredSketch<'a>, Option<u64>)>,
    stopped_by: Option<StopReason>,
}

/// Visits the starting snapshot and its ancestors, newest first. Returns whether
/// the walk ended at a snapshot whose body the metadata does not hold; that
/// snapshot's id is still visited, because its statistics may be registered.
///
/// A chain visits each snapshot once, plus one id without a body. The bound only
/// ends a cycle in corrupt metadata; it is not a limit on history.
fn walk_ancestry<'a, E>(
    metadata: &'a TableMetadata,
    start: i64,
    mut active: impl FnMut() -> Result<(), E>,
    mut visit: impl FnMut(i64, Option<&'a StatisticsFile>) -> ControlFlow<()>,
) -> Result<bool, E> {
    let mut history = SnapshotHistory::new(metadata, start);
    for _ in 0..=metadata.snapshots().len() {
        let Some(snapshot_id) = history.next_id() else {
            break;
        };
        active()?;
        if visit(snapshot_id, metadata.statistics_for_snapshot(snapshot_id)).is_break() {
            break;
        }
        if history.next().is_none() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The one column a Theta blob describes. A blob over several fields estimates
/// their combinations, which is not the NDV of any one of them.
fn theta_field(blob: &BlobMetadata) -> Option<i32> {
    match blob.fields.as_slice() {
        [field] if blob.r#type == APACHE_DATASKETCHES_THETA_V1 => Some(*field),
        _ => None,
    }
}

fn nearest_sketches<'a, E>(
    metadata: &'a TableMetadata,
    start: i64,
    wanted: &BTreeSet<i32>,
    need: SketchNeed,
    scope: SketchScope,
    active: impl FnMut() -> Result<(), E>,
) -> Result<NearestSketches<'a>, E> {
    let mut found = BTreeMap::new();
    let mut stopped_by = None;
    if wanted.is_empty() {
        return Ok(NearestSketches { found, stopped_by });
    }
    let mut outstanding = wanted.clone();
    let reached_absent = walk_ancestry(metadata, start, active, |snapshot_id, file| {
        if let Some(file) = file {
            match registered_sketches(snapshot_id, file, &outstanding, need) {
                Ok(sketches) => {
                    outstanding.retain(|field| !sketches.contains_key(field));
                    found.extend(sketches);
                }
                Err(error) => {
                    stopped_by = Some(StopReason::CorruptRegistration(error));
                    return ControlFlow::Break(());
                }
            }
        }
        if outstanding.is_empty() || scope == SketchScope::StartSnapshot {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })?;
    if reached_absent {
        stopped_by = Some(StopReason::SnapshotAbsent);
    }
    Ok(NearestSketches { found, stopped_by })
}

/// Sketches one file registers for the columns still being looked for. Other
/// columns are not checked: a bad entry cannot affect a column found already.
fn registered_sketches<'a>(
    snapshot_id: i64,
    file: &'a StatisticsFile,
    outstanding: &BTreeSet<i32>,
    need: SketchNeed,
) -> Result<BTreeMap<i32, (RegisteredSketch<'a>, Option<u64>)>, String> {
    let mut sketches = BTreeMap::new();
    for blob in &file.blob_metadata {
        let Some(field) = theta_field(blob).filter(|field| outstanding.contains(field)) else {
            continue;
        };
        let ndv = match (need, blob.properties.get(NDV_PROPERTY)) {
            (SketchNeed::Body, _) => None,
            (SketchNeed::RegisteredNdv, None) => continue,
            (SketchNeed::RegisteredNdv, Some(rendered)) => Some(
                parse_ndv_property(rendered)
                    .map_err(|error| format!("Theta ndv for field {field} is invalid: {error}"))?,
            ),
        };
        let sketch = RegisteredSketch {
            snapshot_id,
            file,
            blob,
        };
        if sketches.insert(field, (sketch, ndv)).is_some() {
            return Err(format!(
                "statistics metadata contains duplicate Theta blobs for field {field}"
            ));
        }
    }
    Ok(sketches)
}

fn log_corrupt_registration(start: i64, stopped_by: Option<&StopReason>) {
    if let Some(StopReason::CorruptRegistration(error)) = stopped_by {
        tracing::warn!(
            snapshot_id = start,
            error = %error,
            "iceberg statistics registration is corrupt; stopping the ancestor walk",
        );
    }
}

fn uninterrupted<T>(result: Result<T, Infallible>) -> T {
    let Ok(value) = result;
    value
}

/// One column's NDV together with the snapshot it was measured on.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct AncestorNdv {
    pub(crate) basis_snapshot_id: i64,
    pub(crate) ndv: f64,
}

#[derive(Default)]
pub(crate) struct AncestorNdvObservation {
    pub(crate) resolved: HashMap<i32, AncestorNdv>,
    pub(crate) incomplete: BTreeSet<i32>,
}

/// Resolves the nearest NDV for each requested field id, for the optimizer.
///
/// A field with no sketch in the walked ancestry is absent from `resolved`: an
/// unanalyzed column is missing a statistic, not an error. A corrupt
/// registration ends the walk and keeps what was found before it. When the
/// history is not complete, `incomplete` reports the fields that might have an
/// NDV behind an omitted parent.
pub(crate) fn observe_ancestor_ndv_from_metadata(
    metadata: &TableMetadata,
    queried_snapshot: i64,
    wanted: &BTreeSet<i32>,
    complete_history: bool,
) -> AncestorNdvObservation {
    let nearest = uninterrupted(nearest_sketches(
        metadata,
        queried_snapshot,
        wanted,
        SketchNeed::RegisteredNdv,
        SketchScope::History,
        || Ok(()),
    ));
    log_corrupt_registration(queried_snapshot, nearest.stopped_by.as_ref());
    let resolved = nearest
        .found
        .into_iter()
        .filter_map(|(field, (sketch, ndv))| {
            Some((
                field,
                AncestorNdv {
                    basis_snapshot_id: sketch.snapshot_id,
                    ndv: ndv? as f64,
                },
            ))
        })
        .collect::<HashMap<_, _>>();
    let mut incomplete = BTreeSet::new();
    if !complete_history && matches!(nearest.stopped_by, Some(StopReason::SnapshotAbsent)) {
        incomplete.extend(
            metadata
                .statistics_iter()
                .flat_map(|file| &file.blob_metadata)
                .filter(|blob| blob.properties.contains_key(NDV_PROPERTY))
                .filter_map(theta_field)
                .filter(|field| wanted.contains(field) && !resolved.contains_key(field)),
        );
    }
    AncestorNdvObservation {
        resolved,
        incomplete,
    }
}

/// Resolves the nearest NDV for each requested field id, for `SHOW STATS`. It
/// answers by the same rule as the optimizer, but reports a corrupt registration
/// instead of leaving the affected columns empty.
pub(crate) fn resolve_summary_ndv_from_metadata(
    metadata: &TableMetadata,
    current_snapshot_id: i64,
    field_ids: &BTreeSet<i32>,
    active: impl FnMut() -> Result<(), ConnectorError>,
) -> Result<HashMap<i32, u64>, ConnectorError> {
    let nearest = nearest_sketches(
        metadata,
        current_snapshot_id,
        field_ids,
        SketchNeed::RegisteredNdv,
        SketchScope::History,
        active,
    )?;
    if let Some(StopReason::CorruptRegistration(error)) = nearest.stopped_by {
        return Err(ConnectorError::new(ConnectorErrorKind::CorruptData, error));
    }
    Ok(nearest
        .found
        .into_iter()
        .filter_map(|(field, (_, ndv))| Some((field, ndv?)))
        .collect())
}

/// Finds the earlier sketches a new statistics file may build on: the nearest one
/// for each field, when that field had the same type then as in `target`.
///
/// Only the nearest sketch is considered. One computed over another type hashes
/// equal values differently, and an older one would not cover the rows since.
/// A corrupt registration leaves the columns not yet found without a sketch, so
/// an old bad entry cannot block today's write.
pub(crate) fn reusable_sketches<'a>(
    metadata: &'a TableMetadata,
    start: i64,
    fields: &BTreeSet<i32>,
    target: &Schema,
    scope: SketchScope,
) -> BTreeMap<i32, RegisteredSketch<'a>> {
    let nearest = uninterrupted(nearest_sketches(
        metadata,
        start,
        fields,
        SketchNeed::Body,
        scope,
        || Ok(()),
    ));
    log_corrupt_registration(start, nearest.stopped_by.as_ref());
    nearest
        .found
        .into_iter()
        .filter_map(|(field, (sketch, _))| {
            let measured = metadata
                .snapshot_by_id(sketch.snapshot_id)?
                .schema(metadata)
                .ok()?;
            let same_type =
                measured.field_by_id(field)?.field_type == target.field_by_id(field)?.field_type;
            same_type.then_some((field, sketch))
        })
        .collect()
}

/// Find the nearest complete registered statistics file on one snapshot walk.
pub(crate) fn first_registered_statistics<E>(
    metadata: &TableMetadata,
    start: Option<i64>,
    active: impl FnMut() -> Result<(), E>,
) -> Result<Option<&StatisticsFile>, E> {
    let mut nearest = None;
    if let Some(start) = start {
        walk_ancestry(metadata, start, active, |_, file| {
            nearest = file;
            match file {
                Some(_) => ControlFlow::Break(()),
                None => ControlFlow::Continue(()),
            }
        })?;
    }
    Ok(nearest)
}

#[cfg(test)]
mod tests;
