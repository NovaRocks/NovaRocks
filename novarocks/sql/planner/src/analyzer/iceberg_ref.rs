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

//! Resolve Iceberg time-travel clauses + DML branch suffixes into a single
//! `IcebergRefBinding` that the read and commit paths consume.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use novarocks_sql_parser::ast::{Expr, LiteralKind, QueryPeriod, QueryPeriodRangeType};

use crate::analyze_error::AnalyzeError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergRefKind {
    Branch,
    Tag,
}

/// Immutable ref and snapshot facts projected by the application from a
/// provider table metadata object.  Time-travel analysis needs neither a
/// catalog handle nor Iceberg's metadata representation, so those remain on
/// the application side of the compiler boundary.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SqlIcebergRefMetadata {
    snapshot_ids: BTreeSet<i64>,
    history: Vec<SqlIcebergSnapshotLog>,
    refs: BTreeMap<String, SqlIcebergNamedRef>,
    current_snapshot_id: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlIcebergSnapshotLog {
    pub(crate) snapshot_id: i64,
    pub(crate) timestamp_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlIcebergNamedRef {
    pub(crate) snapshot_id: i64,
    pub(crate) kind: IcebergRefKind,
}

impl SqlIcebergRefMetadata {
    pub(crate) fn new(
        snapshot_ids: impl IntoIterator<Item = i64>,
        history: Vec<SqlIcebergSnapshotLog>,
        refs: BTreeMap<String, SqlIcebergNamedRef>,
        current_snapshot_id: Option<i64>,
    ) -> Self {
        Self {
            snapshot_ids: snapshot_ids.into_iter().collect(),
            history,
            refs,
            current_snapshot_id,
        }
    }

    pub(crate) fn has_snapshot(&self, snapshot_id: i64) -> bool {
        self.snapshot_ids.contains(&snapshot_id)
    }

    pub(crate) fn named_ref(&self, name: &str) -> Option<&SqlIcebergNamedRef> {
        self.refs.get(name)
    }

    pub(crate) fn snapshot_at_or_before(&self, timestamp_ms: i64) -> Option<i64> {
        novarocks_connector_types::snapshot_at_time(
            self.history
                .iter()
                .map(|entry| (entry.timestamp_ms, entry.snapshot_id)),
            timestamp_ms,
        )
    }

    pub(crate) fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
}

// ---------------------------------------------------------------------------
// DML branch/tag suffix helpers
// ---------------------------------------------------------------------------

/// The trailing suffix of a qualified table name that identifies a branch or tag.
///
/// `INSERT INTO t.branch_dev` → `Branch("dev")`.
/// `INSERT INTO t.tag_v1`     → `Tag("v1")`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergRefSuffix {
    Branch(String),
    Tag(String),
}

/// Inspect the trailing segment of a qualified table name.
///
/// If the last part matches `^branch_(.+)$`, strip that part and return
/// `(stripped_parts, Some(IcebergRefSuffix::Branch(name)))`.
/// If the last part matches `^tag_(.+)$`, return
/// `(stripped_parts, Some(IcebergRefSuffix::Tag(name)))`.
/// Otherwise return `(original_parts, None)` unchanged.
pub fn split_ref_suffix(parts: &[String]) -> (Vec<String>, Option<IcebergRefSuffix>) {
    if let Some(last) = parts.last() {
        if let Some(name) = last.strip_prefix("branch_")
            && !name.is_empty()
        {
            return (
                parts[..parts.len() - 1].to_vec(),
                Some(IcebergRefSuffix::Branch(name.to_string())),
            );
        }
        if let Some(name) = last.strip_prefix("tag_")
            && !name.is_empty()
        {
            return (
                parts[..parts.len() - 1].to_vec(),
                Some(IcebergRefSuffix::Tag(name.to_string())),
            );
        }
    }
    (parts.to_vec(), None)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergRefBinding {
    pub snapshot_id: i64,
    pub ref_name: Option<String>,
    pub ref_kind: Option<IcebergRefKind>,
}

impl IcebergRefBinding {
    pub(crate) const fn read_selection(&self) -> crate::planner::table::SqlMvReadSelection {
        use crate::planner::table::SqlMvReadSelection;
        match self.ref_kind {
            Some(IcebergRefKind::Branch) => SqlMvReadSelection::Branch,
            Some(IcebergRefKind::Tag) => SqlMvReadSelection::Tag,
            None => SqlMvReadSelection::Snapshot,
        }
    }

    pub fn ref_repr(&self) -> String {
        match (&self.ref_name, &self.ref_kind) {
            (Some(name), Some(IcebergRefKind::Branch)) => format!("branch '{name}'"),
            (Some(name), Some(IcebergRefKind::Tag)) => format!("tag '{name}'"),
            (Some(name), None) => format!("ref '{name}'"),
            (None, _) => format!("snapshot {}", self.snapshot_id),
        }
    }
}

impl fmt::Display for IcebergRefBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.ref_repr())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDmlTarget {
    pub read_binding: IcebergRefBinding,
    pub write_ref: String,
}

/// An exact parsed request, before catalog admission freezes its snapshot.
/// Syntax locations stay on the original QueryPeriod, not in this memo key.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum SqlTimeTravelSelection {
    SnapshotId(i64),
    NamedReference(String),
    TimestampMillis(i64),
}

pub fn query_period_end(period: &QueryPeriod) -> Result<&Expr, AnalyzeError> {
    if period.start.is_some() {
        return Err(AnalyzeError::unsupported_query_shape(
            "query period start bounds are not supported",
            period.span,
        ));
    }
    period.end.as_deref().ok_or_else(|| {
        AnalyzeError::unsupported_query_shape(
            "query period requires an end expression",
            period.span,
        )
    })
}

pub(crate) fn version_selection(
    version: &QueryPeriod,
) -> Result<SqlTimeTravelSelection, AnalyzeError> {
    match version.range_type {
        QueryPeriodRangeType::Version => match query_period_end(version)? {
            Expr::Literal(literal) => match &literal.kind {
                LiteralKind::Long { parsed_value, .. } => {
                    Ok(SqlTimeTravelSelection::SnapshotId(*parsed_value))
                }
                LiteralKind::String(s) => Ok(SqlTimeTravelSelection::NamedReference(s.clone())),
                other => Err(AnalyzeError::invalid_literal(
                    format!(
                        "iceberg time travel: phase 1 only accepts literal snapshot id or ref name for VERSION AS OF; got value: {other:?}"
                    ),
                    literal.span,
                )),
            },
            other => Err(AnalyzeError::invalid_argument(
                format!(
                    "iceberg time travel: phase 1 only accepts literal snapshot id or ref name for VERSION AS OF; got expression: {other:?}"
                ),
                other.span(),
            )),
        },
        QueryPeriodRangeType::Timestamp => Err(AnalyzeError::internal(
            "Timestamp pointer requires the original statement evaluation",
        )),
    }
}

pub(crate) fn resolve_read_binding(
    selection: &SqlTimeTravelSelection,
    metadata: &SqlIcebergRefMetadata,
    fully_qualified_name: &str,
    span: novarocks_sql_parser::Span,
) -> Result<IcebergRefBinding, AnalyzeError> {
    match selection.clone() {
        SqlTimeTravelSelection::SnapshotId(snapshot_id) => {
            if !metadata.has_snapshot(snapshot_id) {
                return Err(AnalyzeError::invalid_argument(
                    format!(
                        "iceberg time travel: snapshot {snapshot_id} not found in {fully_qualified_name}"
                    ),
                    span,
                ));
            }
            Ok(IcebergRefBinding {
                snapshot_id,
                ref_name: None,
                ref_kind: None,
            })
        }
        SqlTimeTravelSelection::NamedReference(name) => {
            let reference_span = span;
            let entry = metadata.named_ref(&name).ok_or_else(|| {
                AnalyzeError::invalid_argument(
                    format!(
                        "iceberg time travel: ref '{name}' not found in {fully_qualified_name}"
                    ),
                    reference_span,
                )
            })?;
            Ok(IcebergRefBinding {
                snapshot_id: entry.snapshot_id,
                ref_name: Some(name),
                ref_kind: Some(entry.kind.clone()),
            })
        }
        SqlTimeTravelSelection::TimestampMillis(ts_ms) => {
            find_snapshot_at_or_before(metadata, ts_ms, fully_qualified_name, span)
        }
    }
}

/// Find the latest snapshot whose `timestamp_ms` ≤ `ts_ms` in the snapshot log.
fn find_snapshot_at_or_before(
    metadata: &SqlIcebergRefMetadata,
    ts_ms: i64,
    fully_qualified_name: &str,
    span: novarocks_sql_parser::Span,
) -> Result<IcebergRefBinding, AnalyzeError> {
    match metadata.snapshot_at_or_before(ts_ms) {
        Some(snapshot_id) => Ok(IcebergRefBinding {
            snapshot_id,
            ref_name: None,
            ref_kind: None,
        }),
        None => Err(AnalyzeError::invalid_argument(
            format!(
                "iceberg time travel: no snapshot at or before timestamp {ts_ms} in {fully_qualified_name}"
            ),
            span,
        )),
    }
}

#[cfg(test)]
mod tests;
