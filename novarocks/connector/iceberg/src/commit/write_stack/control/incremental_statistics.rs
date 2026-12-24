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

//! Which columns an INSERT computes statistics for, and how its commit merges
//! them with earlier ones.
//! Design: ADR-0388 (docs/adr/ADR-0388-reuse-each-columns-nearest-ndv-sketch.md)
//!
//! The rows of one INSERT say nothing about the rest of the table. A new sketch
//! is therefore useful only where an earlier sketch of that column exists to
//! merge with, or where there are no earlier rows. Planning and commit find that
//! sketch by the same lookup, each against its own table metadata.

use std::collections::BTreeSet;

use bytes::Bytes;
use novarocks_connector_api::connector::StatisticsArtifactDraft;
use novarocks_connector_types::ConnectorError;

use super::{corrupt, normalized_theta_artifact};
use crate::commit::CommitOpKind;
use crate::commit::write_stack::domain::IcebergWriteCommitSession;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::TableMetadata;
use crate::statistics_ancestry::{SketchScope, reusable_sketches};
use crate::stats_loader::StatsLoader;

/// The columns one write session computes sketches for.
pub(super) enum ComputedColumns {
    /// There are no earlier rows to cover.
    All,
    Only(BTreeSet<i32>),
}

impl ComputedColumns {
    pub(super) fn includes(&self, field: i32) -> bool {
        match self {
            Self::All => true,
            Self::Only(fields) => fields.contains(&field),
        }
    }
}

/// A materialized view refresh loads only referenced snapshots, and what a
/// catalog adds to those varies. It looks at its base snapshot alone, so that a
/// refresh computes the same statistics whichever catalog holds the table.
pub(super) const fn sketch_scope(materialized_view: bool) -> SketchScope {
    if materialized_view {
        SketchScope::StartSnapshot
    } else {
        SketchScope::History
    }
}

/// Chooses the columns worth computing. A column left out does not enter the
/// execution plan at all.
pub(super) fn columns_to_compute(
    metadata: &TableMetadata,
    handle: &IcebergWriteCommitSession,
) -> ComputedColumns {
    let Some(base) = handle.table().base_snapshot_id() else {
        return ComputedColumns::All;
    };
    if handle.commit_op_kind() == CommitOpKind::FullRefresh || has_no_rows(metadata, base) {
        return ComputedColumns::All;
    }
    let schema = metadata.current_schema();
    let fields = schema.as_struct().fields().iter().map(|field| field.id);
    let scope = sketch_scope(handle.document_publication().is_some());
    ComputedColumns::Only(
        reusable_sketches(metadata, base, &fields.collect(), schema, scope)
            .into_keys()
            .collect(),
    )
}

/// The sketches this commit attempt may publish on its staged snapshot.
///
/// They are what the write computed when there are no earlier rows. Otherwise
/// each is merged with the column's nearest earlier sketch, found again in this
/// attempt's metadata; a column without one is not published.
pub(super) async fn artifacts_for_staged_metadata(
    metadata: &TableMetadata,
    file_io: &FileIO,
    target_ref: &str,
    op_kind: CommitOpKind,
    scope: SketchScope,
    current: Vec<StatisticsArtifactDraft>,
) -> Result<Vec<StatisticsArtifactDraft>, ConnectorError> {
    let snapshot = metadata
        .snapshot_for_ref(target_ref)
        .ok_or_else(|| corrupt("staged Iceberg snapshot is absent"))?;
    let Some(parent) = snapshot
        .parent_snapshot_id()
        .filter(|parent| op_kind != CommitOpKind::FullRefresh && !has_no_rows(metadata, *parent))
    else {
        return Ok(current);
    };
    let schema = snapshot
        .schema(metadata)
        .map_err(|error| corrupt(format!("resolve staged Iceberg statistics schema: {error}")))?;
    let fields = current
        .iter()
        .map(theta_field)
        .collect::<Result<BTreeSet<_>, _>>()?;
    let earlier = reusable_sketches(metadata, parent, &fields, &schema, scope);
    let bodies = StatsLoader::load_registered_blobs(&earlier, file_io)
        .await
        .map_err(corrupt)?;

    let mut merged = Vec::with_capacity(earlier.len());
    for artifact in current {
        let field = theta_field(&artifact)?;
        let (Some(sketch), Some(body)) = (earlier.get(&field), bodies.get(&field)) else {
            continue;
        };
        let body = novarocks_iceberg_functions::union_compact_theta([
            body.data(),
            artifact.body().as_ref(),
        ])
        .map_err(|error| {
            corrupt(format!(
                "merge Iceberg statistics file {} for field {field}: {error}",
                sketch.file.statistics_path
            ))
        })?;
        merged.push(normalized_theta_artifact(
            artifact.identity().clone(),
            Bytes::from(body),
        )?);
    }
    Ok(merged)
}

fn theta_field(artifact: &StatisticsArtifactDraft) -> Result<i32, ConnectorError> {
    match artifact.identity().input_fields() {
        [field] => Ok(*field),
        _ => Err(corrupt(
            "Iceberg Theta write artifact must identify exactly one field",
        )),
    }
}

fn has_no_rows(metadata: &TableMetadata, snapshot_id: i64) -> bool {
    metadata
        .snapshot_by_id(snapshot_id)
        .and_then(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get("total-records")
        })
        .and_then(|rows| rows.parse::<u64>().ok())
        == Some(0)
}
