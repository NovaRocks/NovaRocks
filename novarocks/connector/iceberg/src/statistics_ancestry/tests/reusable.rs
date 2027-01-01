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

//! Which earlier sketches a new statistics file may build on.

use std::collections::{BTreeMap, BTreeSet};

use super::super::{SketchScope, reusable_sketches};
use crate::fixtures::statistics::{
    SnapshotSpec, linear, registration, schema, table_metadata, with_only_snapshots,
};
use crate::iceberg::spec::{PrimitiveType, TableMetadata};

/// Each reusable field with the snapshot its sketch is registered on.
fn reusable(
    metadata: &TableMetadata,
    start: i64,
    fields: &[i32],
    scope: SketchScope,
) -> BTreeMap<i32, i64> {
    let fields: BTreeSet<i32> = fields.iter().copied().collect();
    reusable_sketches(metadata, start, &fields, scope)
        .into_iter()
        .map(|(field, sketch)| (field, sketch.snapshot_id))
        .collect()
}

fn two_columns() -> crate::iceberg::spec::Schema {
    schema(&[(1, "id", PrimitiveType::Int), (2, "k", PrimitiveType::Int)])
}

#[test]
fn a_registration_without_ndv_still_supplies_its_body() {
    let metadata = table_metadata(
        "file:///reusable",
        &[two_columns()],
        &linear(2),
        vec![
            registration(1, &[(1, Some("400"))]),
            registration(2, &[(1, None)]),
        ],
    );
    assert_eq!(
        reusable(&metadata, 2, &[1], SketchScope::History),
        BTreeMap::from([(1, 2)])
    );
}

#[test]
fn a_column_whose_type_changed_is_reusable() {
    let widened = schema(&[(1, "id", PrimitiveType::Int), (2, "k", PrimitiveType::Long)]);
    let snapshots = [
        SnapshotSpec::append(1, None),
        SnapshotSpec::append(2, Some(1)).with_schema(1),
    ];
    let metadata = table_metadata(
        "file:///reusable",
        &[two_columns(), widened],
        &snapshots,
        vec![registration(1, &[(1, Some("4")), (2, Some("4"))])],
    );
    assert_eq!(
        reusable(&metadata, 2, &[1, 2], SketchScope::History),
        BTreeMap::from([(1, 1), (2, 1)])
    );
}

/// The caller names the columns it needs. A registration can describe a column
/// that its snapshot was written without, or that the table has since dropped.
#[test]
fn a_registration_is_matched_by_field_id_alone() {
    let replaced = schema(&[(1, "id", PrimitiveType::Int), (3, "k", PrimitiveType::Int)]);
    let snapshots = [
        SnapshotSpec::append(1, None),
        SnapshotSpec::append(2, Some(1)).with_schema(1),
    ];
    let metadata = table_metadata(
        "file:///reusable",
        &[two_columns(), replaced],
        &snapshots,
        vec![registration(
            1,
            &[(1, Some("4")), (2, Some("4")), (3, Some("4"))],
        )],
    );
    assert_eq!(
        reusable(&metadata, 2, &[1, 2, 3], SketchScope::History),
        BTreeMap::from([(1, 1), (2, 1), (3, 1)])
    );
}

/// A search also visits the ID of an ancestor that is no longer loaded.
#[test]
fn a_registration_whose_snapshot_is_absent_is_not_reusable() {
    let full = table_metadata(
        "file:///reusable",
        &[two_columns()],
        &linear(2),
        vec![
            registration(1, &[(1, Some("4"))]),
            registration(2, &[(2, Some("4"))]),
        ],
    );
    assert_eq!(
        reusable(&full, 2, &[1, 2], SketchScope::History),
        BTreeMap::from([(1, 1), (2, 2)])
    );
    assert_eq!(
        reusable(
            &with_only_snapshots(&full, &[2]),
            2,
            &[1, 2],
            SketchScope::History
        ),
        BTreeMap::from([(2, 2)])
    );
}

/// The scope is the caller's decision, not a consequence of what was loaded.
#[test]
fn start_snapshot_scope_ignores_loaded_ancestors() {
    let metadata = table_metadata(
        "file:///reusable",
        &[two_columns()],
        &linear(2),
        vec![
            registration(1, &[(1, Some("4"))]),
            registration(2, &[(2, Some("4"))]),
        ],
    );
    assert_eq!(
        reusable(&metadata, 2, &[1, 2], SketchScope::StartSnapshot),
        BTreeMap::from([(2, 2)])
    );
    assert_eq!(
        reusable(&metadata, 2, &[1, 2], SketchScope::History),
        BTreeMap::from([(1, 1), (2, 2)])
    );
}

/// An old bad entry must not block today's write: columns found before it stay
/// reusable and the others count as having no sketch.
#[test]
fn a_corrupt_registration_keeps_what_was_found_before_it() {
    let metadata = table_metadata(
        "file:///reusable",
        &[two_columns()],
        &linear(2),
        vec![
            registration(1, &[(1, None), (1, None)]),
            registration(2, &[(2, None)]),
        ],
    );
    assert_eq!(
        reusable(&metadata, 2, &[1, 2], SketchScope::History),
        BTreeMap::from([(2, 2)])
    );
}
