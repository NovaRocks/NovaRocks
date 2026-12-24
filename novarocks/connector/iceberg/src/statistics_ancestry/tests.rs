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

//! White-box tests: they observe which registration each consumer's lookup
//! selects, which SQL shows only through the resulting estimate.

mod reusable;

use std::collections::{BTreeSet, HashMap};

use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use super::{
    AncestorNdv, SketchScope, first_registered_statistics, observe_ancestor_ndv_from_metadata,
    resolve_summary_ndv_from_metadata, reusable_sketches,
};
use crate::fixtures::statistics::{
    linear, local_path, registration, schema, table_metadata, with_only_snapshots, with_parent,
};
use crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1;
use crate::iceberg::spec::{PrimitiveType, StatisticsFile, TableMetadata};

/// A linear chain 1..=len, newest last, plus any statistics registrations given.
fn chain(len: i64, statistics: Vec<StatisticsFile>) -> TableMetadata {
    table_metadata(
        "file:///statistics-ancestry-test",
        &[schema(&[(1, "id", PrimitiveType::Int)])],
        &linear(len),
        statistics,
    )
}

/// What the optimizer resolves with the whole history loaded.
fn optimizer(metadata: &TableMetadata, start: i64, wanted: &[i32]) -> HashMap<i32, AncestorNdv> {
    let wanted = wanted.iter().copied().collect();
    let observed = observe_ancestor_ndv_from_metadata(metadata, start, &wanted, true);
    assert!(observed.incomplete.is_empty());
    observed.resolved
}

fn summary(
    metadata: &TableMetadata,
    start: i64,
    wanted: &[i32],
) -> Result<HashMap<i32, u64>, ConnectorError> {
    let wanted = wanted.iter().copied().collect();
    resolve_summary_ndv_from_metadata(metadata, start, &wanted, || Ok(()))
}

fn measured(basis_snapshot_id: i64, ndv: f64) -> AncestorNdv {
    AncestorNdv {
        basis_snapshot_id,
        ndv,
    }
}

#[test]
fn an_empty_request_reads_nothing() {
    let metadata = chain(3, vec![registration(3, &[(1, Some("5"))])]);
    assert!(optimizer(&metadata, 3, &[]).is_empty());
}

#[test]
fn a_chain_without_statistics_files_resolves_nothing() {
    let metadata = chain(3, Vec::new());
    assert!(
        optimizer(&metadata, 3, &[1, 2]).is_empty(),
        "a column nobody analyzed is missing, not an error"
    );
}

/// The reason the search is per column: a recent statistics file covering
/// only field 7 must not hide field 5's statistics one snapshot further
/// back. First-file-wins would report field 5 as missing.
#[test]
fn a_recent_partial_file_does_not_mask_an_older_complete_one() {
    let metadata = chain(
        3,
        vec![
            registration(1, &[(5, Some("400")), (7, Some("100"))]),
            registration(3, &[(7, Some("900"))]),
        ],
    );
    assert_eq!(
        optimizer(&metadata, 3, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0)), (7, measured(3, 900.0))])
    );
}

#[test]
fn a_field_absent_from_every_ancestor_stays_unresolved() {
    let metadata = chain(3, vec![registration(2, &[(5, Some("50"))])]);
    assert_eq!(
        optimizer(&metadata, 3, &[5, 9]),
        HashMap::from([(5, measured(2, 50.0))]),
        "an unanalyzed column resolves to nothing rather than borrowing a value"
    );
}

/// Ordinary optimizer ancestry consumes the standard `ndv` property from
/// Iceberg metadata. The Puffin body may already have been moved or deleted
/// without turning a metadata-only planning lookup into object I/O.
#[test]
fn an_unreadable_body_is_not_opened_by_optimizer_ancestry() {
    let directory = tempfile::tempdir().unwrap();
    let mut vanished = registration(1, &[(5, Some("400"))]);
    vanished.statistics_path = local_path(directory.path(), "expired.puffin");
    let metadata = chain(3, vec![registration(3, &[(7, Some("100"))]), vanished]);
    assert_eq!(
        optimizer(&metadata, 3, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0)), (7, measured(3, 100.0))])
    );
}

#[test]
fn refs_need_history_only_for_unresolved_registered_theta_fields() {
    let full = chain(
        3,
        vec![
            registration(1, &[(5, Some("400")), (6, None)]),
            registration(3, &[(7, Some("900"))]),
        ],
    );
    let refs = with_only_snapshots(&full, &[3]);
    let wanted = BTreeSet::from([5, 6, 7, 9]);

    let observed = observe_ancestor_ndv_from_metadata(&refs, 3, &wanted, false);
    assert_eq!(observed.resolved, HashMap::from([(7, measured(3, 900.0))]));
    assert_eq!(
        observed.incomplete,
        BTreeSet::from([5]),
        "history cannot supply an NDV that field 6 never registered"
    );
    let completed = observe_ancestor_ndv_from_metadata(&full, 3, &wanted, true);
    assert_eq!(
        completed.resolved,
        HashMap::from([(5, measured(1, 400.0)), (7, measured(3, 900.0))])
    );
    assert!(completed.incomplete.is_empty());
}

/// A parent link names its snapshot even when that body is not loaded, so
/// statistics registered for it are still found.
#[test]
fn a_parent_known_only_by_id_still_supplies_its_registration() {
    let full = chain(
        3,
        vec![
            registration(1, &[(5, Some("400"))]),
            registration(2, &[(7, Some("900"))]),
        ],
    );
    let refs = with_only_snapshots(&full, &[3]);
    let observed = observe_ancestor_ndv_from_metadata(&refs, 3, &BTreeSet::from([5, 7]), false);
    assert_eq!(observed.resolved, HashMap::from([(7, measured(2, 900.0))]));
    assert_eq!(observed.incomplete, BTreeSet::from([5]));
}

#[test]
fn summary_recent_partial_file_does_not_mask_an_older_complete_file() {
    let metadata = chain(
        3,
        vec![
            registration(1, &[(5, Some("400")), (7, Some("100"))]),
            registration(3, &[(7, Some("900"))]),
        ],
    );
    assert_eq!(
        summary(&metadata, 3, &[5, 7]).unwrap(),
        HashMap::from([(5, 400), (7, 900)])
    );
}

/// History length is not a limit: every consumer sees the oldest registration.
#[test]
fn every_consumer_walks_the_whole_history() {
    let metadata = chain(70, vec![registration(1, &[(1, Some("100"))])]);
    assert_eq!(
        optimizer(&metadata, 70, &[1]),
        HashMap::from([(1, measured(1, 100.0))])
    );
    assert_eq!(
        summary(&metadata, 70, &[1]).unwrap(),
        HashMap::from([(1, 100)])
    );
    let reusable = reusable_sketches(
        &metadata,
        70,
        &BTreeSet::from([1]),
        metadata.current_schema(),
        SketchScope::History,
    );
    assert_eq!(reusable[&1].snapshot_id, 1);
}

/// `ndv` is optional. A registration without it answers no NDV question, and
/// must not hide an older one that does.
#[test]
fn a_registration_without_ndv_is_passed_over() {
    let metadata = chain(
        2,
        vec![
            registration(1, &[(5, Some("400"))]),
            registration(2, &[(5, None), (7, Some("900"))]),
        ],
    );
    assert_eq!(
        optimizer(&metadata, 2, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0)), (7, measured(2, 900.0))])
    );
    assert_eq!(
        summary(&metadata, 2, &[5, 7]).unwrap(),
        HashMap::from([(5, 400), (7, 900)])
    );
}

#[test]
fn summary_skips_absent_ndv_before_duplicate_column_validation() {
    let metadata = chain(1, vec![registration(1, &[(7, None), (7, Some("100"))])]);
    assert_eq!(
        summary(&metadata, 1, &[7]).unwrap(),
        HashMap::from([(7, 100)])
    );
    let invalid = chain(
        1,
        vec![registration(1, &[(7, Some("100")), (7, Some("101"))])],
    );
    assert_eq!(
        summary(&invalid, 1, &[7]).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn summary_ancestry_preserves_original_cancellation() {
    let metadata = chain(70, Vec::new());
    let original = ConnectorError::new(
        ConnectorErrorKind::Interrupted,
        "original summary cancelled",
    );
    let mut checks = 0;
    let error = resolve_summary_ndv_from_metadata(&metadata, 70, &BTreeSet::from([7]), || {
        checks += 1;
        if checks == 2 {
            Err(original.clone())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert_eq!(error, original);
}

/// A corrupt file is not used at all and ends the walk. The optimizer keeps what
/// newer snapshots supplied; `SHOW STATS` reports the corruption.
#[test]
fn a_corrupt_registration_ends_the_walk() {
    for corrupt in [
        registration(2, &[(5, Some("NaN"))]),
        registration(2, &[(5, Some("42.5"))]),
        registration(2, &[(5, Some(" 42"))]),
        registration(2, &[(5, Some("+42"))]),
        registration(2, &[(5, Some("-1"))]),
        registration(2, &[(5, Some(""))]),
        registration(2, &[(5, Some("9223372036854775808"))]),
        registration(2, &[(5, Some("42")), (5, Some("42"))]),
        registration(2, &[(6, Some("42")), (5, Some("NaN"))]),
    ] {
        let metadata = chain(
            3,
            vec![
                registration(1, &[(5, Some("400")), (6, Some("300"))]),
                corrupt,
                registration(3, &[(7, Some("900"))]),
            ],
        );
        assert_eq!(
            optimizer(&metadata, 3, &[5, 6, 7]),
            HashMap::from([(7, measured(3, 900.0))])
        );
        assert_eq!(
            summary(&metadata, 3, &[5, 6, 7]).unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
    }
}

#[test]
fn a_corrupt_entry_is_irrelevant_to_columns_already_found() {
    let metadata = chain(
        2,
        vec![
            registration(1, &[(5, Some("400")), (7, Some("NaN"))]),
            registration(2, &[(7, Some("900"))]),
        ],
    );
    assert_eq!(
        optimizer(&metadata, 2, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0)), (7, measured(2, 900.0))])
    );
    assert_eq!(
        summary(&metadata, 2, &[5, 7]).unwrap(),
        HashMap::from([(5, 400), (7, 900)])
    );
}

#[test]
fn a_sketch_over_several_fields_answers_for_none_of_them() {
    let mut combined = registration(2, &[(5, Some("9000")), (7, Some("900"))]);
    combined.blob_metadata[0].fields = vec![5, 7];
    let metadata = chain(2, vec![registration(1, &[(5, Some("400"))]), combined]);
    assert_eq!(
        optimizer(&metadata, 2, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0)), (7, measured(2, 900.0))])
    );
}

#[test]
fn a_blob_of_another_type_is_not_a_sketch() {
    let mut other = registration(2, &[(5, Some("9000"))]);
    other.blob_metadata[0].r#type = "another-type-v1".into();
    assert_ne!(other.blob_metadata[0].r#type, APACHE_DATASKETCHES_THETA_V1);
    let metadata = chain(2, vec![registration(1, &[(5, Some("400"))]), other]);
    assert_eq!(
        optimizer(&metadata, 2, &[5]),
        HashMap::from([(5, measured(1, 400.0))])
    );
}

/// Parent links in corrupt metadata can form a cycle; every walk still ends.
#[test]
fn a_cycle_of_parents_ends_every_walk() {
    let metadata = with_parent(&chain(3, vec![registration(1, &[(5, Some("400"))])]), 1, 3);
    assert_eq!(
        optimizer(&metadata, 3, &[5, 7]),
        HashMap::from([(5, measured(1, 400.0))])
    );
    assert_eq!(
        summary(&metadata, 3, &[5, 7]).unwrap(),
        HashMap::from([(5, 400)])
    );
    let empty = with_parent(&chain(3, Vec::new()), 1, 3);
    let nearest = first_registered_statistics(&empty, Some(3), || Ok::<(), ()>(())).unwrap();
    assert!(nearest.is_none());
}
