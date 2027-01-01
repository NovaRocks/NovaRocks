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

// The shared planner views are private to the Iceberg split source.

use novarocks_connector_api::connector::read_stack::{ConnectorSplit, SchemaTableName};
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_connector_types::{ConnectorValue, ConnectorValueType, Domain, ValueSet};

use crate::iceberg::spec::{Literal as IcebergLiteral, PartitionSpec, Struct};
use crate::typed_read::change_window::{IcebergChangeSide, IcebergChangeWindowHandleParams};
use crate::typed_read::split::IcebergDeleteFileContent;
use crate::typed_read::table_handle::tests::{
    identity_partition_spec, partitioned_schema, table_handle_params,
};

use super::*;

fn read_file(path: &str, size: i64, record_count: i64) -> IcebergReadFile {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let values = Struct::from_iter([Some(IcebergLiteral::string("emea"))]);
    read_partitioned_file(path, size, record_count, &schema, &spec, values)
}

fn read_partitioned_file(
    path: &str,
    size: i64,
    record_count: i64,
    schema: &crate::iceberg::spec::Schema,
    spec: &PartitionSpec,
    values: Struct,
) -> IcebergReadFile {
    use crate::delete_semantics::*;
    let domain = test_read_domain(schema, std::slice::from_ref(spec), 11);
    let data = DataFileFact::try_new(
        path,
        DataSequenceNumber::try_new(9).unwrap(),
        TypedPartition::bind(spec, schema, &values).unwrap(),
        record_count as u64,
        FileMetrics::default(),
    )
    .unwrap();
    let index =
        DeleteCandidateIndex::try_new(domain, DeleteObservation::from_manifests([]).unwrap())
            .unwrap();
    IcebergReadFile {
        path: path.to_string(),
        size,
        record_count: Some(record_count),
        column_stats: None,
        partition_spec_id: Some(spec.spec_id()),
        partition_key: None,
        partition_values: Some(values),
        manifest_path: Some("m0.avro".to_string()),
        first_row_id: Some(500),
        data_sequence_number: Some(9),
        added_snapshot_id: Some(47),
        manifest: std::sync::Arc::new(crate::read_model::IcebergDataFileMetadata {
            file_format: crate::iceberg::spec::DataFileFormat::Parquet,
            split_offsets: Vec::new(),
            key_metadata: Vec::new(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
        }),
        deletes: index
            .for_data(&data)
            .unwrap()
            .load_view(StatisticsPolicy::Disabled),
    }
}

fn planned(read_file: IcebergReadFile) -> IcebergPlannedDataFile {
    IcebergPlannedDataFile {
        read_file,
        file_format: IcebergFileFormat::Parquet,
        split_offsets: Vec::new(),
        key_metadata: Vec::new(),
        file_statistics_domain: TupleDomain::all(),
        decryption_data: None,
    }
}

/// Test input shorthand is converted through the same pure candidate index.
fn attach_test_delete(
    read: &mut IcebergReadFile,
    delete: IcebergReadDeleteFile,
    facts: IcebergDeleteFileFacts,
) {
    use crate::delete_semantics::*;
    let kind = match &delete.kind {
        IcebergReadDeleteKind::Equality { equality_field_ids } => DeleteKind::Equality(
            EqualityFieldGroup::bind(equality_field_ids, &partitioned_schema()).unwrap(),
        ),
        IcebergReadDeleteKind::Position
            if delete.file_format == IcebergReadDeleteFormat::Puffin =>
        {
            DeleteKind::DeletionVector {
                exact_target: delete.referenced_data_file.clone().unwrap().into(),
            }
        }
        IcebergReadDeleteKind::Position => DeleteKind::Position {
            exact_target: delete.referenced_data_file.clone().map(Into::into),
        },
    };
    let address = if delete.file_format == IcebergReadDeleteFormat::Puffin {
        DeleteContentAddress::puffin(
            delete.path.as_str(),
            delete.content_offset.unwrap(),
            delete.content_size_in_bytes.unwrap(),
            delete.length.unwrap() as u64,
        )
    } else {
        DeleteContentAddress::file(delete.path.as_str())
    }
    .unwrap();
    let fact = DeleteFact::try_new(DeleteFactParams {
        address,
        kind,
        sequence: DataSequenceNumber::try_new(delete.sequence_number.unwrap()).unwrap(),
        partition: read.logical_delete_set().data().partition().clone(),
        read: DeleteReadFacts {
            format: if delete.file_format == IcebergReadDeleteFormat::Puffin {
                DeleteFormat::Puffin
            } else {
                DeleteFormat::Parquet
            },
            record_count: facts.record_count as u64,
            file_size: delete.length.unwrap() as u64,
            key_metadata: std::sync::Arc::from([]),
        },
        metrics: FileMetrics::default(),
    })
    .unwrap();
    let observation = DeleteObservation::from_normalized_recall(
        read.logical_delete_set()
            .members()
            .cloned()
            .chain(std::iter::once(std::sync::Arc::new(fact))),
    )
    .unwrap();
    let index = DeleteCandidateIndex::try_new(read.read_domain().clone(), observation).unwrap();
    read.deletes = index
        .for_data(read.logical_delete_set().data())
        .unwrap()
        .load_view(StatisticsPolicy::Disabled);
}

fn handle_with(
    target_size: Option<u64>,
    projected: BTreeSet<IcebergColumnHandle>,
) -> IcebergTableHandle {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let mut params = table_handle_params(&schema, Some(&spec));
    params.projected_columns = projected;
    if let Some(target_size) = target_size {
        params.storage_properties.insert(
            READ_SPLIT_TARGET_SIZE_PROPERTY.to_string(),
            target_size.to_string(),
        );
    }
    IcebergTableHandle::try_new(params).expect("table handle")
}

fn split_source_for(
    handle: &IcebergTableHandle,
    files: Vec<IcebergPlannedDataFile>,
) -> IcebergSplitEnumerator {
    IcebergSplitEnumerator::try_new(
        handle,
        files,
        IcebergSplitEnumeratorOptions::default(),
        false,
    )
    .expect("split source")
}

fn all_splits(source: &mut IcebergSplitEnumerator, batch_size: usize) -> Vec<IcebergSplit> {
    let filter = DynamicFilterSnapshot::all_complete();
    let mut splits = Vec::new();
    loop {
        let batch = source.next_batch(batch_size, &filter).expect("batch");
        let finished = batch.no_more_splits();
        splits.extend(batch.into_splits());
        if finished {
            break;
        }
    }
    splits
}

fn region_column() -> IcebergColumnHandle {
    IcebergColumnHandle::base_column_of(&partitioned_schema(), 2).expect("region")
}

fn amount_column() -> IcebergColumnHandle {
    IcebergColumnHandle::base_column_of(&partitioned_schema(), 3).expect("amount")
}

#[test]
fn target_size_cutting_never_crosses_a_file_boundary() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let mut unknown = read_file("b.parquet", 40, 4);
    unknown.added_snapshot_id = None;
    let mut source = split_source_for(
        &handle,
        vec![planned(read_file("a.parquet", 250, 10)), planned(unknown)],
    );
    let splits = all_splits(&mut source, 16);

    let shapes = splits
        .iter()
        .map(|split| (split.path().to_string(), split.start(), split.length()))
        .collect::<Vec<_>>();
    assert_eq!(
        shapes,
        vec![
            ("a.parquet".to_string(), 0, 100),
            ("a.parquet".to_string(), 100, 100),
            ("a.parquet".to_string(), 200, 50),
            ("b.parquet".to_string(), 0, 40),
        ]
    );
    assert!(
        splits[..3]
            .iter()
            .all(|s| s.added_snapshot_id() == Some(47))
    );
    assert_eq!(splits[3].added_snapshot_id(), None);
    // The 50-byte tail and the 40-byte file are never packed together.
    assert!(splits.iter().all(|split| split.length() <= 100));
}

#[test]
fn a_legal_split_offset_list_defines_the_ranges() {
    let handle = handle_with(Some(1_000), BTreeSet::from([amount_column()]));
    let mut file = planned(read_file("a.parquet", 300, 30));
    file.split_offsets = vec![4, 120, 220];
    let mut source = split_source_for(&handle, vec![file]);
    let splits = all_splits(&mut source, 16);

    assert_eq!(
        splits
            .iter()
            .map(|split| (split.start(), split.length()))
            .collect::<Vec<_>>(),
        vec![(4, 116), (120, 100), (220, 80)]
    );
}

#[test]
fn an_illegal_split_offset_list_falls_back_to_target_size_cutting() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    for offsets in [
        vec![120_i64, 40], // not increasing
        vec![10, 10],      // not strictly increasing
        vec![10, 400],     // outside the file
        vec![-1, 10],      // negative
    ] {
        let mut file = planned(read_file("a.parquet", 250, 10));
        file.split_offsets = offsets;
        let mut source = split_source_for(&handle, vec![file]);
        let splits = all_splits(&mut source, 16);
        assert_eq!(
            splits
                .iter()
                .map(|split| (split.start(), split.length()))
                .collect::<Vec<_>>(),
            vec![(0, 100), (100, 100), (200, 50)]
        );
    }
}

#[test]
fn adjacent_offset_ranges_merge_only_under_an_explicit_session_override() {
    let handle = handle_with(Some(200), BTreeSet::from([amount_column()]));
    let mut file = planned(read_file("a.parquet", 300, 30));
    file.split_offsets = vec![0, 100, 200];

    let mut default_source = split_source_for(&handle, vec![file.clone()]);
    assert_eq!(all_splits(&mut default_source, 16).len(), 3);

    let mut merging = IcebergSplitEnumerator::try_new(
        &handle,
        vec![file],
        IcebergSplitEnumeratorOptions {
            merge_adjacent_split_offsets: true,
            ..IcebergSplitEnumeratorOptions::default()
        },
        false,
    )
    .expect("split source");
    assert_eq!(
        all_splits(&mut merging, 16)
            .iter()
            .map(|split| (split.start(), split.length()))
            .collect::<Vec<_>>(),
        vec![(0, 200), (200, 100)]
    );
}

#[test]
fn a_partition_only_projection_reads_the_whole_file_in_one_split() {
    let handle = handle_with(Some(100), BTreeSet::from([region_column()]));
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 250, 10))]);
    let splits = all_splits(&mut source, 16);
    assert_eq!(splits.len(), 1);
    assert!(splits[0].is_whole_file());

    // A zero-column projection qualifies for the same fast path.
    let empty = handle_with(Some(100), BTreeSet::new());
    let mut source = split_source_for(&empty, vec![planned(read_file("a.parquet", 250, 10))]);
    assert_eq!(all_splits(&mut source, 16).len(), 1);

    // A projected non-partition column disqualifies it.
    let mixed = handle_with(
        Some(100),
        BTreeSet::from([region_column(), amount_column()]),
    );
    let mut source = split_source_for(&mixed, vec![planned(read_file("a.parquet", 250, 10))]);
    assert_eq!(all_splits(&mut source, 16).len(), 3);
}

#[test]
fn any_delete_forces_ordinary_byte_range_splits() {
    let handle = handle_with(Some(100), BTreeSet::from([region_column()]));
    let mut read = read_file("a.parquet", 250, 10);
    attach_test_delete(
        &mut read,
        IcebergReadDeleteFile {
            path: "p0.parquet".to_string(),
            file_format: IcebergReadDeleteFormat::Parquet,
            kind: IcebergReadDeleteKind::Position,
            length: Some(64),
            content_offset: None,
            content_size_in_bytes: None,
            sequence_number: Some(11),
            partition_spec_id: Some(7),
            partition_key: None,
            referenced_data_file: Some("a.parquet".to_string()),
        },
        IcebergDeleteFileFacts {
            record_count: 2,
            row_position_lower_bound: Some(0),
            row_position_upper_bound: Some(5),
            decryption_data: None,
        },
    );
    let mut orc = planned(read.clone());
    orc.file_format = IcebergFileFormat::Orc;
    let count = handle_with(Some(100), BTreeSet::new()).with_static_manifest_pruning();
    let mut partial = planned(read.clone());
    partial.file_format = IcebergFileFormat::Orc;
    partial.split_offsets = vec![150];
    let mut partial = split_source_for(&count, vec![partial]);
    let ranges = all_splits(&mut partial, 1);
    assert_eq!(ranges.len(), 1);
    assert_eq!((ranges[0].start(), ranges[0].length()), (0, 250));
    assert_eq!(ranges[0].deletes().len(), 1);
    let mut source = split_source_for(&count, vec![orc]);
    let ranges = all_splits(&mut source, 16);
    assert_eq!(ranges.len(), 3);
    for split in ranges {
        assert_eq!(split.deletes().len(), 1);
        assert_eq!(
            split.deletes().iter().next().unwrap().unwrap().path(),
            "p0.parquet"
        );
    }
    let file = planned(read);

    let mut source = split_source_for(&handle, vec![file]);
    let splits = all_splits(&mut source, 16);
    assert_eq!(splits.len(), 3);
    // The complete closure is copied onto every range of the file.
    for split in &splits {
        assert_eq!(split.deletes().len(), 1);
        assert_eq!(
            split.deletes().iter().next().unwrap().unwrap().path(),
            "p0.parquet"
        );
        assert_eq!(
            split
                .deletes()
                .iter()
                .next()
                .unwrap()
                .unwrap()
                .record_count(),
            2
        );
        assert_eq!(
            split
                .deletes()
                .iter()
                .next()
                .unwrap()
                .unwrap()
                .data_sequence_number(),
            11
        );
        assert_eq!(
            split.deletes().iter().next().unwrap().unwrap().content(),
            IcebergDeleteFileContent::PositionDeletes
        );
    }
}

#[test]
fn a_candidate_for_another_data_file_is_not_attached() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let mut read = read_file("a.parquet", 100, 10);
    attach_test_delete(
        &mut read,
        IcebergReadDeleteFile {
            path: "p0.parquet".to_string(),
            file_format: IcebergReadDeleteFormat::Parquet,
            kind: IcebergReadDeleteKind::Position,
            length: Some(64),
            content_offset: None,
            content_size_in_bytes: None,
            sequence_number: Some(11),
            partition_spec_id: Some(7),
            partition_key: None,
            // The frozen rule rejects a position delete that names another file.
            referenced_data_file: Some("other.parquet".to_string()),
        },
        IcebergDeleteFileFacts {
            record_count: 2,
            row_position_lower_bound: None,
            row_position_upper_bound: None,
            decryption_data: None,
        },
    );
    let file = planned(read);

    let mut source = split_source_for(&handle, vec![file]);
    let splits = all_splits(&mut source, 16);
    assert!(splits.iter().all(|split| split.deletes().is_empty()));
}

#[test]
fn equality_delete_field_ids_are_canonicalized_by_field_id() {
    let handle = handle_with(Some(1_000), BTreeSet::from([amount_column()]));
    let mut read = read_file("a.parquet", 100, 10);
    attach_test_delete(
        &mut read,
        IcebergReadDeleteFile {
            path: "e0.parquet".to_string(),
            file_format: IcebergReadDeleteFormat::Parquet,
            kind: IcebergReadDeleteKind::Equality {
                equality_field_ids: vec![3, 1],
            },
            length: Some(128),
            content_offset: None,
            content_size_in_bytes: None,
            sequence_number: Some(12),
            partition_spec_id: Some(7),
            partition_key: None,
            referenced_data_file: None,
        },
        IcebergDeleteFileFacts {
            record_count: 4,
            row_position_lower_bound: None,
            row_position_upper_bound: None,
            decryption_data: None,
        },
    );
    let file = planned(read);

    let mut source = split_source_for(&handle, vec![file]);
    let splits = all_splits(&mut source, 16);
    assert_eq!(
        splits[0]
            .deletes()
            .iter()
            .next()
            .unwrap()
            .unwrap()
            .equality_field_ids(),
        &[1, 3]
    );
}

#[test]
fn zero_snapshot_pruned_predicate_and_limit_zero_all_finish_with_no_splits() {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);

    let mut no_snapshot = table_handle_params(&schema, Some(&spec));
    no_snapshot.snapshot_id = None;
    no_snapshot.read_domain = None;
    let handle = IcebergTableHandle::try_new(no_snapshot).expect("handle");
    let mut source = split_source_for(&handle, Vec::new());
    assert!(source.is_finished());
    assert!(all_splits(&mut source, 8).is_empty());

    let mut pruned = table_handle_params(&schema, Some(&spec));
    pruned.enforced_predicate = TupleDomain::none();
    let handle = IcebergTableHandle::try_new(pruned).expect("handle");
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 100, 10))]);
    assert!(all_splits(&mut source, 8).is_empty());

    let mut zero_limit = table_handle_params(&schema, Some(&spec));
    zero_limit.limit = Some(0);
    let handle = IcebergTableHandle::try_new(zero_limit).expect("handle");
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 100, 10))]);
    assert!(all_splits(&mut source, 8).is_empty());
}

#[test]
fn a_file_whose_statistics_are_disjoint_from_the_static_predicate_is_pruned() {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let amount = amount_column();
    let mut params = table_handle_params(&schema, Some(&spec));
    params.unenforced_predicate = TupleDomain::with_column_domains(BTreeMap::from([(
        amount.clone(),
        Domain::new(
            ValueSet::of_values(ConnectorValueType::BigInt, vec![ConnectorValue::BigInt(5)])
                .expect("value set"),
            false,
        ),
    )]))
    .expect("predicate");
    let handle = IcebergTableHandle::try_new(params).expect("handle");

    let mut disjoint = planned(read_file("a.parquet", 100, 10));
    disjoint.file_statistics_domain = TupleDomain::with_column_domains(BTreeMap::from([(
        amount.clone(),
        Domain::new(
            ValueSet::of_values(
                ConnectorValueType::BigInt,
                vec![ConnectorValue::BigInt(100)],
            )
            .expect("value set"),
            false,
        ),
    )]))
    .expect("statistics");
    let overlapping = planned(read_file("b.parquet", 100, 10));

    let mut source = split_source_for(&handle, vec![disjoint, overlapping]);
    let batch = source
        .next_batch(8, &DynamicFilterSnapshot::all_complete())
        .unwrap();
    assert!(batch.no_more_splits());
    let splits = batch.splits();
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].path(), "b.parquet");
    assert_eq!(
        source.profile_snapshot(),
        SplitSourceProfile {
            files_considered: 2,
            files_pruned: 0,
            files_expanded: 1,
            splits_emitted: 1,
            ..SplitSourceProfile::default()
        },
        "static pruning must not be reported as runtime-filter avoided work"
    );
}

#[test]
fn a_completed_dynamic_filter_prunes_a_file_before_split_expansion() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let amount = amount_column();
    let mut disjoint = planned(read_file("a.parquet", 100, 10));
    disjoint.file_statistics_domain = TupleDomain::with_column_domains(BTreeMap::from([(
        amount.clone(),
        Domain::new(
            ValueSet::of_values(
                ConnectorValueType::BigInt,
                vec![ConnectorValue::BigInt(100)],
            )
            .expect("value set"),
            false,
        ),
    )]))
    .expect("statistics");
    let mut source = split_source_for(&handle, vec![disjoint]);
    let filter = DynamicFilterSnapshot::new(
        TupleDomain::with_column_domains(BTreeMap::from([(
            amount,
            Domain::new(
                ValueSet::of_values(ConnectorValueType::BigInt, vec![ConnectorValue::BigInt(5)])
                    .expect("value set"),
                false,
            ),
        )]))
        .expect("dynamic predicate"),
        true,
    );

    let batch = source.next_batch(8, &filter).expect("batch");
    assert!(batch.is_empty());
    assert!(batch.no_more_splits());
    assert_eq!(
        source.profile_snapshot(),
        SplitSourceProfile {
            files_considered: 1,
            files_pruned: 1,
            ..SplitSourceProfile::default()
        }
    );
}

#[test]
fn content_target_finishes_the_expanded_file_and_skips_unopened_files_on_empty_demand() {
    let handle = handle_with(Some(10), BTreeSet::from([amount_column()])).with_mv_content_target();
    for filter in [
        DynamicFilterSnapshot::new(TupleDomain::none(), true),
        DynamicFilterSnapshot::empty_content_demand(),
    ] {
        let mut source = IcebergSplitEnumerator::try_new(
            &handle,
            vec![
                planned(read_file("a.parquet", 100, 10)),
                planned(read_file("b.parquet", 100, 10)),
            ],
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .unwrap();
        let first = source
            .next_batch(1, &DynamicFilterSnapshot::all_complete())
            .unwrap();
        assert!(!first.no_more_splits());
        assert_eq!(first.splits()[0].path(), "a.parquet");
        let last = source.next_batch(32, &filter).unwrap();
        assert!(last.no_more_splits());
        let remaining = last.splits();
        assert_eq!(remaining.len(), 9);
        assert!(remaining.iter().all(|split| split.path() == "a.parquet"));
        assert_eq!(source.profile_snapshot().files_expanded, 1);
        source.close().unwrap();
        let empty = source
            .next_batch(1, &DynamicFilterSnapshot::all_complete())
            .unwrap();
        assert!(empty.is_empty() && empty.no_more_splits());
    }
}

#[test]
fn batches_are_bounded_and_an_empty_batch_is_not_the_end() {
    let handle = handle_with(Some(10), BTreeSet::from([amount_column()]));
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 100, 10))]);
    let filter = DynamicFilterSnapshot::all_complete();

    let first = source.next_batch(3, &filter).expect("batch");
    assert_eq!(first.splits().len(), 3);
    assert!(!first.no_more_splits());
    assert!(!source.is_finished());

    let rest = all_splits(&mut source, 4);
    assert_eq!(rest.len(), 7);
    assert!(source.is_finished());

    assert!(source.next_batch(0, &filter).is_err());
}

#[test]
fn an_unsatisfiable_dynamic_filter_finishes_without_fabricating_a_wait() {
    let handle = handle_with(Some(10), BTreeSet::from([amount_column()]));
    let mut source = split_source_for(
        &handle,
        vec![
            planned(read_file("a.parquet", 100, 10)),
            planned(read_file("b.parquet", 100, 10)),
        ],
    );

    let truthful = DynamicFilterSnapshot::<IcebergColumnHandle>::all_complete();
    assert!(truthful.is_complete());
    assert!(truthful.current_predicate().is_all());
    assert!(!source.next_batch(4, &truthful).expect("batch").is_empty());

    let unsatisfiable = DynamicFilterSnapshot::new(TupleDomain::none(), true);
    let batch = source.next_batch(4, &unsatisfiable).expect("batch");
    assert!(batch.is_empty());
    assert!(batch.no_more_splits());
}

#[test]
fn close_is_idempotent_and_cannot_retract_a_delivered_batch() {
    let handle = handle_with(Some(10), BTreeSet::from([amount_column()]));
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 100, 10))]);
    let filter = DynamicFilterSnapshot::all_complete();

    let outstanding = source.next_batch(2, &filter).expect("batch");
    source.close().expect("close");
    source.close().expect("close again");

    assert_eq!(outstanding.splits().len(), 2);
    assert!(source.is_finished());
    let after_close = source.next_batch(2, &filter).expect("batch");
    assert!(after_close.is_empty());
    assert!(after_close.no_more_splits());
}

#[test]
fn ordinary_orc_offsets_cover_the_prefix_once_per_file_after_merging() {
    for (target, offsets, merge, expected) in [
        (1000, vec![3, 500], false, vec![(0, 500), (500, 500)]),
        (997, vec![3, 500], true, vec![(0, 1000)]),
        (1000, vec![500], false, vec![(0, 1000)]),
        (500, vec![], false, vec![(0, 500), (500, 500)]),
        (500, vec![500, 3], false, vec![(0, 500), (500, 500)]),
    ] {
        let handle=handle_with(Some(target),BTreeSet::from([amount_column()]))
        .with_read_purpose(novarocks_connector_api::connector::read_stack::ConnectorReadRelationPurpose::OrdinaryFullTableScan);
        let files = ["a.orc", "b.parquet"].map(|name| {
            let mut file = planned(read_file(name, 1000, 4));
            file.file_format = IcebergFileFormat::Orc;
            file.split_offsets = offsets.clone();
            file
        });
        let mut enumerator = IcebergSplitEnumerator::try_new(
            &handle,
            files.into(),
            IcebergSplitEnumeratorOptions {
                merge_adjacent_split_offsets: merge,
                ..Default::default()
            },
            true,
        )
        .unwrap();
        let splits = all_splits(&mut enumerator, 1);
        assert_eq!(splits.len(), expected.len() * 2);
        for split in splits.chunks(expected.len()) {
            assert_eq!(
                split
                    .iter()
                    .map(|s| (s.start(), s.length()))
                    .collect::<Vec<_>>(),
                expected
            );
            for range in split {
                assert_eq!(range.file_format(), IcebergFileFormat::Orc);
                let key = expected_affinity(range.path(), range.start(), range.length());
                assert_eq!(range.affinity_key(), Some(key.as_str()));
            }
        }
    }
}

#[test]
fn ordinary_orc_checks_length_before_counting() {
    let handle = handle_with(Some(100), BTreeSet::new()).with_static_manifest_pruning();
    for size in [0, 100] {
        let mut file = planned(read_file("a", size, 0));
        file.file_format = IcebergFileFormat::Orc;
        let mut source = split_source_for(&handle, vec![file]);
        let result = source.next_batch(1, &DynamicFilterSnapshot::all_complete());
        if size == 0 {
            assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::CorruptData);
        } else {
            assert!(result.is_ok());
        }
    }
}

#[test]
fn specialized_orc_avro_and_encryption_are_rejected_at_split_production() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let filter = DynamicFilterSnapshot::all_complete();

    for format in [IcebergFileFormat::Orc, IcebergFileFormat::Avro] {
        let mut file = planned(read_file("a.orc", 100, 10));
        file.file_format = format;
        let mut source = split_source_for(&handle, vec![file]);
        let error = source
            .next_batch(4, &filter)
            .expect_err("unsupported format");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    }

    let mut encrypted_manifest = planned(read_file("a.parquet", 100, 10));
    encrypted_manifest.key_metadata = vec![1, 2, 3];
    let mut source = split_source_for(&handle, vec![encrypted_manifest]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("encrypted manifest")
            .kind(),
        ConnectorErrorKind::Unsupported
    );

    let mut encrypted_file = planned(read_file("a.parquet", 100, 10));
    encrypted_file.decryption_data =
        Some(ParquetFileDecryptionData::try_new(vec![9], vec![]).expect("material"));
    let mut source = split_source_for(&handle, vec![encrypted_file]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("encrypted parquet")
            .kind(),
        ConnectorErrorKind::Unsupported
    );
}

#[test]
fn a_puffin_deletion_vector_keeps_its_addressed_content_range() {
    let handle = handle_with(Some(1_000), BTreeSet::from([amount_column()]));
    let mut read = read_file("a.parquet", 100, 10);
    attach_test_delete(
        &mut read,
        IcebergReadDeleteFile {
            path: "dv.puffin".to_string(),
            file_format: IcebergReadDeleteFormat::Puffin,
            kind: IcebergReadDeleteKind::Position,
            length: Some(64),
            content_offset: Some(4),
            content_size_in_bytes: Some(32),
            sequence_number: Some(11),
            partition_spec_id: Some(7),
            partition_key: None,
            referenced_data_file: Some("a.parquet".to_string()),
        },
        IcebergDeleteFileFacts {
            record_count: 1,
            row_position_lower_bound: None,
            row_position_upper_bound: None,
            decryption_data: None,
        },
    );
    let file = planned(read);

    let mut source = split_source_for(&handle, vec![file]);
    let splits = all_splits(&mut source, 8);
    let delete = splits[0].deletes().iter().next().unwrap().unwrap();
    assert_eq!(delete.format(), IcebergFileFormat::Puffin);
    assert_eq!(delete.content_offset(), Some(4));
    assert_eq!(delete.content_size_in_bytes(), Some(32));
}

#[test]
fn a_data_file_claiming_the_puffin_format_is_rejected() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let mut file = planned(read_file("a.parquet", 100, 10));
    file.file_format = IcebergFileFormat::Puffin;
    let mut source = split_source_for(&handle, vec![file]);
    assert_eq!(
        source
            .next_batch(4, &DynamicFilterSnapshot::all_complete())
            .expect_err("puffin data file")
            .kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn split_facts_are_copied_from_the_pinned_manifest_view() {
    let handle = handle_with(Some(1_000), BTreeSet::from([amount_column()]));
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 100, 42))]);
    let splits = all_splits(&mut source, 8);
    let split = &splits[0];

    assert_eq!(split.file_record_count(), 42);
    assert_eq!(split.data_sequence_number(), Some(9));
    assert_eq!(split.added_snapshot_id(), Some(47));
    assert_eq!(split.file_first_row_id(), Some(500));
    assert_eq!(split.partition_spec_id(), 7);
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    assert_eq!(
        crate::delete_semantics::decode_partition_data_json(
            &spec,
            &schema,
            split.partition_data_json()
        )
        .unwrap(),
        Struct::from_iter([Some(IcebergLiteral::string("emea"))])
    );
    assert_eq!(split.file_format(), IcebergFileFormat::Parquet);
    assert!(split.decryption_data().is_none());
}

#[test]
fn a_missing_planning_fact_fails_closed() {
    let handle = handle_with(Some(1_000), BTreeSet::from([amount_column()]));
    let filter = DynamicFilterSnapshot::all_complete();

    let mut missing_records = read_file("a.parquet", 100, 10);
    missing_records.record_count = None;
    let mut source = split_source_for(&handle, vec![planned(missing_records)]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("no record count")
            .kind(),
        ConnectorErrorKind::CorruptData
    );

    let mut missing_partition = read_file("a.parquet", 100, 10);
    missing_partition.partition_values = None;
    let mut source = split_source_for(&handle, vec![planned(missing_partition)]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("no partition values")
            .kind(),
        ConnectorErrorKind::CorruptData
    );

    let mut wrong_arity = read_file("a.parquet", 100, 10);
    wrong_arity.partition_values = Some(Struct::empty());
    let mut source = split_source_for(&handle, vec![planned(wrong_arity)]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("partition arity mismatch")
            .kind(),
        ConnectorErrorKind::CorruptData
    );

    let mut unknown_spec = read_file("a.parquet", 100, 10);
    unknown_spec.partition_spec_id = Some(99);
    let mut source = split_source_for(&handle, vec![planned(unknown_spec)]);
    assert_eq!(
        source
            .next_batch(4, &filter)
            .expect_err("unknown spec")
            .kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn the_target_split_size_falls_back_from_session_to_table_property_to_default() {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let mut params = table_handle_params(&schema, Some(&spec));
    params.projected_columns = BTreeSet::from([amount_column()]);
    params.storage_properties.insert(
        READ_SPLIT_TARGET_SIZE_PROPERTY.to_string(),
        "64".to_string(),
    );
    let handle = IcebergTableHandle::try_new(params).expect("handle");

    let mut from_property =
        split_source_for(&handle, vec![planned(read_file("a.parquet", 128, 10))]);
    assert_eq!(all_splits(&mut from_property, 8).len(), 2);

    let mut from_session = IcebergSplitEnumerator::try_new(
        &handle,
        vec![planned(read_file("a.parquet", 128, 10))],
        IcebergSplitEnumeratorOptions {
            session_max_split_size: Some(128),
            ..IcebergSplitEnumeratorOptions::default()
        },
        false,
    )
    .expect("split source");
    assert_eq!(all_splits(&mut from_session, 8).len(), 1);

    let default_handle = handle_with(None, BTreeSet::from([amount_column()]));
    let mut from_default = split_source_for(
        &default_handle,
        vec![planned(read_file("a.parquet", 128, 10))],
    );
    assert_eq!(all_splits(&mut from_default, 8).len(), 1);

    let mut bad = table_handle_params(&schema, Some(&spec));
    bad.storage_properties.insert(
        READ_SPLIT_TARGET_SIZE_PROPERTY.to_string(),
        "huge".to_string(),
    );
    let bad_handle = IcebergTableHandle::try_new(bad).expect("handle");
    assert!(
        IcebergSplitEnumerator::try_new(
            &bad_handle,
            Vec::new(),
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .is_err()
    );
}

#[test]
fn split_weight_reflects_the_range_and_its_delete_closure() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let mut source = split_source_for(&handle, vec![planned(read_file("a.parquet", 50, 10))]);
    let splits = all_splits(&mut source, 8);
    assert_eq!(
        novarocks_connector_api::connector::read_stack::ConnectorSplit::split_weight(&splits[0])
            .raw_value(),
        50
    );
}

#[test]
fn the_identity_partition_helper_only_reports_identity_fields() {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    assert_eq!(
        identity_partition_source_field_ids(&spec),
        BTreeSet::from([2])
    );
    assert!(identity_partition_source_field_ids(&PartitionSpec::unpartition_spec()).is_empty());
}

#[test]
fn a_split_source_rejects_another_read_observation() {
    let handle = handle_with(Some(100), BTreeSet::from([amount_column()]));
    let mut read = read_file("a.parquet", 100, 10);
    use crate::delete_semantics::*;
    let domain = std::sync::Arc::new(ReadDomain::new(
        ReadObservationId::try_new([9; 16]).unwrap(),
        read.read_domain().endpoint().clone(),
    ));
    let index =
        DeleteCandidateIndex::try_new(domain, DeleteObservation::from_manifests([]).unwrap())
            .unwrap();
    read.deletes = index
        .for_data(read.logical_delete_set().data())
        .unwrap()
        .load_view(StatisticsPolicy::Disabled);
    assert!(
        IcebergSplitEnumerator::try_new(
            &handle,
            vec![planned(read)],
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .is_err()
    );
}

// -----------------------------------------------------------------------
// Change-window enumeration
// -----------------------------------------------------------------------

fn change_window_handle() -> IcebergChangeWindowHandle {
    let schema = partitioned_schema();
    IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("schema table name"),
        table_schema_json: serde_json::to_string(&schema).expect("schema json"),
        columns: vec![region_column(), amount_column()],
        name_mapping_json: None,
        from_snapshot_id_exclusive: 10,
        to_snapshot_id_inclusive: 20,
        from_read_domain: crate::delete_semantics::test_read_domain(
            &schema,
            &[identity_partition_spec(&schema)],
            10,
        ),
        to_read_domain: crate::delete_semantics::test_read_domain(
            &schema,
            &[identity_partition_spec(&schema)],
            20,
        ),
        partition_spec_jsons: BTreeMap::from([(
            7,
            serde_json::to_string(&identity_partition_spec(&schema)).unwrap(),
        )]),
    })
    .expect("change window handle")
}

fn change_partition_types() -> BTreeMap<i32, Type> {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    BTreeMap::from([(
        spec.spec_id(),
        Type::Struct(spec.partition_type(&schema).expect("partition type")),
    )])
}

fn position_delete_of(path: &str, data_path: &str, sequence_number: i64) -> IcebergReadDeleteFile {
    IcebergReadDeleteFile {
        path: path.to_string(),
        file_format: IcebergReadDeleteFormat::Parquet,
        kind: IcebergReadDeleteKind::Position,
        length: Some(64),
        content_offset: None,
        content_size_in_bytes: None,
        sequence_number: Some(sequence_number),
        partition_spec_id: Some(7),
        partition_key: None,
        referenced_data_file: Some(data_path.to_string()),
    }
}

fn equality_delete_of(path: &str, sequence_number: i64) -> IcebergReadDeleteFile {
    IcebergReadDeleteFile {
        path: path.to_string(),
        file_format: IcebergReadDeleteFormat::Parquet,
        kind: IcebergReadDeleteKind::Equality {
            equality_field_ids: vec![1],
        },
        length: Some(64),
        content_offset: None,
        content_size_in_bytes: None,
        sequence_number: Some(sequence_number),
        partition_spec_id: Some(7),
        partition_key: None,
        referenced_data_file: None,
    }
}

/// One endpoint's view of a file, with manifest facts for every delete it
/// carries so enumeration never fails for a missing fact.
fn endpoint_file(path: &str, deletes: Vec<IcebergReadDeleteFile>) -> IcebergPlannedDataFile {
    let mut read = read_file(path, 100, 10);
    for delete in deletes {
        attach_test_delete(
            &mut read,
            delete,
            IcebergDeleteFileFacts {
                record_count: 2,
                row_position_lower_bound: Some(0),
                row_position_upper_bound: Some(5),
                decryption_data: None,
            },
        );
    }
    planned(read)
}

fn window_source(
    from_visible: Vec<IcebergPlannedDataFile>,
    to_visible: Vec<IcebergPlannedDataFile>,
    context: Option<&ConnectorRequestContext>,
) -> Result<IcebergChangeWindowSplitEnumerator, ConnectorError> {
    window_source_with_options(
        from_visible,
        to_visible,
        IcebergSplitEnumeratorOptions::default(),
        false,
        context,
    )
}

fn window_source_with_options(
    mut from_visible: Vec<IcebergPlannedDataFile>,
    mut to_visible: Vec<IcebergPlannedDataFile>,
    options: IcebergSplitEnumeratorOptions,
    disk_enabled: bool,
    context: Option<&ConnectorRequestContext>,
) -> Result<IcebergChangeWindowSplitEnumerator, ConnectorError> {
    use crate::delete_semantics::*;
    let handle = change_window_handle();
    for (files, domain) in [
        (&mut from_visible, handle.from_read_domain()),
        (&mut to_visible, handle.to_read_domain()),
    ] {
        for file in files {
            let read = &mut file.read_file;
            let observation = DeleteObservation::from_normalized_recall(
                read.logical_delete_set().members().cloned(),
            )
            .unwrap();
            let index = DeleteCandidateIndex::try_new(domain.clone(), observation).unwrap();
            read.deletes = index
                .for_data(read.logical_delete_set().data())
                .unwrap()
                .load_view(StatisticsPolicy::Disabled);
        }
    }
    plan_change_window_splits(
        &handle,
        IcebergChangeWindowEndpoints {
            from_visible: &from_visible,
            to_visible: &to_visible,
        },
        &change_partition_types(),
        options,
        disk_enabled,
        context,
    )
}

fn read_window(
    mut source: IcebergChangeWindowSplitEnumerator,
) -> Result<Vec<IcebergChangeSplit>, ConnectorError> {
    let mut splits = Vec::new();
    while !source.is_finished() {
        let batch = source.next_batch(2, &DynamicFilterSnapshot::all_complete())?;
        splits.extend(batch.into_splits());
    }
    Ok(splits)
}

fn window_plan(
    from: Vec<IcebergPlannedDataFile>,
    to: Vec<IcebergPlannedDataFile>,
) -> Result<Vec<IcebergChangeSplit>, ConnectorError> {
    read_window(window_source(from, to, None)?)
}

fn emitted(plan: &[IcebergChangeSplit]) -> BTreeSet<(String, i8)> {
    plan.iter()
        .map(|split| (split.data().path().to_string(), split.change_op()))
        .collect()
}

fn expected_affinity(path: &str, start: i64, length: i64) -> String {
    let mut bytes = (path.len() as u64).to_be_bytes().to_vec();
    bytes.extend_from_slice(path.as_bytes());
    bytes.extend_from_slice(&u64::try_from(start).unwrap().to_be_bytes());
    bytes.extend_from_slice(&u64::try_from(length).unwrap().to_be_bytes());
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
fn only_the_disk_catalog_prefers_the_same_final_ranges_across_snapshots() {
    // The ordinary handle pins snapshot 11. The window endpoints pin 10 and 20.
    let path = "s3://warehouse/café/events.parquet";
    let file = endpoint_file(path, vec![]);
    let handle = handle_with(None, BTreeSet::from([amount_column()]));
    let options = IcebergSplitEnumeratorOptions {
        session_max_split_size: Some(40),
        ..Default::default()
    };
    let open =
        |disk| IcebergSplitEnumerator::try_new(&handle, vec![file.clone()], options, disk).unwrap();
    let mut disk = open(true);
    let mut direct = open(false);
    let regular = all_splits(&mut disk, 1);
    let uncached = all_splits(&mut direct, 2);
    let changes = |from, to, disk| {
        read_window(window_source_with_options(from, to, options, disk, None).unwrap()).unwrap()
    };
    let added = changes(vec![], vec![file.clone()], true);
    let removed = changes(vec![file.clone()], vec![], true);
    let unkeyed = changes(vec![], vec![file.clone()], false);
    let with_delete = endpoint_file(path, vec![equality_delete_of("delete.parquet", 13)]);
    let difference = changes(vec![file], vec![with_delete], true);
    let expected = [(0, 40), (40, 40), (80, 20)];
    for count in [
        regular.len(),
        uncached.len(),
        added.len(),
        removed.len(),
        unkeyed.len(),
        difference.len(),
    ] {
        assert_eq!(count, expected.len());
    }
    for (i, (start, length)) in expected.into_iter().enumerate() {
        let key = expected_affinity(path, start, length);
        for split in [
            &regular[i],
            added[i].data(),
            removed[i].data(),
            difference[i].data(),
        ] {
            assert_eq!((split.start(), split.length()), (start, length));
            assert_eq!(split.affinity_key(), Some(key.as_str()));
            assert!(split.is_remotely_accessible());
        }
        assert_eq!(uncached[i].affinity_key(), None);
        assert_eq!(unkeyed[i].affinity_key(), None);
        assert_eq!(regular[i].split_weight(), uncached[i].split_weight());
    }

    let shorter = IcebergSplitEnumeratorOptions {
        session_max_split_size: Some(20),
        ..options
    };
    let mut recut = IcebergSplitEnumerator::for_prepared_source(
        &handle,
        vec![endpoint_file(path, vec![])],
        shorter,
        true,
    )
    .unwrap();
    let recut = all_splits(&mut recut, 1);
    assert_ne!(recut[0].affinity_key(), regular[0].affinity_key());
    assert_eq!(recut[4].affinity_key(), regular[2].affinity_key());
}

#[test]
fn a_request_url_or_user_info_is_never_an_affinity_input() {
    for path in [
        "https://warehouse/a?signature=example",
        "s3://user:pass@bucket/a",
    ] {
        assert_eq!(range_affinity_key(true, path, 0, 10), None);
    }
}

#[test]
fn long_file_paths_keep_the_same_affinity_in_both_scan_families() {
    use novarocks_rpc_codec::connector_read::{MAX_AFFINITY_KEY_BYTES, MAX_PATH_BYTES};

    let path = format!(
        "s3://warehouse/{}.parquet",
        "x".repeat(MAX_AFFINITY_KEY_BYTES)
    );
    assert!(path.len() <= MAX_PATH_BYTES);
    let planned = endpoint_file(&path, vec![]);
    let handle = handle_with(None, BTreeSet::new());
    let options = IcebergSplitEnumeratorOptions::default();
    let mut ordinary =
        IcebergSplitEnumerator::try_new(&handle, vec![planned.clone()], options, true).unwrap();
    let regular = all_splits(&mut ordinary, 8);
    let changes = read_window(
        window_source_with_options(vec![], vec![planned], options, true, None).unwrap(),
    )
    .unwrap();
    let changed = changes[0].data();
    assert_eq!(regular[0].path(), path);
    assert_eq!(changed.path(), path);
    assert_eq!(regular[0].affinity_key(), changed.affinity_key());
    assert_eq!(changed.affinity_key().unwrap().len(), 64);
    assert!(changed.affinity_key().unwrap().len() <= MAX_AFFINITY_KEY_BYTES);

    assert!(
        crate::typed_read::split::validate_data_file_path(&"x".repeat(MAX_PATH_BYTES + 1)).is_err()
    );
}

#[test]
fn a_row_written_and_deleted_inside_the_window_is_not_emitted_by_the_forward_side() {
    // `added.parquet` was written after `from` and one of its rows was
    // deleted again before `to`. That row is invisible at *both* endpoints,
    // so the difference does not own it. The forward split proves this by
    // carrying the upper endpoint's own delete closure: the reader emits
    // the rows the file still has at `to`, never the rows it was written
    // with. Replaying the snapshots in between would emit the row as an
    // insert and, on a good day, its delete too.
    let plan = window_plan(
        Vec::new(),
        vec![endpoint_file(
            "added.parquet",
            vec![position_delete_of("d0.parquet", "added.parquet", 11)],
        )],
    )
    .expect("plan");

    assert_eq!(plan.len(), 1);
    let split = &plan[0];
    assert_eq!(split.side(), IcebergChangeSide::Forward);
    assert_eq!(split.data().deletes().len(), 1);
    assert_eq!(
        split.data().deletes().to_vec().unwrap()[0].path(),
        "d0.parquet"
    );
    // The file did not exist at `from`, so nothing on the reverse side
    // claims those same rows a second time.
    assert!(
        plan.iter()
            .all(|split| split.side() == IcebergChangeSide::Forward)
    );
}

#[test]
fn only_a_files_endpoint_membership_puts_it_into_the_difference() {
    // Three of the four cases are representable as endpoint input: a file
    // in both endpoints, one only at `to`, and one only at `from`. The
    // fourth -- written and dropped again inside the window -- is visible
    // at neither endpoint, so it cannot even be named here: it appears in
    // neither index and no branch can reach it. A manifest replay would
    // find its add and its delete and emit both.
    let plan = window_plan(
        vec![
            endpoint_file("kept.parquet", Vec::new()),
            endpoint_file("removed.parquet", Vec::new()),
        ],
        vec![
            endpoint_file("kept.parquet", Vec::new()),
            endpoint_file("added.parquet", Vec::new()),
        ],
    )
    .expect("plan");

    assert_eq!(
        emitted(&plan),
        BTreeSet::from([
            ("added.parquet".to_string(), 1),
            ("removed.parquet".to_string(), -1),
        ])
    );
}

#[test]
fn the_change_op_of_an_enumerated_split_follows_its_variant() {
    let plan = window_plan(
        vec![
            endpoint_file("kept.parquet", Vec::new()),
            endpoint_file("removed.parquet", Vec::new()),
        ],
        vec![
            endpoint_file(
                "kept.parquet",
                vec![position_delete_of("d1.parquet", "kept.parquet", 12)],
            ),
            endpoint_file("added.parquet", Vec::new()),
        ],
    )
    .expect("plan");

    let mut seen = BTreeMap::new();
    for split in plan {
        let variant = match split {
            IcebergChangeSplit::AddedRows(_) => "added",
            IcebergChangeSplit::VisibilityDifference(_) => "difference",
            IcebergChangeSplit::DeletedDataFileRows(_) => "removed",
        };
        seen.insert(
            split.data().path().to_string(),
            (variant, split.change_op()),
        );
    }
    assert_eq!(
        seen,
        BTreeMap::from([
            ("added.parquet".to_string(), ("added", 1_i8)),
            ("kept.parquet".to_string(), ("difference", -1)),
            ("removed.parquet".to_string(), ("removed", -1)),
        ])
    );
}

#[test]
fn a_new_equality_delete_plans_only_older_data_files() {
    use crate::delete_semantics::*;
    let file = |path: &str, sequence: i64, equality: bool| {
        let mut read = read_file(path, 100, 10);
        let data = DataFileFact::try_new(
            path,
            DataSequenceNumber::try_new(sequence).unwrap(),
            read.logical_delete_set().data().partition().clone(),
            10,
            FileMetrics::default(),
        )
        .unwrap();
        let index = DeleteCandidateIndex::try_new(
            read.read_domain().clone(),
            DeleteObservation::from_manifests([]).unwrap(),
        )
        .unwrap();
        read.data_sequence_number = Some(sequence);
        read.deletes = index
            .for_data(&data)
            .unwrap()
            .load_view(StatisticsPolicy::Disabled);
        if equality {
            attach_test_delete(
                &mut read,
                equality_delete_of("new-equality", 10),
                IcebergDeleteFileFacts {
                    record_count: 2,
                    row_position_lower_bound: None,
                    row_position_upper_bound: None,
                    decryption_data: None,
                },
            );
        }
        planned(read)
    };
    let before = vec![
        file("older", 9, false),
        file("same", 10, false),
        file("newer", 11, false),
    ];
    let after = vec![
        file("older", 9, true),
        file("same", 10, true),
        file("newer", 11, true),
    ];
    let plan = window_plan(before, after).unwrap();
    assert_eq!(
        plan.len(),
        1,
        "same/newer data must not start a difference scan"
    );
    assert_eq!(plan[0].data().path(), "older");
}

#[test]
fn same_commit_added_data_keeps_its_dv_in_the_to_closure() {
    let mut dv = position_delete_of("same-commit.puffin", "added", 9);
    dv.file_format = IcebergReadDeleteFormat::Puffin;
    dv.content_offset = Some(4);
    dv.content_size_in_bytes = Some(10);
    let plan = window_plan(vec![], vec![endpoint_file("added", vec![dv])]).unwrap();
    assert_eq!(plan.len(), 1);
    let IcebergChangeSplit::AddedRows(rows) = &plan[0] else {
        panic!("added")
    };
    assert_eq!(rows.data().deletes().len(), 1);
    assert_eq!(
        rows.data().deletes().to_vec().unwrap()[0].data_sequence_number(),
        9
    );
}

#[test]
fn removed_file_retains_its_complete_from_closure() {
    let plan = window_plan(
        vec![endpoint_file(
            "removed",
            vec![position_delete_of("d", "removed", 11)],
        )],
        vec![],
    )
    .unwrap();
    let IcebergChangeSplit::DeletedDataFileRows(rows) = &plan[0] else {
        panic!("removed")
    };
    assert_eq!(rows.data().deletes().len(), 1);
}
#[test]
fn overlapping_position_and_equality_deletes_have_one_complete_difference() {
    let plan = window_plan(
        vec![endpoint_file("kept", vec![])],
        vec![endpoint_file(
            "kept",
            vec![
                position_delete_of("p", "kept", 12),
                equality_delete_of("e", 13),
            ],
        )],
    )
    .unwrap();
    assert_eq!(plan.len(), 1);
    let IcebergChangeSplit::VisibilityDifference(rows) = &plan[0] else {
        panic!("difference")
    };
    assert!(rows.from_deletes().is_empty());
    assert_eq!(rows.to_deletes().len(), 2);
}
#[test]
fn same_puffin_path_different_blobs_do_not_skip_endpoint_difference() {
    let dv = |offset| {
        let mut value = position_delete_of("shared.puffin", "kept", 12);
        value.file_format = IcebergReadDeleteFormat::Puffin;
        value.content_offset = Some(offset);
        value.content_size_in_bytes = Some(10);
        value
    };
    let plan = window_plan(
        vec![endpoint_file("kept", vec![dv(4)])],
        vec![endpoint_file("kept", vec![dv(20)])],
    )
    .unwrap();
    let IcebergChangeSplit::VisibilityDifference(rows) = &plan[0] else {
        panic!("difference")
    };
    assert_eq!(
        rows.from_deletes()
            .iter()
            .next()
            .unwrap()
            .unwrap()
            .content_offset(),
        Some(4)
    );
    assert_eq!(
        rows.to_deletes()
            .iter()
            .next()
            .unwrap()
            .unwrap()
            .content_offset(),
        Some(20)
    );
}
#[test]
fn same_address_changed_application_does_not_skip_and_exact_application_does() {
    let a = endpoint_file("kept", vec![equality_delete_of("same", 12)]);
    assert!(
        window_plan(vec![a.clone()], vec![a.clone()])
            .unwrap()
            .is_empty()
    );
    let b = endpoint_file("kept", vec![equality_delete_of("same", 13)]);
    assert_eq!(window_plan(vec![a], vec![b]).unwrap().len(), 1);
}
#[test]
fn a_no_output_window_still_validates_each_endpoint_domain() {
    let file = endpoint_file("kept", vec![]);
    let error = plan_change_window_splits(
        &change_window_handle(),
        IcebergChangeWindowEndpoints {
            from_visible: std::slice::from_ref(&file),
            to_visible: std::slice::from_ref(&file),
        },
        &change_partition_types(),
        IcebergSplitEnumeratorOptions::default(),
        false,
        None,
    )
    .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

#[test]
fn unchanged_closure_cannot_hide_mutated_data_identity() {
    let a = endpoint_file("kept", vec![]);
    let mut b = a.clone();
    b.read_file.data_sequence_number = Some(10);
    assert_eq!(
        window_plan(vec![a], vec![b]).unwrap_err().kind(),
        ConnectorErrorKind::CorruptData
    );
}
#[test]
fn removed_delete_is_evaluated_at_both_endpoints_before_reappearance_decision() {
    let plan = window_plan(
        vec![endpoint_file(
            "kept",
            vec![position_delete_of("old", "kept", 12)],
        )],
        vec![endpoint_file("kept", vec![])],
    )
    .unwrap();
    let IcebergChangeSplit::VisibilityDifference(rows) = &plan[0] else {
        panic!("difference")
    };
    assert_eq!(rows.from_deletes().len(), 1);
    assert!(rows.to_deletes().is_empty());
}

#[test]
fn one_data_file_listed_twice_at_an_endpoint_is_corrupt_data() {
    let error = window_plan(
        Vec::new(),
        vec![
            endpoint_file("added.parquet", Vec::new()),
            endpoint_file("added.parquet", Vec::new()),
        ],
    )
    .expect_err("duplicate endpoint entry");
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
}

#[test]
fn explicit_window_charges_the_cursor_and_both_output_delete_views() {
    use crate::read_snapshot::manifest_scan_pruning_tests::{
        MetadataBackingProbe, MetadataProbePort,
    };
    use novarocks_resource_api::stop::StopSource;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    let probe = Arc::new(Mutex::new(MetadataBackingProbe::default()));
    let port = Arc::new(MetadataProbePort(probe.clone()));
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_io_admission(port.clone());
    let open = || {
        window_source(
            vec![endpoint_file(
                "kept",
                vec![equality_delete_of("before", 12)],
            )],
            vec![endpoint_file("kept", vec![equality_delete_of("after", 13)])],
            Some(&context),
        )
    };
    let live = || probe.lock().unwrap().live;
    let mut source = open().unwrap();
    assert!(live() > 0);
    source.close().unwrap();
    assert_eq!(live(), 0);

    for keep_from in [true, false] {
        let source = open().unwrap();
        let before = live();
        let splits = read_window(source).unwrap();
        let [IcebergChangeSplit::VisibilityDifference(rows)] = splits.as_slice() else {
            panic!("one visibility difference");
        };
        let output = live();
        assert!(output > 0 && output < before);
        let last = if keep_from {
            rows.from_deletes().clone()
        } else {
            rows.to_deletes().clone()
        };
        drop(splits);
        assert_eq!(live(), output);
        drop(last);
        assert_eq!(live(), 0);
    }

    // Refusal of the file reservation must also release the earlier delete reservation.
    for request in [1, 2] {
        *probe.lock().unwrap() = MetadataBackingProbe::refusing(request);
        let error = open().unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        assert_eq!(error.message(), "test original metadata storage exhausted");
        assert_eq!(live(), 0);
    }
}

#[test]
fn change_window_batches_are_bounded_and_close_is_idempotent() {
    let mut source = window_source(
        vec![endpoint_file("removed.parquet", Vec::new())],
        vec![
            endpoint_file("added.parquet", Vec::new()),
            endpoint_file("second.parquet", Vec::new()),
        ],
        None,
    )
    .expect("plan");

    let filter = DynamicFilterSnapshot::all_complete();
    let first = source.next_batch(2, &filter).expect("first batch");
    assert_eq!(first.into_splits().len(), 2);
    // The frozen removal survives a contradictory predicate arriving
    // after both additions were emitted.
    let empty = DynamicFilterSnapshot::new(TupleDomain::none(), true);
    let second = source.next_batch(2, &empty).expect("second batch");
    assert!(second.no_more_splits());
    assert_eq!(second.splits().len(), 1);
    assert_eq!(second.splits()[0].data().path(), "removed.parquet");
    assert!(source.is_finished());

    assert!(source.close().is_ok());
    assert!(source.close().is_ok());
    assert!(
        source
            .next_batch(2, &filter)
            .expect("closed batch")
            .into_splits()
            .is_empty()
    );
    assert!(source.next_batch(0, &filter).is_err());
}

#[test]
fn an_unsatisfiable_predicate_ends_change_window_enumeration_without_narrowing_it() {
    for predicate in [TupleDomain::all(), TupleDomain::none()] {
        let mut source = window_source(
            Vec::new(),
            vec![endpoint_file("added.parquet", Vec::new())],
            None,
        )
        .unwrap();
        let filter = DynamicFilterSnapshot::new(predicate, true);
        let batch = source.next_batch(4, &filter).expect("batch");
        assert!(batch.no_more_splits());
        assert_eq!(batch.splits().len(), 1);
        assert_eq!(batch.splits()[0].data().path(), "added.parquet");
        assert!(source.is_finished());
    }
}

#[test]
fn surviving_files_keep_shared_views_on_both_sides_until_encoding() {
    use crate::delete_semantics::*;
    let handle = change_window_handle();
    let endpoint = |domain: &std::sync::Arc<ReadDomain>, count| {
        let seed = endpoint_file(
            "seed",
            (0..count)
                .map(|i| equality_delete_of(&format!("eq-{i}"), 10 + i))
                .collect(),
        );
        let observation = DeleteObservation::from_normalized_recall(
            seed.read_file.logical_delete_set().members().cloned(),
        )
        .unwrap();
        let index = DeleteCandidateIndex::try_new(domain.clone(), observation).unwrap();
        (0..16)
            .map(|i| {
                let mut read = read_file(&format!("part-{i}"), 100, 10);
                read.deletes = index
                    .for_data(read.logical_delete_set().data())
                    .unwrap()
                    .load_view(StatisticsPolicy::Disabled);
                planned(read)
            })
            .collect::<Vec<_>>()
    };
    let from = endpoint(handle.from_read_domain(), 4);
    let to = endpoint(handle.to_read_domain(), 8);
    let plan = plan_change_window_splits(
        &handle,
        IcebergChangeWindowEndpoints {
            from_visible: &from,
            to_visible: &to,
        },
        &change_partition_types(),
        IcebergSplitEnumeratorOptions::default(),
        false,
        None,
    )
    .unwrap();
    let plan = read_window(plan).unwrap();
    assert_eq!(plan.len(), 16);
    let IcebergChangeSplit::VisibilityDifference(first) = &plan[0] else {
        panic!("surviving file")
    };
    for split in &plan {
        let IcebergChangeSplit::VisibilityDifference(rows) = split else {
            panic!("surviving file")
        };
        assert!(std::ptr::eq(rows.data().deletes(), rows.to_deletes()));
        for (side, shared, original, count) in [
            (rows.from_deletes(), first.from_deletes(), &from, 4),
            (rows.to_deletes(), first.to_deletes(), &to, 8),
        ] {
            let IcebergSplitDeletes::Planned(view) = side else {
                panic!("eager endpoint expansion")
            };
            assert_eq!(view.member_count(), count);
            let IcebergSplitDeletes::Planned(first_view) = shared else {
                panic!("shared endpoint was expanded")
            };
            // All projected views share one compact copy, without keeping
            // the original manifest metrics alive through that copy.
            for ((member, shared), raw) in view
                .members()
                .zip(first_view.members())
                .zip(original[0].read_file.deletes.members())
            {
                assert!(std::sync::Arc::ptr_eq(member, shared));
                assert_eq!(member.application(), raw.application());
                assert!(!std::sync::Arc::ptr_eq(member, raw));
            }
        }
    }
}

#[test]
fn a_new_batch_requires_one_candidate_shared_by_all_three_domains() {
    use novarocks_connector_types::{Bound, Range};
    let ty = ConnectorValueType::BigInt;
    let on_amount = |values| {
        TupleDomain::with_column_domains(BTreeMap::from([(
            amount_column(),
            Domain::new(values, false),
        )]))
        .unwrap()
    };
    let points = |a, b| {
        on_amount(
            ValueSet::of_values(
                ty,
                vec![ConnectorValue::BigInt(a), ConnectorValue::BigInt(b)],
            )
            .unwrap(),
        )
    };
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let mut params = table_handle_params(&schema, Some(&spec));
    params.unenforced_predicate = points(1, 3);
    params.projected_columns = BTreeSet::from([amount_column()]);
    let handle = IcebergTableHandle::try_new(params).unwrap();
    let stats = on_amount(
        ValueSet::of_ranges(
            ty,
            vec![
                Range::try_new(
                    ty,
                    Bound::Inclusive(ConnectorValue::BigInt(1)),
                    Bound::Inclusive(ConnectorValue::BigInt(2)),
                )
                .unwrap(),
            ],
        )
        .unwrap(),
    );
    let make = |path| {
        let mut file = planned(read_file(path, 128, 3));
        file.file_statistics_domain = stats.clone();
        file
    };
    let mut source = split_source_for(&handle, vec![make("first"), make("second")]);
    let first = source
        .next_batch(1, &DynamicFilterSnapshot::all_complete())
        .unwrap();
    assert_eq!(first.splits()[0].path(), "first");
    // E and F agree on 1, F and D on 2, E and D on 3.
    let filter = DynamicFilterSnapshot::new(points(2, 3), true);
    let last = source.next_batch(1, &filter).unwrap();
    assert!(last.is_empty() && last.no_more_splits());
    assert_eq!(source.profile_snapshot().files_pruned, 1);
    source.close().unwrap();
}

#[test]
fn only_prepared_source_finishes_the_last_range_after_an_empty_filter() {
    let handle = handle_with(None, BTreeSet::from([amount_column()]));
    for prepared in [false, true] {
        let mut h = planned(read_file("H", 128, 3));
        h.split_offsets = vec![4, 70];
        let build = if prepared {
            IcebergSplitEnumerator::for_prepared_source
        } else {
            IcebergSplitEnumerator::try_new
        };
        let mut source = build(
            &handle,
            vec![h],
            IcebergSplitEnumeratorOptions::default(),
            false,
        )
        .unwrap();
        let first = source
            .next_batch(1, &DynamicFilterSnapshot::all_complete())
            .unwrap();
        assert_eq!(
            (first.splits()[0].start(), first.splits()[0].length()),
            (4, 66)
        );
        let last = source
            .next_batch(2, &DynamicFilterSnapshot::new(TupleDomain::none(), true))
            .unwrap();
        assert!(last.no_more_splits());
        let tail = last.splits();
        if prepared {
            assert_eq!(tail.len(), 1);
            assert_eq!((tail[0].start(), tail[0].length()), (70, 58));
        } else {
            assert!(tail.is_empty());
        }
        source.close().unwrap();
    }
}

#[test]
fn dynamic_filter_preserves_null_only_and_unknown_files_but_empty_prunes_all() {
    let amount = amount_column();
    let handle = handle_with(Some(100), BTreeSet::from([amount.clone()]));
    let constraint = |domain| {
        TupleDomain::with_column_domains(BTreeMap::from([(amount.clone(), domain)])).unwrap()
    };
    let ty = ConnectorValueType::BigInt;
    let files = || {
        let mut nulls = planned(read_file("nulls.parquet", 100, 10));
        nulls.file_statistics_domain = constraint(Domain::only_null(ty));
        let mut values = planned(read_file("values.parquet", 100, 10));
        values.file_statistics_domain = constraint(Domain::not_null(ty));
        vec![
            values,
            nulls,
            planned(read_file("unknown.parquet", 100, 10)),
        ]
    };
    for (predicate, paths) in [
        (
            constraint(Domain::only_null(ty)),
            vec!["nulls.parquet", "unknown.parquet"],
        ),
        (TupleDomain::none(), vec![]),
        (
            TupleDomain::all(),
            vec!["values.parquet", "nulls.parquet", "unknown.parquet"],
        ),
    ] {
        let filter = DynamicFilterSnapshot::new(predicate, true);
        assert!(!filter.is_empty_content_demand());
        let mut source = split_source_for(&handle, files());
        let batch = source.next_batch(8, &filter).unwrap();
        assert_eq!(
            batch.splits().iter().map(|s| s.path()).collect::<Vec<_>>(),
            paths
        );
        assert!(batch.no_more_splits());
    }
}

mod first_filter;
mod window_cursor;
