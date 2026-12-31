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

use novarocks_connector_types::TupleDomain;

use super::super::table_handle::tests::{identity_partition_spec, partitioned_schema};
use super::*;

fn reference(system_table_type: IcebergSystemTableType) -> IcebergSystemTableReference {
    IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
        system_table_type,
        metadata_file_location: "s3://warehouse/db/t/metadata/00007-abc.metadata.json".to_string(),
        table_uuid: "9d1f4c1e-6a1f-4a0b-9c3a-0f2b6d5e7a11".to_string(),
        snapshot_id: Some(11),
    })
    .expect("reference")
}

fn manifest(path: &str) -> TrinoManifestFile {
    TrinoManifestFile::try_new(TrinoManifestFileParams {
        path: path.to_string(),
        length: 4096,
        partition_spec_id: 7,
        content: TrinoManifestContent::Data,
        sequence_number: 3,
        min_sequence_number: 1,
        added_snapshot_id: 11,
        added_files_count: Some(2),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(200),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        first_row_id: Some(0),
        key_metadata: Vec::new(),
    })
    .expect("manifest")
}

fn scan(reference: IcebergSystemTableReference) -> SystemTableScan {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    SystemTableScan::from_facts(reference, FormatVersion::V2, schema, [spec], true)
        .expect("system scan")
}

fn split_enumerator(
    manifests: Vec<TrinoManifestFile>,
) -> Result<SystemManifestSplitEnumerator, ConnectorError> {
    SystemManifestSplitEnumerator::try_new(
        &scan(reference(IcebergSystemTableType::Files)),
        manifests,
    )
}

fn drain(source: &mut SystemManifestSplitEnumerator) -> Vec<SystemManifestSplit> {
    let snapshot = DynamicFilterSnapshot::<IcebergColumnHandle>::all_complete();
    let mut splits = Vec::new();
    loop {
        let batch = source.next_batch(16, &snapshot).expect("batch");
        let no_more = batch.no_more_splits();
        splits.extend(batch.into_splits());
        if no_more {
            break;
        }
    }
    splits
}

#[test]
fn the_worker_relation_set_is_closed_and_rejects_unknown_and_unspecified() {
    for (raw, expected) in [
        (1, IcebergSystemTableType::Files),
        (2, IcebergSystemTableType::Entries),
        (3, IcebergSystemTableType::Snapshots),
        (4, IcebergSystemTableType::History),
        (5, IcebergSystemTableType::Refs),
        (6, IcebergSystemTableType::Manifests),
        (8, IcebergSystemTableType::AllEntries),
        (9, IcebergSystemTableType::AllManifests),
        (10, IcebergSystemTableType::Properties),
        (11, IcebergSystemTableType::MetadataLogEntries),
    ] {
        assert_eq!(
            IcebergSystemTableType::from_proto(raw).expect("known type"),
            expected
        );
        assert_eq!(expected.to_proto() as i32, raw);
    }
    assert!(IcebergSystemTableType::from_proto(0).is_err());
    assert!(IcebergSystemTableType::from_proto(7).is_err());
    assert!(IcebergSystemTableType::from_proto(12).is_err());
    assert!(IcebergSystemTableType::from_proto(-1).is_err());
}

#[test]
fn entries_resolves_directly_and_partitions_is_not_a_worker_relation() {
    assert_eq!(
        IcebergSystemTableType::try_from_suffix("$entries").expect("entries"),
        IcebergSystemTableType::Entries
    );
    let partitions =
        IcebergSystemTableType::try_from_suffix("$partitions").expect_err("not a worker type");
    assert_eq!(partitions.kind(), ConnectorErrorKind::Unsupported);
    assert_eq!(
        IcebergSystemTableType::try_from_suffix("$all_entries").unwrap(),
        IcebergSystemTableType::AllEntries
    );
    assert_eq!(
        IcebergSystemTableType::try_from_suffix("$nope")
            .expect_err("unknown relation")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn manifest_relations_use_many_units_and_singleton_relations_use_one() {
    for kind in [
        IcebergSystemTableType::Files,
        IcebergSystemTableType::Entries,
    ] {
        assert_eq!(kind.unit_hint(), SystemTableUnitHint::ManyUnits);
        let mut source = SystemManifestSplitEnumerator::try_new(
            &scan(reference(kind)),
            vec![manifest("m0.avro"), manifest("m1.avro")],
        )
        .unwrap();
        let splits = drain(&mut source);
        assert_eq!(splits.len(), 2);
        assert!(
            splits
                .iter()
                .all(|split| split.reference() == &reference(kind))
        );
    }
    for kind in [
        IcebergSystemTableType::Snapshots,
        IcebergSystemTableType::History,
        IcebergSystemTableType::Refs,
        IcebergSystemTableType::Manifests,
    ] {
        assert_eq!(kind.unit_hint(), SystemTableUnitHint::SingleUnit);
        let split = SystemRelationSplit::try_new(reference(kind)).unwrap();
        assert_eq!(split.reference(), &reference(kind));
        assert!(
            SystemManifestSplitEnumerator::try_new(
                &scan(reference(kind)),
                vec![manifest("m0.avro")],
            )
            .is_err()
        );
    }
}

#[test]
fn files_produces_exactly_one_split_per_manifest() {
    let manifests = vec![
        manifest("m0.avro"),
        manifest("m1.avro"),
        manifest("m2.avro"),
    ];
    let mut source = split_enumerator(manifests).expect("source");
    let splits = drain(&mut source);
    assert_eq!(splits.len(), 3);
    let paths = splits
        .iter()
        .map(|split| split.manifest().path().to_string())
        .collect::<Vec<_>>();
    assert_eq!(paths, vec!["m0.avro", "m1.avro", "m2.avro"]);
    assert!(source.is_finished());
    let scan = scan(reference(IcebergSystemTableType::Files));
    for split in &splits {
        assert!(scan.validate_manifest(split).is_ok());
        assert!(ConnectorSplit::retained_size_in_bytes(split) > 0);
        assert_eq!(ConnectorSplit::split_weight(split), SplitWeight::STANDARD);
        assert!(ConnectorSplit::affinity_key(split).is_none());
    }
}

#[test]
fn files_and_entries_without_a_snapshot_are_valid_empty_sources() {
    for kind in [
        IcebergSystemTableType::Files,
        IcebergSystemTableType::Entries,
    ] {
        let mut raw = reference(kind).to_proto();
        raw.snapshot_id = None;
        let reference = IcebergSystemTableReference::from_proto(&raw).unwrap();
        let mut source =
            SystemManifestSplitEnumerator::try_new(&scan(reference), Vec::new()).unwrap();
        assert!(source.is_finished());
        assert!(drain(&mut source).is_empty());
    }
}

#[test]
fn a_snapshot_with_no_manifests_is_an_empty_relation_not_a_synthetic_split() {
    let mut source = split_enumerator(Vec::new()).expect("source");
    assert!(source.is_finished());
    assert!(drain(&mut source).is_empty());
}

#[test]
fn a_metadata_uuid_or_snapshot_mismatch_fails_closed() {
    let schema = partitioned_schema();
    let spec = identity_partition_spec(&schema);
    let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
        schema,
        spec,
        crate::iceberg::spec::SortOrder::builder()
            .build_unbound()
            .expect("sort order"),
        "s3://warehouse/db/t".to_string(),
        crate::iceberg::spec::FormatVersion::V2,
        std::collections::HashMap::new(),
    )
    .expect("metadata builder")
    .build()
    .expect("metadata")
    .metadata;

    let frozen = IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
        system_table_type: IcebergSystemTableType::Snapshots,
        metadata_file_location: "s3://warehouse/db/t/metadata/00007-abc.metadata.json".to_string(),
        table_uuid: metadata.uuid().hyphenated().to_string(),
        snapshot_id: None,
    })
    .expect("reference");
    assert!(frozen.verify_loaded_metadata(&metadata).is_ok());

    // A location reused by another table must never silently answer.
    let wrong_uuid = reference(IcebergSystemTableType::Snapshots);
    let error = wrong_uuid
        .verify_loaded_metadata(&metadata)
        .expect_err("uuid mismatch");
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);

    // A snapshot that is absent must not fall back to the current one.
    let missing_snapshot =
        IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
            schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
            system_table_type: IcebergSystemTableType::Snapshots,
            metadata_file_location: "s3://warehouse/db/t/metadata/00007-abc.metadata.json"
                .to_string(),
            table_uuid: metadata.uuid().hyphenated().to_string(),
            snapshot_id: Some(4242),
        })
        .expect("reference");
    assert_eq!(
        missing_snapshot
            .verify_loaded_metadata(&metadata)
            .expect_err("snapshot mismatch")
            .kind(),
        ConnectorErrorKind::CorruptData
    );
}

#[test]
fn a_reference_rejects_malformed_identity_and_allows_snapshotless_manifest_relations() {
    let mut params = IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "t").expect("name"),
        system_table_type: IcebergSystemTableType::Files,
        metadata_file_location: "s3://warehouse/db/t/metadata/00007-abc.metadata.json".to_string(),
        table_uuid: "9d1f4c1e-6a1f-4a0b-9c3a-0f2b6d5e7a11".to_string(),
        snapshot_id: Some(11),
    };
    assert!(IcebergSystemTableReference::try_new(params.clone()).is_ok());

    params.table_uuid = "not-a-uuid".to_string();
    assert!(IcebergSystemTableReference::try_new(params.clone()).is_err());
    params.table_uuid = "9d1f4c1e-6a1f-4a0b-9c3a-0f2b6d5e7a11".to_string();

    params.metadata_file_location = "s3://warehouse/db/t/metadata/".to_string();
    assert!(IcebergSystemTableReference::try_new(params.clone()).is_err());
    params.metadata_file_location =
        "s3://warehouse/db/t/metadata/00007-abc.metadata.json".to_string();

    // A snapshotless files/entries reference denotes zero manifest units;
    // it does not select a later snapshot. The temporary connector-owned
    // partitions relation still needs a snapshot until P06 removes it.
    params.snapshot_id = None;
    assert!(IcebergSystemTableReference::try_new(params.clone()).is_ok());
    params.system_table_type = IcebergSystemTableType::Entries;
    assert!(IcebergSystemTableReference::try_new(params.clone()).is_ok());
    params.system_table_type = IcebergSystemTableType::Refs;
    assert!(IcebergSystemTableReference::try_new(params).is_ok());
}

#[test]
fn an_encrypted_manifest_is_stably_unsupported() {
    let error = TrinoManifestFile::try_new(TrinoManifestFileParams {
        path: "m0.avro".to_string(),
        length: 1,
        partition_spec_id: 7,
        content: TrinoManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: 11,
        added_files_count: None,
        existing_files_count: None,
        deleted_files_count: None,
        added_rows_count: None,
        existing_rows_count: None,
        deleted_rows_count: None,
        first_row_id: None,
        key_metadata: vec![1, 2, 3],
    })
    .expect_err("encrypted manifest");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn a_reference_and_a_files_split_round_trip_through_the_wire() {
    for relation in [
        IcebergSystemTableType::Files,
        IcebergSystemTableType::Entries,
        IcebergSystemTableType::Snapshots,
        IcebergSystemTableType::History,
        IcebergSystemTableType::Refs,
        IcebergSystemTableType::Manifests,
    ] {
        let frozen = reference(relation);
        let decoded =
            IcebergSystemTableReference::from_proto(&frozen.to_proto()).expect("decoded reference");
        assert_eq!(decoded, frozen);
    }

    let mut source =
        split_enumerator(vec![manifest("m0.avro"), manifest("m1.avro")]).expect("source");
    for split in drain(&mut source) {
        let decoded = SystemManifestSplit::from_proto(&split.to_proto()).expect("decoded split");
        assert_eq!(decoded.manifest(), split.manifest());

        assert_eq!(decoded.reference(), split.reference());
        assert_eq!(
            decoded.retained_size_in_bytes(),
            split.retained_size_in_bytes()
        );
    }
}

#[test]
fn a_manifest_naming_an_unknown_partition_spec_fails_closed() {
    let scan = scan(reference(IcebergSystemTableType::Files));
    let mut foreign = manifest("m1.avro");
    foreign = TrinoManifestFile::try_new(TrinoManifestFileParams {
        path: foreign.path().to_string(),
        length: foreign.length(),
        partition_spec_id: 99,
        content: foreign.content(),
        sequence_number: foreign.sequence_number(),
        min_sequence_number: foreign.min_sequence_number(),
        added_snapshot_id: foreign.added_snapshot_id(),
        added_files_count: foreign.added_files_count(),
        existing_files_count: foreign.existing_files_count(),
        deleted_files_count: foreign.deleted_files_count(),
        added_rows_count: foreign.added_rows_count(),
        existing_rows_count: foreign.existing_rows_count(),
        deleted_rows_count: foreign.deleted_rows_count(),
        first_row_id: foreign.first_row_id(),
        key_metadata: Vec::new(),
    })
    .expect("manifest");
    assert!(SystemManifestSplitEnumerator::try_new(&scan, vec![foreign.clone()]).is_err());
    let split = SystemManifestSplit::try_new(scan.reference().clone(), foreign).unwrap();
    assert_eq!(
        scan.validate_manifest(&split).unwrap_err().kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn an_unsatisfiable_dynamic_filter_finishes_without_a_split() {
    let mut source = split_enumerator(vec![manifest("m0.avro")]).expect("source");
    let snapshot = DynamicFilterSnapshot::<IcebergColumnHandle>::new(TupleDomain::none(), true);
    let batch = source.next_batch(16, &snapshot).expect("batch");
    assert!(batch.is_empty());
    assert!(batch.no_more_splits());
    assert!(source.is_finished());
}
