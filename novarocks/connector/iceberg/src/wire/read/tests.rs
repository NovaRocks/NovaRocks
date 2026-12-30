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

//! Exercise the private scanner and validated DTO conversions before the
//! connector API erases their concrete types and ledger observations.

mod size;

use super::*;
use crate::typed_read::column_handle::encode_value;
use novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
    ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
};

fn header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
    ConnectorEnvelopeHeader::new(
        ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
        CatalogHandle::new(
            CatalogName::try_from_canonical("lake").unwrap(),
            CatalogVersion::from_bytes([7; 32]),
        ),
        category,
    )
}

fn limits() -> ConnectorDecodeLimits {
    ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1 << 20, 100_000, 64).unwrap()
}

fn decode_with<T>(
    category: ConnectorCodecCategory,
    payload: &[u8],
) -> Result<T, ConnectorCodecError>
where
    IcebergReadWireCodec: ConnectorPrivateDecoder<T>,
{
    let header = header(category);
    let mut ledger = ConnectorDecodeLedger::new(limits());
    IcebergReadWireCodec.decode_private(
        payload,
        &mut ConnectorDecodeContext::new(&header, &mut ledger),
    )
}

fn primitive_column() -> IcebergColumnHandle {
    IcebergColumnHandle::try_new(IcebergColumnHandleParams {
        base_column_identity: ColumnIdentity::try_new(
            1,
            "id",
            ColumnIdentityCategory::Primitive,
            vec![],
        )
        .unwrap(),
        base_type_json: "\"long\"".to_string(),
        field_id_path: vec![],
        type_json: "\"long\"".to_string(),
        nullable: false,
        comment: Some("primary id".to_string()),
    })
    .unwrap()
}

#[test]
fn table_column_and_independent_read_view_round_trip() {
    let view = IcebergReadView::new(HiveTransactionHandle::new(true, [3; 16]));
    let payload = IcebergReadWireCodec.encode_private(&view).unwrap();
    let decoded: IcebergReadView = decode_with(ConnectorCodecCategory::ReadView, &payload).unwrap();
    assert!(decoded.transaction().auto_commit());
    assert_eq!(decoded.transaction().uuid(), &[3; 16]);

    let column = primitive_column();
    let payload = IcebergReadWireCodec.encode_private(&column).unwrap();
    let decoded: IcebergColumnHandle =
        decode_with(ConnectorCodecCategory::ReadColumn, &payload).unwrap();
    assert_eq!(decoded, column);

    let relation = IcebergRuntimeRelation::SystemTable(SystemTableScan::empty_for_test(
        IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
            schema_table_name: SchemaTableName::try_new("db", "events").unwrap(),
            system_table_type: IcebergSystemTableType::Files,
            metadata_file_location: "s3://warehouse/db/events/metadata/v1.json".to_string(),
            table_uuid: "00000000-0000-0000-0000-000000000007".to_string(),
            snapshot_id: Some(11),
        })
        .unwrap(),
    ));
    let payload = IcebergReadWireCodec.encode_private(&relation).unwrap();
    let decoded: IcebergRuntimeRelation =
        decode_with(ConnectorCodecCategory::ReadTable, &payload).unwrap();
    match decoded {
        IcebergRuntimeRelation::SystemTable(value) => {
            assert_eq!(value.reference().snapshot_id(), Some(11));
            assert_eq!(value.reference().schema_table_name().table_name(), "events");
        }
        _ => panic!("expected system table relation"),
    }

    let header = header(ConnectorCodecCategory::ReadTable);
    for parquet_use_column_index in [None, Some(false), Some(true)] {
        let execution = IcebergReadExecution {
            credential_set_id: Some(novarocks_connector_types::CredentialSetId::new()),
            parquet_use_column_index,
            ..IcebergReadExecution::default()
        };
        let payload = IcebergReadWireCodec
            .encode_read_table(&relation, execution)
            .unwrap();
        let mut ledger = ConnectorDecodeLedger::new(limits());
        let (_, decoded) = IcebergReadWireCodec
            .decode_read_table(
                &payload,
                &mut ConnectorDecodeContext::new(&header, &mut ledger),
            )
            .unwrap();
        assert_eq!(decoded.parquet_use_column_index, parquet_use_column_index);
    }
}

#[test]
fn frozen_write_target_partition_type_round_trips_through_closed_read_wire() {
    use crate::delete_semantics::{PinnedEndpointFacts, ReadDomain, ReadObservationId};
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, Transform, Type,
    };
    use crate::typed_read::IcebergPinnedDataFileSet;
    use crate::typed_read::schema_binding::MutationMetadataSchema;

    let schema = Arc::new(
        Schema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
    );
    for partitioned in [false, true] {
        let spec = PartitionSpec::builder(schema.clone()).with_spec_id(0);
        let spec = if partitioned {
            spec.add_partition_field("id", "part", Transform::Identity)
                .unwrap()
        } else {
            spec
        }
        .build()
        .unwrap();
        let endpoint = PinnedEndpointFacts::try_new(
            uuid::Uuid::from_bytes([2; 16]),
            "s3://warehouse/events/metadata/v1.json",
            11,
            &schema,
            std::slice::from_ref(&spec),
        )
        .unwrap();
        let mutation =
            MutationMetadataSchema::from_endpoint(&endpoint, FormatVersion::V2, [spec]).unwrap();
        let json = serde_json::to_string(mutation.partition_type()).unwrap();
        let paths = ["s3://warehouse/events/data/file.parquet"];
        let pinned = if partitioned {
            IcebergPinnedDataFileSet::for_data_rewrite(paths).unwrap()
        } else {
            IcebergPinnedDataFileSet::try_new(paths).unwrap()
        };
        let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "events").unwrap(),
            snapshot_id: Some(11),
            table_schema_json: endpoint.schema_json().to_string(),
            spec_id: Some(0),
            partition_spec_jsons: endpoint
                .partition_spec_jsons()
                .iter()
                .map(|(id, json)| (*id, json.to_string()))
                .collect(),
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: Default::default(),
            name_mapping_json: None,
            table_location: "s3://warehouse/events".into(),
            storage_properties: Default::default(),
            pinned_data_files: Some(pinned.clone()),
            read_domain: Some(Arc::new(ReadDomain::new(
                ReadObservationId::try_new([3; 16]).unwrap(),
                endpoint,
            ))),
        })
        .unwrap()
        .with_mutation_partition_type(Some(json.clone()))
        .unwrap();
        let payload = IcebergReadWireCodec
            .encode_private(&IcebergRuntimeRelation::Table(table))
            .unwrap();
        let decoded = decode_with(ConnectorCodecCategory::ReadTable, &payload).unwrap();
        let IcebergRuntimeRelation::Table(table) = decoded else {
            panic!("expected a frozen Iceberg table");
        };
        assert_eq!(table.pinned_data_files(), Some(&pinned));
        assert_eq!(table.is_data_rewrite_read(), partitioned);
        assert_eq!(table.mutation_partition_type_json(), Some(json.as_str()));
        let decoded_type = table.mutation_metadata().unwrap().unwrap();
        assert_eq!(decoded_type.partition_type(), mutation.partition_type());
        assert_eq!(
            decoded_type.partition_type().fields().len(),
            usize::from(partitioned)
        );
    }
}

#[test]
fn split_round_trip_cross_checks_public_scheduling_facts() {
    let split = IcebergReadSplit::Data(
        IcebergSplit::try_new(IcebergSplitParams {
            path: "s3://warehouse/db/events/data.parquet".to_string(),
            start: 0,
            length: 32,
            file_size: 32,
            file_record_count: 1,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json: crate::typed_read::split::tests::partition_json(),
            deletes: vec![].into(),
            file_statistics_domain: TupleDomain::all(),
            data_sequence_number: Some(1),
            added_snapshot_id: Some(47),
            file_first_row_id: None,
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
            affinity_key: Some("events".to_string()),
        })
        .unwrap(),
    );
    let payload = IcebergReadWireCodec.encode_private(&split).unwrap();
    let facts = ConnectorReadSplitFacts::new(
        true,
        vec![],
        Some("events"),
        SplitWeight::STANDARD,
        split.retained_size_in_bytes(),
    );
    let header = header(ConnectorCodecCategory::ReadSplit);
    let mut ledger = ConnectorDecodeLedger::new(limits());
    let decoded = IcebergReadWireCodec
        .decode_split_private(
            &payload,
            &facts,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap();
    assert_eq!(decoded.affinity_key(), Some("events"));
    let IcebergReadSplit::Data(data) = decoded else {
        panic!("expected a data split")
    };
    assert_eq!(data.added_snapshot_id(), Some(47));

    let bad_facts = ConnectorReadSplitFacts::new(
        true,
        vec![],
        Some("events"),
        SplitWeight::STANDARD,
        split.retained_size_in_bytes() + 1,
    );
    let mut ledger = ConnectorDecodeLedger::new(limits());
    let error = IcebergReadWireCodec
        .decode_split_private(
            &payload,
            &bad_facts,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap_err();
    assert_eq!(error.kind(), &ConnectorCodecErrorKind::InconsistentFields);
}

#[test]
fn split_projection_preserves_long_identity_and_encodable_metric_sides() {
    use crate::delete_semantics::TypedPartition;
    use crate::iceberg::spec::{
        Literal, NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Transform, Type,
    };
    use novarocks_connector_types::MAX_CONNECTOR_VALUE_BYTES;

    let schema = Schema::builder()
        .with_fields(
            [
                (1, "text_key", PrimitiveType::String),
                (2, "bytes_key", PrimitiveType::Binary),
                (3, "partition_key", PrimitiveType::String),
            ]
            .map(|(id, name, ty)| Arc::new(NestedField::optional(id, name, Type::Primitive(ty)))),
        )
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("partition_key", "part", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    for bytes in [MAX_CONNECTOR_VALUE_BYTES, MAX_CONNECTOR_VALUE_BYTES + 1] {
        let text = "m".repeat(bytes);
        let partition = Struct::from_iter([Some(Literal::string(&text))]);
        let json = TypedPartition::bind(&spec, &schema, &partition)
            .unwrap()
            .to_json_string();
        let file_statistics_domain =
            crate::typed_boundary::projected_file_stats(&schema, &spec, partition, bytes);
        let split = IcebergReadSplit::Data(
            IcebergSplit::try_new(IcebergSplitParams {
                path: "s3://warehouse/db/events/data.parquet".to_string(),
                start: 0,
                length: 32,
                file_size: 32,
                file_record_count: 1,
                file_format: IcebergFileFormat::Parquet,
                partition_spec_id: spec.spec_id(),
                partition_data_json: json.clone(),
                deletes: vec![].into(),
                file_statistics_domain: file_statistics_domain.clone(),
                data_sequence_number: Some(1),
                added_snapshot_id: None,
                file_first_row_id: None,
                decryption_data: None,
                split_weight: SplitWeight::STANDARD,
                affinity_key: Some("events".to_string()),
            })
            .unwrap(),
        );
        let payload = IcebergReadWireCodec.encode_private(&split).unwrap();
        let facts = ConnectorReadSplitFacts::new(
            true,
            vec![],
            Some("events"),
            SplitWeight::STANDARD,
            split.retained_size_in_bytes(),
        );
        let header = header(ConnectorCodecCategory::ReadSplit);
        let mut ledger = ConnectorDecodeLedger::new(decode_limits(payload.len()).unwrap());
        let decoded = IcebergReadWireCodec
            .decode_split_private(
                &payload,
                &facts,
                &mut ConnectorDecodeContext::new(&header, &mut ledger),
            )
            .unwrap();
        let IcebergReadSplit::Data(data) = decoded else {
            panic!("expected a data split")
        };
        assert_eq!(data.added_snapshot_id(), None);
        assert_eq!(data.partition_data_json(), json);
        assert_eq!(data.file_statistics_domain(), &file_statistics_domain);
        let domain = |id| {
            data.file_statistics_domain()
                .domain_for(&IcebergColumnHandle::base_column_of(&schema, id).unwrap())
                .unwrap()
        };
        let string = |s: &str| ConnectorValue::Varchar(Arc::from(s));
        for id in [1, 3] {
            assert!(!domain(id).null_allowed());
            assert!(domain(id).values().contains_value(&string(&text)).unwrap());
            assert!(!domain(id).values().contains_value(&string("")).unwrap());
            if bytes == MAX_CONNECTOR_VALUE_BYTES {
                assert!(!domain(id).values().contains_value(&string("n")).unwrap());
            }
        }
        assert!(domain(2).null_allowed());
        let binary = |v: Vec<u8>| ConnectorValue::Varbinary(v.into());
        assert!(
            domain(2)
                .values()
                .contains_value(&binary(vec![0x10; bytes]))
                .unwrap()
        );
        assert!(
            !domain(2)
                .values()
                .contains_value(&binary(vec![0xff, 0]))
                .unwrap()
        );
        if bytes == MAX_CONNECTOR_VALUE_BYTES {
            assert!(!domain(2).values().contains_value(&binary(vec![0])).unwrap());
        }
    }
}

#[test]
fn metadata_work_unit_round_trip_preserves_exact_reference_and_manifest() {
    use crate::iceberg::spec::{PrimitiveType, Type};
    let reference = |kind| {
        IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
            schema_table_name: SchemaTableName::try_new("db", "t").unwrap(),
            system_table_type: kind,
            metadata_file_location: "s3://warehouse/db/t/metadata/v1.json".into(),
            table_uuid: "9d1f4c1e-6a1f-4a0b-9c3a-0f2b6d5e7a11".into(),
            snapshot_id: Some(11),
        })
        .unwrap()
    };
    let table_schema = crate::iceberg::spec::Schema::builder()
        .with_fields([Arc::new(crate::iceberg::spec::NestedField::optional(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap();
    let spec: crate::iceberg::spec::PartitionSpec = serde_json::from_value(serde_json::json!({
        "spec-id":0,"fields":[{"field-id":1000,"source-id":1,"name":"p","transform":"identity"}]
    }))
    .unwrap();
    let manifest = TrinoManifestFile::try_new(TrinoManifestFileParams {
        path: "s3://warehouse/db/t/metadata/m0.avro".into(),
        length: 1024,
        partition_spec_id: spec.spec_id(),
        content: TrinoManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 7,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(3),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        first_row_id: None,
        key_metadata: Vec::new(),
    })
    .unwrap();
    let mut splits = vec![IcebergReadSplit::SystemRelation(
        SystemRelationSplit::try_new(reference(IcebergSystemTableType::Snapshots)).unwrap(),
    )];
    for kind in [
        IcebergSystemTableType::Files,
        IcebergSystemTableType::Entries,
    ] {
        let scan = SystemTableScan::from_facts(
            reference(kind),
            crate::iceberg::spec::FormatVersion::V3,
            table_schema.clone(),
            [spec.clone()],
            true,
        )
        .unwrap();
        let mut raw = encode_system_scan(&scan).unwrap();
        assert_eq!(raw.partition_slot_field_ids, vec![1000]);
        let mut ledger = ConnectorDecodeLedger::new(limits());
        let table_header = header(ConnectorCodecCategory::ReadTable);
        raw.partition_slot_field_ids[0] = 9999;
        let error = decode_system_scan(
            &raw,
            &mut ConnectorDecodeContext::new(&table_header, &mut ledger),
        )
        .unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::InvalidValue);
        assert_eq!(
            error.path().to_string(),
            "system_scan.partition_slot_field_ids"
        );
        let relation = IcebergRuntimeRelation::SystemTable(scan);
        let table_wire = IcebergReadWireCodec.encode_private(&relation).unwrap();
        let IcebergRuntimeRelation::SystemTable(decoded) =
            decode_with(ConnectorCodecCategory::ReadTable, &table_wire).unwrap()
        else {
            panic!("expected metadata scan");
        };
        assert_eq!(decoded.reference(), &reference(kind));
        assert_eq!(decoded.partitions().field_ids(), vec![1000]);
        assert!(decoded.table_has_variant_history());
        for path in [manifest.path(), "s3://warehouse/db/t/metadata/m1.avro"] {
            let mut descriptor = manifest.to_proto();
            descriptor.path = path.to_owned();
            let split = SystemManifestSplit::try_new(
                reference(kind),
                TrinoManifestFile::from_proto(&descriptor).unwrap(),
            )
            .unwrap();
            assert!(decoded.validate_manifest(&split).is_ok());
            let payload = encode_files_split(&split).encode_to_vec();
            assert!(
                !payload
                    .windows(raw.table_schema_json.len())
                    .any(|window| { window == raw.table_schema_json.as_bytes() })
            );
            splits.push(IcebergReadSplit::SystemManifest(split));
        }
    }
    for split in splits {
        let payload = IcebergReadWireCodec.encode_private(&split).unwrap();
        let facts = ConnectorReadSplitFacts::new(
            true,
            vec![],
            None::<&str>,
            SplitWeight::STANDARD,
            split.retained_size_in_bytes(),
        );
        let header = header(ConnectorCodecCategory::ReadSplit);
        let mut ledger = ConnectorDecodeLedger::new(limits());
        let decoded = IcebergReadWireCodec
            .decode_split_private(
                &payload,
                &facts,
                &mut ConnectorDecodeContext::new(&header, &mut ledger),
            )
            .unwrap();
        match (split, decoded) {
            (IcebergReadSplit::SystemRelation(before), IcebergReadSplit::SystemRelation(after)) => {
                assert_eq!(before.reference(), after.reference());
            }
            (IcebergReadSplit::SystemManifest(before), IcebergReadSplit::SystemManifest(after)) => {
                assert_eq!(before.reference(), after.reference());
                assert_eq!(before.manifest(), after.manifest());
                assert_eq!(after.reference().snapshot_id(), Some(11));
                assert_eq!(after.manifest().added_snapshot_id(), 7);
            }
            _ => panic!("metadata work unit kind changed"),
        }
    }
}

#[test]
fn planned_suffix_wire_expansion_preserves_public_descriptor_charge() {
    use crate::delete_semantics::*;
    use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use crate::typed_read::split::IcebergSplitDeletes;
    use std::sync::Arc;
    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "tenant",
                Type::Primitive(PrimitiveType::Long),
            )),
        ])
        .with_identifier_field_ids([2, 1])
        .build()
        .unwrap();
    let spec = crate::iceberg::spec::PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .build()
        .unwrap();
    let domain = Arc::new(ReadDomain::new(
        ReadObservationId::try_new([31; 16]).unwrap(),
        PinnedEndpointFacts::try_new(
            uuid::Uuid::from_bytes([32; 16]),
            "s3://warehouse/metadata/identifiers.json",
            11,
            &schema,
            std::slice::from_ref(&spec),
        )
        .unwrap(),
    ));
    let table = IcebergRuntimeRelation::Table(
        IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "identifier_events").unwrap(),
            snapshot_id: Some(11),
            read_domain: Some(domain.clone()),
            table_schema_json: domain.endpoint().schema_json().to_string(),
            spec_id: Some(0),
            partition_spec_jsons: domain
                .endpoint()
                .partition_spec_jsons()
                .iter()
                .map(|(id, json)| (*id, json.to_string()))
                .collect(),
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: Default::default(),
            name_mapping_json: None,
            table_location: "s3://warehouse/identifier_events".to_string(),
            storage_properties: Default::default(),
            pinned_data_files: None,
        })
        .unwrap(),
    );
    let table_payload = IcebergReadWireCodec.encode_private(&table).unwrap();
    let decoded: IcebergRuntimeRelation =
        decode_with(ConnectorCodecCategory::ReadTable, &table_payload).unwrap();
    let IcebergRuntimeRelation::Table(decoded_table) = decoded else {
        unreachable!()
    };
    assert_eq!(decoded_table.read_domain(), Some(&domain));
    let identifiers = decoded_table
        .read_domain()
        .unwrap()
        .endpoint()
        .schema()
        .unwrap();
    assert_eq!(
        identifiers
            .identifier_field_ids()
            .collect::<std::collections::HashSet<_>>(),
        [1, 2].into_iter().collect()
    );
    let partition =
        TypedPartition::bind(&spec, &schema, &crate::iceberg::spec::Struct::empty()).unwrap();
    let data_path = "s3://warehouse/independently-frozen/data.parquet";
    let files = [
        (
            "s3://warehouse/delete/short.parquet",
            DeleteKind::Equality(EqualityFieldGroup::bind(&[2, 1], &schema).unwrap()),
            2,
        ),
        (
            "s3://warehouse/delete/a-much-longer-path.parquet",
            DeleteKind::Equality(EqualityFieldGroup::bind(&[2, 1], &schema).unwrap()),
            7,
        ),
        (
            "s3://warehouse/delete/position.parquet",
            DeleteKind::Position {
                exact_target: Some(Arc::from(data_path)),
            },
            1,
        ),
    ];
    let observation = DeleteObservation::from_manifests([ManifestDeleteObservation {
        manifest_path: Arc::from("s3://warehouse/metadata/delete-manifest.avro"),
        entries: files
            .into_iter()
            .map(|(path, kind, sequence)| RawDeleteEntry {
                added_snapshot_id: Some(sequence + 100),
                sequence: EntrySequence {
                    format_version: crate::iceberg::spec::FormatVersion::V2,
                    status: crate::iceberg::spec::ManifestStatus::Existing,
                    data_sequence: Some(sequence),
                    manifest_sequence: 9,
                },
                file: RawDeleteFile {
                    address: DeleteContentAddress::file(path).unwrap(),
                    kind,
                    partition: partition.clone(),
                    read: DeleteReadFacts {
                        format: DeleteFormat::Parquet,
                        file_size: 32,
                        record_count: 2,
                        key_metadata: Arc::from([3u8, 9]),
                    },
                    metrics: FileMetrics::default(),
                },
            })
            .collect(),
    }])
    .unwrap();
    let index = DeleteCandidateIndex::try_new(domain.clone(), observation).unwrap();
    for sequence in [1, 3, 8] {
        let data = DataFileFact::try_new(
            data_path,
            DataSequenceNumber::try_new(sequence).unwrap(),
            partition.clone(),
            10,
            FileMetrics::default(),
        )
        .unwrap();
        let view = index
            .for_data(&data)
            .unwrap()
            .load_view(StatisticsPolicy::Disabled);
        let split = IcebergReadSplit::Data(
            IcebergSplit::try_new(IcebergSplitParams {
                path: data_path.to_string(),
                start: 0,
                length: 64,
                file_size: 64,
                file_record_count: 10,
                file_format: IcebergFileFormat::Parquet,
                partition_spec_id: 0,
                partition_data_json: partition.to_json_string(),
                deletes: IcebergSplitDeletes::Planned(view),
                file_statistics_domain: TupleDomain::all(),
                data_sequence_number: Some(sequence),
                added_snapshot_id: None,
                file_first_row_id: None,
                decryption_data: None,
                split_weight: SplitWeight::STANDARD,
                affinity_key: None,
            })
            .unwrap(),
        );
        let payload = IcebergReadWireCodec.encode_private(&split).unwrap();
        let facts = ConnectorReadSplitFacts::new(
            true,
            vec![],
            None::<String>,
            SplitWeight::STANDARD,
            split.retained_size_in_bytes(),
        );
        let header = header(ConnectorCodecCategory::ReadSplit);
        let mut ledger = ConnectorDecodeLedger::new(limits());
        let decoded = IcebergReadWireCodec
            .decode_split_private(
                &payload,
                &facts,
                &mut ConnectorDecodeContext::new(&header, &mut ledger),
            )
            .unwrap();
        assert_eq!(
            decoded.retained_size_in_bytes(),
            split.retained_size_in_bytes()
        );
        let IcebergReadSplit::Data(before) = &split else {
            unreachable!()
        };
        let IcebergReadSplit::Data(after) = decoded else {
            unreachable!()
        };
        assert_eq!(
            before.deletes().to_vec().unwrap(),
            after.deletes().to_vec().unwrap()
        );
        assert!(matches!(after.deletes(), IcebergSplitDeletes::Decoded(_)));
        for delete in after.deletes().iter() {
            let delete = delete.unwrap();
            assert_eq!(
                delete.added_snapshot_id(),
                Some(delete.data_sequence_number() + 100)
            );
        }
    }
}

fn decode_view_bytes(payload: &[u8], limits: ConnectorDecodeLimits) -> ConnectorCodecError {
    let header = header(ConnectorCodecCategory::ReadView);
    let mut ledger = ConnectorDecodeLedger::new(limits);
    <IcebergReadWireCodec as ConnectorPrivateDecoder<IcebergReadView>>::decode_private(
        &IcebergReadWireCodec,
        payload,
        &mut ConnectorDecodeContext::new(&header, &mut ledger),
    )
    .unwrap_err()
}

#[test]
fn strict_scanner_rejects_unknown_duplicate_wrong_wire_and_nested_corruption() {
    assert_eq!(
        decode_view_bytes(&[0x10, 1], limits()).kind(),
        &ConnectorCodecErrorKind::UnknownField
    );
    assert_eq!(
        decode_view_bytes(&[0x08, 1], limits()).kind(),
        &ConnectorCodecErrorKind::InvalidValue
    );

    let transaction = dto::HiveTransactionHandle {
        auto_commit: true,
        uuid: vec![1; 16],
    }
    .encode_to_vec();
    let mut duplicated = Vec::new();
    for _ in 0..2 {
        duplicated.push(0x0a);
        duplicated.push(transaction.len() as u8);
        duplicated.extend_from_slice(&transaction);
    }
    assert_eq!(
        decode_view_bytes(&duplicated, limits()).kind(),
        &ConnectorCodecErrorKind::DuplicateField
    );

    let mut nested_unknown = transaction.clone();
    nested_unknown.extend_from_slice(&[0x18, 1]);
    let mut payload = vec![0x0a, nested_unknown.len() as u8];
    payload.extend_from_slice(&nested_unknown);
    assert_eq!(
        decode_view_bytes(&payload, limits()).kind(),
        &ConnectorCodecErrorKind::UnknownField
    );

    let nested_wrong_wire = [0x08, 1, 0x10, 1];
    let mut payload = vec![0x0a, nested_wrong_wire.len() as u8];
    payload.extend_from_slice(&nested_wrong_wire);
    assert_eq!(
        decode_view_bytes(&payload, limits()).kind(),
        &ConnectorCodecErrorKind::InvalidValue
    );
}

#[test]
fn strict_scanner_enforces_nested_depth_and_scalar_budget() {
    let nested = dto::ColumnIdentity {
        field_id: 1,
        name: "root".to_string(),
        category: dto::ColumnIdentityCategory::Struct as i32,
        children: vec![dto::ColumnIdentity {
            field_id: 2,
            name: "child".to_string(),
            category: dto::ColumnIdentityCategory::Primitive as i32,
            children: vec![],
        }],
    };
    let raw = dto::IcebergColumnHandle {
        base_column_identity: Some(nested),
        base_type_json: "{}".to_string(),
        field_id_path: vec![1],
        type_json: "{}".to_string(),
        nullable: true,
        comment: None,
        scalar_integer_domain: None,
        table_changes_role: 0,
    }
    .encode_to_vec();
    let header = header(ConnectorCodecCategory::ReadColumn);
    for limits in [
        ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1 << 20, 100, 1).unwrap(),
        ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1, 100, 64).unwrap(),
    ] {
        let mut ledger = ConnectorDecodeLedger::new(limits);
        let error =
            <IcebergReadWireCodec as ConnectorPrivateDecoder<IcebergColumnHandle>>::decode_private(
                &IcebergReadWireCodec,
                &raw,
                &mut ConnectorDecodeContext::new(&header, &mut ledger),
            )
            .unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::Capacity);
    }
}

#[test]
fn strict_private_value_wire_preserves_smallint_and_timestamp_millis() {
    for value in [
        ConnectorValue::SmallInt(i16::MIN),
        ConnectorValue::SmallInt(i16::MAX),
        ConnectorValue::TimestampMillis(-1_704_067_200_123),
        ConnectorValue::TimestampMillis(1_704_067_200_123),
    ] {
        let encoded = encode_value(&value).encode_to_vec();
        let header = header(ConnectorCodecCategory::ReadTable);
        let mut ledger = ConnectorDecodeLedger::new(limits());
        let raw: dto::Value = decode_root(
            &encoded,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
            ConnectorFieldPath::root("value"),
            Schema::Value,
        )
        .expect("strict value wire");
        assert_eq!(
            decode_value(
                &raw,
                value.value_type(),
                &mut ConnectorDecodeContext::new(&header, &mut ledger)
            )
            .expect("decoded value"),
            value
        );
    }
}
#[test]
fn scalar_integer_private_payload_roundtrip_is_closed_and_preserves_authority() {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
    use crate::scalar_integer_domain::ScalarIntegerDomain;
    let schema = IcebergSchema::builder()
        .with_fields(vec![Arc::new(NestedField::optional(
            17,
            "tiny",
            Type::Primitive(PrimitiveType::Int),
        ))])
        .build()
        .unwrap();
    let column = IcebergColumnHandle::base_column_of(&schema, 17)
        .unwrap()
        .with_scalar_integer_domain(Some(ScalarIntegerDomain::Int8))
        .unwrap();
    let payload = IcebergReadWireCodec.encode_private(&column).unwrap();
    let decoded: IcebergColumnHandle =
        decode_with(ConnectorCodecCategory::ReadColumn, &payload).unwrap();
    assert_eq!(decoded, column);
    assert_eq!(column.dereference(&[]).unwrap(), column);
    let mut invalid = encode_column(&column);
    invalid.scalar_integer_domain = Some("int32".to_string());
    assert!(
        decode_with::<IcebergColumnHandle>(
            ConnectorCodecCategory::ReadColumn,
            &invalid.encode_to_vec()
        )
        .is_err()
    );
    invalid.scalar_integer_domain = Some("tinyint".to_string());
    invalid.type_json = serde_json::to_string(&Type::Primitive(PrimitiveType::Long)).unwrap();
    invalid.base_type_json = invalid.type_json.clone();
    assert!(
        decode_with::<IcebergColumnHandle>(
            ConnectorCodecCategory::ReadColumn,
            &invalid.encode_to_vec()
        )
        .is_err()
    );
}

mod change_window_wire_tests {
    use super::*;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
        ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
    };

    fn scan<T: Message + Default>(bytes: &[u8], schema: Schema) -> Result<T, ConnectorCodecError> {
        let header = ConnectorEnvelopeHeader::new(
            ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
            CatalogHandle::new(
                CatalogName::try_from_canonical("lake").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            ConnectorCodecCategory::ReadSplit,
        );
        let mut ledger = ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1 << 20, 100_000, 64).unwrap(),
        );
        decode_root(
            bytes,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
            ConnectorFieldPath::root("change_split"),
            schema,
        )
    }

    #[test]
    fn retired_partial_change_variants_and_removed_file_prior_field_are_rejected() {
        for retired in [11_u8, 12_u8] {
            let error =
                scan::<dto::IcebergChangeSplit>(&[(retired << 3) | 2, 0], Schema::ChangeSplit)
                    .unwrap_err();
            assert_eq!(error.kind(), &ConnectorCodecErrorKind::UnknownField);
        }
        let error =
            scan::<dto::IcebergDeletedDataFileRows>(&[0x12, 0], Schema::DeletedDataFileRows)
                .unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::UnknownField);
    }

    #[test]
    fn complete_endpoint_wire_has_one_owner_and_validates_both_delete_lists() {
        let difference = dto::IcebergVisibilityDifference {
            data: None,
            from_deletes: vec![],
            to_deletes: vec![],
        };
        let raw = dto::IcebergChangeSplit {
            rows: Some(dto::iceberg_change_split::Rows::VisibilityDifference(
                difference,
            )),
        };
        let encoded = raw.encode_to_vec();
        let decoded: dto::IcebergChangeSplit = scan(&encoded, Schema::ChangeSplit).unwrap();
        assert_eq!(decoded, raw);
        let mut duplicated = encoded.clone();
        duplicated.extend_from_slice(&encoded);
        assert_eq!(
            scan::<dto::IcebergChangeSplit>(&duplicated, Schema::ChangeSplit)
                .unwrap_err()
                .kind(),
            &ConnectorCodecErrorKind::DuplicateField
        );
        // Both complete endpoint lists recurse through the strict delete schema.
        for field in [2_u8, 3_u8] {
            let invalid_delete = [(field << 3) | 2, 2, 0xf8, 0x01];
            assert!(
                scan::<dto::IcebergVisibilityDifference>(
                    &invalid_delete,
                    Schema::VisibilityDifference
                )
                .is_err()
            );
        }
    }
}

mod compile_control_tests {
    use super::*;
    use std::sync::Mutex;

    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
        ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
    };
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

    #[derive(Default)]
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            trace.push((phase, units));
            if let Some((index, cause)) = self.refuse.clone()
                && trace.len() == index
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    fn causes() -> [CompileControlError; 3] {
        [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ]
    }
    fn header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
            CatalogHandle::new(
                CatalogName::try_from_canonical("lake").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            category,
        )
    }
    fn ledger() -> ConnectorDecodeLedger {
        ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(4 << 20, 8 << 20, 4 << 20, 100_000, 64).unwrap(),
        )
    }

    #[test]
    fn split_statistics_admit_depth_64_under_the_change_window_envelope() {
        use dto::iceberg_change_split::Rows;
        use dto::iceberg_read_split_payload::Split;
        use novarocks_connector_types::MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH;
        use novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;

        let wrap = |identity: dto::ColumnIdentity, id| dto::ColumnIdentity {
            field_id: id,
            name: "element".into(),
            category: dto::ColumnIdentityCategory::Array as i32,
            children: vec![identity],
        };
        let leaf = dto::ColumnIdentity {
            field_id: 1,
            name: "element".into(),
            category: dto::ColumnIdentityCategory::Primitive as i32,
            children: vec![],
        };
        let identity = (2..=MAX_VALUE_TYPE_DEPTH as i32).fold(leaf, wrap);
        let decode = |identity| {
            let data = dto::IcebergSplit {
                file_statistics_domain: Some(dto::TupleDomain {
                    column_domains: vec![dto::ColumnDomain {
                        column: Some(dto::IcebergColumnHandle {
                            base_column_identity: Some(identity),
                            ..Default::default()
                        }),
                        domain: None,
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let raw = dto::IcebergReadSplitPayload {
                split: Some(Split::ChangeWindow(dto::IcebergChangeSplit {
                    rows: Some(Rows::VisibilityDifference(
                        dto::IcebergVisibilityDifference {
                            data: Some(data),
                            ..Default::default()
                        },
                    )),
                })),
            };
            let limits = ConnectorDecodeLimits::try_new(
                4 << 20,
                8 << 20,
                4 << 20,
                100_000,
                MAX_CONNECTOR_CODEC_FIELD_PATH_DEPTH,
            )
            .unwrap();
            let mut ledger = ConnectorDecodeLedger::new(limits);
            let expected = header(ConnectorCodecCategory::ReadSplit);
            let decoded = decode_root::<dto::IcebergReadSplitPayload>(
                &raw.encode_to_vec(),
                &mut ConnectorDecodeContext::new(&expected, &mut ledger),
                ConnectorFieldPath::root("iceberg_read_split"),
                Schema::ReadSplit,
            )?;
            assert_eq!(decoded, raw);
            Ok::<(), ConnectorCodecError>(())
        };
        decode(identity.clone()).unwrap();
        let error = decode(wrap(identity, MAX_VALUE_TYPE_DEPTH as i32 + 1)).unwrap_err();
        assert_eq!(error.kind(), &ConnectorCodecErrorKind::Capacity);
    }

    fn column() -> IcebergColumnHandle {
        IcebergColumnHandle::try_new(IcebergColumnHandleParams {
            base_column_identity: ColumnIdentity::try_new(
                1,
                "id",
                ColumnIdentityCategory::Primitive,
                vec![],
            )
            .unwrap(),
            base_type_json: "\"long\"".into(),
            field_id_path: vec![],
            type_json: "\"long\"".into(),
            nullable: false,
            comment: Some("中文-column-comment-".repeat(321)),
        })
        .unwrap()
    }
    fn relations() -> Vec<IcebergRuntimeRelation> {
        use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let spec = crate::iceberg::spec::PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();
        let domain =
            crate::delete_semantics::test_read_domain(&schema, std::slice::from_ref(&spec), 11);
        let schema_json = domain.endpoint().schema_json().to_string();
        let specs: BTreeMap<_, _> = domain
            .endpoint()
            .partition_spec_jsons()
            .iter()
            .map(|(id, json)| (*id, json.to_string()))
            .collect();
        let name = SchemaTableName::try_new("db", "events").unwrap();
        let location = "s3://warehouse/db/events";
        let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: name.clone(),
            snapshot_id: Some(11),
            read_domain: Some(domain.clone()),
            table_schema_json: schema_json.clone(),
            spec_id: Some(0),
            partition_spec_jsons: specs.clone(),
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: [column()].into_iter().collect(),
            name_mapping_json: None,
            table_location: location.into(),
            storage_properties: (0..321)
                .map(|i| (format!("property-{i}"), format!("value-{i}")))
                .collect(),
            pinned_data_files: None,
        })
        .unwrap();
        let table_function =
            TableChangesFunctionHandle::try_new(TableChangesFunctionHandleParams {
                schema_table_name: name.clone(),
                table_schema_json: schema_json.clone(),

                name_mapping_json: None,
                read_identity: crate::typed_read::TableChangesReadIdentity::try_new(
                    uuid::Uuid::from_u128(1),
                    [42; 32],
                    10,
                    11,
                )
                .unwrap(),
            })
            .unwrap();
        let window = IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
            schema_table_name: name.clone(),
            table_schema_json: schema_json.clone(),
            columns: vec![column()],
            name_mapping_json: None,
            from_snapshot_id_exclusive: 10,
            to_snapshot_id_inclusive: 11,
            from_read_domain: crate::delete_semantics::test_read_domain(
                &schema,
                std::slice::from_ref(&spec),
                10,
            ),
            to_read_domain: domain,
            partition_spec_jsons: specs,
        })
        .unwrap();
        let system = IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
            schema_table_name: name.clone(),
            system_table_type: IcebergSystemTableType::Files,
            metadata_file_location: "s3://warehouse/metadata/v1.json".into(),
            table_uuid: "00000000-0000-0000-0000-000000000007".into(),
            snapshot_id: Some(11),
        })
        .unwrap();
        let insert = IcebergInsertTableHandle::try_new(IcebergInsertTableHandleParams {
            schema_table_name: name,
            table_schema_json: schema_json,
            table_location: location.into(),
            format_version: 2,
            spec_id: Some(0),
        })
        .unwrap();
        let merge = IcebergMergeTableHandle::try_new(table.clone(), insert).unwrap();
        vec![
            IcebergRuntimeRelation::Table(table),
            IcebergRuntimeRelation::TableFunction(table_function),
            IcebergRuntimeRelation::ChangeWindow(window),
            IcebergRuntimeRelation::SystemTable(SystemTableScan::empty_for_test(system)),
            IcebergRuntimeRelation::MergeTable(merge),
        ]
    }
    fn run_column(
        payload: &[u8],
        control: &Control,
    ) -> Result<IcebergColumnHandle, ConnectorCodecError> {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, control)?;
        IcebergReadWireCodec.decode_private(payload, &mut context)
    }

    #[test]
    fn actual_six_relation_variants_keep_legacy_values_and_ledger_charges() {
        let expected = header(ConnectorCodecCategory::ReadTable);
        for relation in relations() {
            let payload = IcebergReadWireCodec.encode_private(&relation).unwrap();
            let mut legacy_budget = ledger();
            let old: IcebergRuntimeRelation = IcebergReadWireCodec
                .decode_private(
                    &payload,
                    &mut ConnectorDecodeContext::new(&expected, &mut legacy_budget),
                )
                .unwrap();
            let control = Control::default();
            let mut compile_budget = ledger();
            let new: IcebergRuntimeRelation = IcebergReadWireCodec
                .decode_private(
                    &payload,
                    &mut ConnectorDecodeContext::try_new_for_compile(
                        &expected,
                        &mut compile_budget,
                        &control,
                    )
                    .unwrap(),
                )
                .unwrap();
            assert_eq!(IcebergReadWireCodec.encode_private(&old).unwrap(), payload);
            assert_eq!(IcebergReadWireCodec.encode_private(&new).unwrap(), payload);
            assert_eq!(legacy_budget.raw_bytes(), compile_budget.raw_bytes());
            assert_eq!(legacy_budget.items(), compile_budget.items());
            assert_eq!(legacy_budget.scalar_bytes(), compile_budget.scalar_bytes());
            assert_eq!(
                legacy_budget.retained_bytes(),
                compile_budget.retained_bytes()
            );
            let trace = control.trace.lock().unwrap();
            assert!(
                trace
                    .iter()
                    .all(|(phase, units)| *phase == CompilePhase::ConnectorValidation
                        && *units <= 256)
            );
            assert_eq!(trace.last().unwrap().1, 1);
        }
    }

    #[test]
    fn actual_long_column_refuses_entry_copy_interior_and_publication_each_cause() {
        let payload = IcebergReadWireCodec.encode_private(&column()).unwrap();
        let baseline = Control::default();
        assert_eq!(run_column(&payload, &baseline).unwrap(), column());
        let trace = baseline.trace.lock().unwrap().clone();
        let positives: Vec<_> = trace
            .iter()
            .enumerate()
            .filter_map(|(i, (_, units))| (*units == 256).then_some(i + 1))
            .collect();
        assert!(positives.len() > 10);
        let mut checkpoints = vec![
            1,
            positives[0],
            positives[positives.len() / 2],
            *positives.last().unwrap(),
            trace.len(),
        ];
        checkpoints.sort_unstable();
        checkpoints.dedup();
        for cause in causes() {
            for &index in &checkpoints {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((index, cause.clone())),
                };
                let error = run_column(&payload, &control).unwrap_err();
                assert_eq!(error.compile_control_error(), Some(&cause));
                assert_eq!(
                    error.kind(),
                    &ConnectorCodecErrorKind::CompileControl(cause.clone())
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
            }
        }
    }

    #[test]
    fn actual_packed_path_scanner_observes_every_consumed_item_without_domain_guesses() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        let raw = dto::IcebergColumnHandle {
            field_id_path: (0..321).collect(),
            ..Default::default()
        };
        let payload = raw.encode_to_vec();
        let baseline = Control::default();
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        let decoded: dto::IcebergColumnHandle = decode_root(
            &payload,
            &mut context,
            ConnectorFieldPath::root("packed"),
            Schema::Column,
        )
        .unwrap();
        assert_eq!(decoded, raw);
        assert_eq!(budget.items(), 322);
        let trace = baseline.trace.lock().unwrap().clone();
        let index = trace.iter().position(|(_, units)| *units == 256).unwrap() + 1;
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((index, cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            assert_eq!(
                decode_root::<dto::IcebergColumnHandle>(
                    &payload,
                    &mut context,
                    ConnectorFieldPath::root("packed"),
                    Schema::Column
                )
                .unwrap_err()
                .compile_control_error(),
                Some(&cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
        }
    }

    #[test]
    fn actual_identity_children_and_predicate_ranges_are_observed_in_source_order() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        let identity = dto::ColumnIdentity {
            field_id: 999,
            name: "record".into(),
            category: dto::ColumnIdentityCategory::Struct as i32,
            children: (1..=321)
                .map(|id| dto::ColumnIdentity {
                    field_id: id,
                    name: format!("f{id}"),
                    category: dto::ColumnIdentityCategory::Primitive as i32,
                    children: vec![],
                })
                .collect(),
        };
        let bound = |n| dto::Bound {
            kind: dto::BoundKind::Inclusive as i32,
            value: Some(dto::Value {
                value: Some(dto::value::Value::BigInt(n)),
            }),
        };
        let domain = dto::Domain {
            values: Some(dto::ValueSet {
                value_type: Some(encode_value_type(ConnectorValueType::BigInt)),
                ranges: (0..321)
                    .map(|n| dto::Range {
                        kind: Some(dto::range::Kind::Interval(dto::RangeInterval {
                            low: Some(bound(n * 3)),
                            high: Some(bound(n * 3 + 1)),
                        })),
                    })
                    .collect(),
            }),
            null_allowed: true,
        };
        let mut budget = ledger();
        let baseline = Control::default();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        let decoded = decode_identity(&identity, &mut context).unwrap();
        assert_eq!(encode_identity(&decoded), identity);
        let decoded = decode_domain(&domain, &mut context).unwrap();
        assert_eq!(decoded.values().ranges().len(), 321);
        assert_eq!(encode_domain(&decoded), domain);
        // Every child and range must pass its own opaque-domain entry/exit,
        // even when the pending units never reach 256 before a flush.
        assert!(baseline.trace.lock().unwrap().len() > 321 * 4);
        for cause in causes() {
            for use_domain in [false, true] {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((700, cause.clone())),
                };
                let mut budget = ledger();
                let mut context =
                    ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                        .unwrap();
                let error = if use_domain {
                    decode_domain(&domain, &mut context).unwrap_err()
                } else {
                    decode_identity(&identity, &mut context).unwrap_err()
                };
                assert_eq!(error.compile_control_error(), Some(&cause));
                let calls = control.trace.lock().unwrap().len();
                assert_eq!(calls, 700);
                assert_eq!(
                    context
                        .flush_compile_control()
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(control.trace.lock().unwrap().len(), calls);
            }
        }
    }

    #[test]
    fn predicate_owned_string_and_binary_copies_keep_values_and_latch_original_controls() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        for (raw, ty) in [
            (
                dto::Value {
                    value: Some(dto::value::Value::Varchar("é文".repeat(321))),
                },
                ConnectorValueType::Varchar,
            ),
            (
                dto::Value {
                    value: Some(dto::value::Value::Varbinary([0, 255, 7].repeat(321))),
                },
                ConnectorValueType::Varbinary,
            ),
            (
                dto::Value {
                    value: Some(dto::value::Value::Fixed(vec![13; 321])),
                },
                ConnectorValueType::Fixed { length: 321 },
            ),
        ] {
            let mut budget = ledger();
            let legacy = decode_value(
                &raw,
                ty,
                &mut ConnectorDecodeContext::new(&expected, &mut budget),
            )
            .unwrap();
            assert_eq!(encode_value(&legacy), raw);
            for cause in causes() {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((3, cause.clone())),
                };
                let mut budget = ledger();
                let mut context =
                    ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                        .unwrap();
                assert_eq!(
                    decode_value(&raw, ty, &mut context)
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(control.trace.lock().unwrap()[2].1, 256);
                assert_eq!(
                    context
                        .flush_compile_control()
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(control.trace.lock().unwrap().len(), 3);
            }
        }
    }

    #[test]
    fn ordinary_domain_error_flushes_original_tail_without_text_classification() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        let raw = dto::ColumnIdentity {
            field_id: 1,
            name: String::new(),
            category: dto::ColumnIdentityCategory::Primitive as i32,
            children: vec![],
        };
        let baseline = Control::default();
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        let ordinary = decode_identity(&raw, &mut context).unwrap_err();
        assert_eq!(ordinary.compile_control_error(), None);
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(trace.len() > 3);
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((trace.len(), cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            assert_eq!(
                decode_identity(&raw, &mut context)
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
        }
        let ordinary_text = codec_error(
            "ordinary",
            ConnectorCodecErrorKind::InvalidValue,
            "cancelled deadline resource exhausted",
        );
        assert_eq!(ordinary_text.compile_control_error(), None);
    }

    #[test]
    fn malformed_prost_utf8_flushes_after_opaque_decode_and_keeps_legacy_error() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        let payload = [0x12, 1, 0xff]; // Column.base_type_json: structurally valid, invalid UTF-8.
        let baseline = Control::default();
        let ordinary = run_column(&payload, &baseline).unwrap_err();
        assert_eq!(ordinary.compile_control_error(), None);
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(
            ordinary
                .detail()
                .contains("malformed Iceberg private protobuf")
        );
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((trace.len(), cause.clone())),
            };
            assert_eq!(
                run_column(&payload, &control)
                    .unwrap_err()
                    .compile_control_error(),
                Some(&cause)
            );
        }
        let mut budget = ledger();
        let old: Result<IcebergColumnHandle, _> = IcebergReadWireCodec.decode_private(
            &payload,
            &mut ConnectorDecodeContext::new(&expected, &mut budget),
        );
        assert_eq!(old.unwrap_err().detail(), ordinary.detail());
    }

    #[test]
    fn varint_checkpoint_follows_consumed_byte_and_does_not_count_reservation() {
        let expected = header(ConnectorCodecCategory::ReadColumn);
        for cause in causes() {
            let control = Control {
                trace: Default::default(),
                refuse: Some((2, cause.clone())),
            };
            let mut budget = ledger();
            let mut context =
                ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                    .unwrap();
            copy_slice(&[0u8; 255], &mut context).unwrap();
            let mut input: &[u8] = &[7];
            assert_eq!(
                read_varint(
                    &mut input,
                    &mut context,
                    &ConnectorFieldPath::root("varint")
                )
                .unwrap_err()
                .compile_control_error(),
                Some(&cause)
            );
            assert!(input.is_empty());
            assert_eq!(control.trace.lock().unwrap()[1].1, 256);
        }
    }
    #[test]
    fn actual_table_scalar_domains_and_private_maps_keep_declared_source_and_control() {
        use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
        let schema = Schema::builder()
            .with_fields(
                (1..=321)
                    .map(|id| {
                        Arc::new(NestedField::required(
                            id,
                            format!("i{id}"),
                            Type::Primitive(PrimitiveType::Int),
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .build()
            .unwrap();
        let table = IcebergTableHandle::try_new(IcebergTableHandleParams {
            schema_table_name: SchemaTableName::try_new("db", "integers").unwrap(),
            snapshot_id: None,
            read_domain: None,
            table_schema_json: serde_json::to_string(&schema).unwrap(),
            spec_id: None,
            partition_spec_jsons: BTreeMap::new(),
            format_version: 2,
            unenforced_predicate: TupleDomain::all(),
            enforced_predicate: TupleDomain::all(),
            limit: None,
            projected_columns: BTreeSet::new(),
            name_mapping_json: None,
            table_location: "s3://warehouse/integers".into(),
            storage_properties: (0..321)
                .map(|n| (format!("key-{n}"), "value".into()))
                .collect(),
            pinned_data_files: None,
        })
        .unwrap()
        .with_scalar_integer_domains(
            (1..=321)
                .map(|id| (id, crate::scalar_integer_domain::ScalarIntegerDomain::Int8))
                .collect(),
        )
        .unwrap();
        let raw = encode_table(&table);
        let expected = header(ConnectorCodecCategory::ReadTable);
        let baseline = Control::default();
        let mut budget = ledger();
        let mut context =
            ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &baseline).unwrap();
        let decoded = decode_table(&raw, &mut context).unwrap();
        assert_eq!(decoded.scalar_integer_domains().len(), 321);
        assert_eq!(encode_table(&decoded), raw);
        let trace = baseline.trace.lock().unwrap().clone();
        assert!(trace.iter().any(|(_, units)| *units == 256));
        assert!(trace.len() > 321 * 2);
        // The scalar-domain loop follows actual table construction and the
        // independently observed string/map copies, then precedes publication.
        for cause in causes() {
            for index in [trace.len() - 100, trace.len()] {
                let control = Control {
                    trace: Default::default(),
                    refuse: Some((index, cause.clone())),
                };
                let mut budget = ledger();
                let mut context =
                    ConnectorDecodeContext::try_new_for_compile(&expected, &mut budget, &control)
                        .unwrap();
                assert_eq!(
                    decode_table(&raw, &mut context)
                        .unwrap_err()
                        .compile_control_error(),
                    Some(&cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..index]);
            }
        }
    }
}

#[test]
fn private_ranges_encode_one_typed_value_per_point() {
    use dto::range::Kind;
    let header = header(ConnectorCodecCategory::ReadTable);
    let mut ledger = ConnectorDecodeLedger::new(limits());
    let mut context = ConnectorDecodeContext::new(&header, &mut ledger);
    for value in [
        ConnectorValue::Varbinary(Arc::from([])),
        ConnectorValue::Varbinary(Arc::from([0xff, 0])),
        ConnectorValue::Varchar(Arc::from("x".repeat(61440))),
        ConnectorValue::Boolean(false),
        ConnectorValue::Date(-1),
        ConnectorValue::BigInt(42),
        ConnectorValue::TimestampMillis(-1),
    ] {
        let ty = value.value_type();
        let point = Range::equal(value.clone());
        let raw = encode_range(&point);
        assert_eq!(raw.kind, Some(Kind::Point(encode_value(&value))));
        let bytes = raw.encode_to_vec();
        let parsed = decode_root::<dto::Range>(
            &bytes,
            &mut context,
            ConnectorFieldPath::root("range"),
            Schema::Range,
        )
        .unwrap();
        assert_eq!(decode_range(&parsed, ty, &mut context).unwrap(), point);
        assert!(decode_range(&parsed, ConnectorValueType::SmallInt, &mut context).is_err());
    }
    for (low, high) in [
        (
            Bound::Unbounded,
            Bound::Exclusive(ConnectorValue::BigInt(7)),
        ),
        (
            Bound::Inclusive(ConnectorValue::BigInt(1)),
            Bound::Unbounded,
        ),
        (Bound::Unbounded, Bound::Unbounded),
    ] {
        let range = Range::try_new(ConnectorValueType::BigInt, low, high).unwrap();
        let raw = encode_range(&range);
        assert!(matches!(raw.kind, Some(Kind::Interval(_))));
        assert_eq!(
            decode_range(&raw, ConnectorValueType::BigInt, &mut context).unwrap(),
            range
        );
    }
    for kind in [
        None,
        Some(Kind::Point(dto::Value::default())),
        Some(Kind::Interval(dto::RangeInterval::default())),
    ] {
        assert!(
            decode_range(
                &dto::Range { kind },
                ConnectorValueType::BigInt,
                &mut context
            )
            .is_err()
        );
    }
}
