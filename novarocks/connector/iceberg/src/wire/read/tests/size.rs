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

//! Exercise the concrete private DTO, the pre-Prost structural ledger and
//! the materialized split's independent public scheduling charge together.

use super::*;
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema as TableSchema, Type,
};
use crate::typed_read::split::tests::partition_json;

fn wide_schema() -> TableSchema {
    TableSchema::builder()
        .with_fields([Arc::new(
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))
                .with_doc("d".repeat(9 << 20)),
        )])
        .build()
        .unwrap()
}

fn specs(count: i32) -> Vec<PartitionSpec> {
    (0..count)
        .map(|id| PartitionSpec::unpartition_spec().with_spec_id(id))
        .collect()
}

fn table_params(schema: &TableSchema, specs: &[PartitionSpec]) -> IcebergTableHandleParams {
    let domain = crate::delete_semantics::test_read_domain(schema, specs, 11);
    IcebergTableHandleParams {
        schema_table_name: SchemaTableName::try_new("db", "events").unwrap(),
        snapshot_id: Some(11),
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
        table_location: "s3://warehouse/events".into(),
        storage_properties: Default::default(),
        pinned_data_files: None,
        read_domain: Some(domain),
    }
}

fn read_relation(relation: IcebergRuntimeRelation) -> IcebergRuntimeRelation {
    let bytes = IcebergReadWireCodec.encode_private(&relation).unwrap();
    drop(relation);
    let header = header(ConnectorCodecCategory::ReadTable);
    let mut ledger = ConnectorDecodeLedger::new(decode_limits(bytes.len()).unwrap());
    let value = IcebergReadWireCodec
        .decode_private(
            &bytes,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap();
    assert_eq!(ledger.raw_bytes(), bytes.len());
    assert_eq!(IcebergReadWireCodec.encode_private(&value).unwrap(), bytes);
    value
}

fn read_split(split: IcebergReadSplit) -> (IcebergReadSplit, ConnectorDecodeLedger) {
    let bytes = IcebergReadWireCodec.encode_private(&split).unwrap();
    let facts = ConnectorReadSplitFacts::new(
        true,
        vec![],
        None::<&str>,
        split.split_weight(),
        split.retained_size_in_bytes(),
    );
    drop(split);
    let header = header(ConnectorCodecCategory::ReadSplit);
    let mut ledger = ConnectorDecodeLedger::new(decode_limits(bytes.len()).unwrap());
    let decoded = IcebergReadWireCodec
        .decode_split_private(
            &bytes,
            &facts,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap();
    assert_eq!(ledger.raw_bytes(), bytes.len());
    assert_eq!(
        IcebergReadWireCodec.encode_private(&decoded).unwrap(),
        bytes
    );
    (decoded, ledger)
}

fn data(deletes: Vec<IcebergDeleteFile>, partition_data_json: String) -> IcebergReadSplit {
    IcebergReadSplit::Data(
        IcebergSplit::try_new(IcebergSplitParams {
            path: "s3://warehouse/events/data.parquet".into(),
            start: 0,
            length: 32,
            file_size: 32,
            file_record_count: 1,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: 0,
            partition_data_json,
            deletes: deletes.into(),
            file_statistics_domain: TupleDomain::all(),
            data_sequence_number: Some(1),
            added_snapshot_id: Some(i64::MAX),
            file_first_row_id: None,
            decryption_data: None,
            split_weight: SplitWeight::STANDARD,
            affinity_key: None,
        })
        .unwrap(),
    )
}

fn delete(index: i32, fields: i32, partition_data_json: String) -> IcebergDeleteFile {
    IcebergDeleteFile::try_new(IcebergDeleteFileParams {
        partition_spec_id: 0,
        partition_data_json,
        content: IcebergDeleteFileContent::EqualityDeletes,
        path: format!("s3://warehouse/events/delete-{index}.parquet"),
        format: IcebergFileFormat::Parquet,
        record_count: 1,
        file_size_in_bytes: 32,
        added_snapshot_id: Some(i64::MAX),
        equality_field_ids: (1..=fields).collect(),
        row_position_lower_bound: None,
        row_position_upper_bound: None,
        data_sequence_number: 2,
        content_offset: None,
        content_size_in_bytes: None,
        referenced_data_file: None,
        decryption_data: None,
    })
    .unwrap()
}

#[test]
fn packed_equality_fields_exceed_one_million_items_and_preserve_each_id() {
    let deletes = (0..200)
        .map(|id| delete(id, 5001, partition_json()))
        .collect();
    let (IcebergReadSplit::Data(split), ledger) = read_split(data(deletes, partition_json()))
    else {
        panic!("data split")
    };
    assert!(ledger.items() > 1_000_000);
    assert!(ledger.retained_bytes() >= 200 * 5001 * size_of::<i32>());
    assert_eq!(split.deletes().len(), 200);
    for (index, item) in split.deletes().iter().enumerate() {
        let item = item.unwrap();
        assert_eq!(item.added_snapshot_id(), Some(i64::MAX));
        assert!(item.equality_field_ids().iter().copied().eq(1..=5001));
        assert!(item.path().ends_with(&format!("delete-{index}.parquet")));
    }
    assert_eq!(
        decode_limits(usize::MAX).unwrap_err().kind(),
        &ConnectorCodecErrorKind::Capacity
    );
}

#[test]
fn table_and_system_scan_preserve_schema_partition_types_and_full_spec_history() {
    let schema = wide_schema();
    let history = specs(4097);
    let mut params = table_params(&schema, &history);
    assert!(params.table_schema_json.len() > 9 << 20);
    let mapping = format!("[{}]", " ".repeat(9 << 20));
    params.name_mapping_json = Some(mapping.clone());
    let IcebergRuntimeRelation::Table(table) = read_relation(IcebergRuntimeRelation::Table(
        IcebergTableHandle::try_new(params).unwrap(),
    )) else {
        panic!("table")
    };
    assert_eq!(table.parse_table_schema().unwrap(), schema);
    assert_eq!(table.name_mapping_json(), Some(mapping.as_str()));
    let endpoint = table.read_domain().unwrap().endpoint();
    assert_eq!(endpoint.partition_type_jsons().len(), history.len());
    assert_eq!(endpoint.partition_spec_jsons().len(), history.len());
    assert_eq!(
        endpoint.partition_type(4096).unwrap(),
        history[4096].partition_type(&schema).unwrap()
    );
    assert_eq!(table.parse_partition_spec(4096).unwrap(), history[4096]);
    drop(table);

    let reference = IcebergSystemTableReference::try_new(IcebergSystemTableReferenceParams {
        schema_table_name: SchemaTableName::try_new("db", "events").unwrap(),
        system_table_type: IcebergSystemTableType::Files,
        metadata_file_location: "s3://warehouse/events/metadata/v1.json".into(),
        table_uuid: uuid::Uuid::from_u128(7).to_string(),
        snapshot_id: Some(11),
    })
    .unwrap();
    let scan = SystemTableScan::from_facts(
        reference,
        FormatVersion::V2,
        schema.clone(),
        history.clone(),
        false,
    )
    .unwrap();
    let IcebergRuntimeRelation::SystemTable(scan) =
        read_relation(IcebergRuntimeRelation::SystemTable(scan))
    else {
        panic!("system scan")
    };
    assert_eq!(scan.table_schema(), &schema);
    assert_eq!(scan.partition_spec(4096), Some(&history[4096]));
}

#[test]
fn domain_accepts_large_spec_and_type_json_and_still_checks_identity() {
    use crate::typed_read::split::{decode_read_domain, tests::read_domain};
    let domain = read_domain();
    let mut raw = encode_read_domain(&domain);
    for json in raw
        .partition_type_jsons
        .values_mut()
        .chain(raw.partition_spec_jsons.values_mut())
    {
        json.push_str(&" ".repeat(9 << 20));
    }
    assert_eq!(decode_read_domain(&raw).unwrap(), domain);
    let spec = raw.partition_spec_jsons.remove(&0).unwrap();
    raw.partition_spec_jsons.insert(1, spec);
    assert!(decode_read_domain(&raw).is_err());
}

#[test]
fn ordinary_split_and_manifest_preserve_large_schema_and_partition_json() {
    let schema = wide_schema();
    let partition = format!("{}{}", partition_json(), " ".repeat(9 << 20));
    let (IcebergReadSplit::Data(split), ledger) = read_split(data(
        vec![delete(1, 1, partition.clone())],
        partition.clone(),
    )) else {
        panic!("data split")
    };
    assert!(ledger.raw_bytes() > 16 << 20);
    assert_eq!(split.partition_data_json(), partition);
    assert_eq!(
        split
            .deletes()
            .iter()
            .next()
            .unwrap()
            .unwrap()
            .partition_data_json(),
        partition
    );
    drop(split);
    let spec_json = format!(
        "{}{}",
        " ".repeat(9 << 20),
        serde_json::to_string(&PartitionSpec::unpartition_spec()).unwrap()
    );
    let manifest = TableChangesSplit::try_new(TableChangesSplitParams {
        read_identity: TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(7), [7; 32], 10, 11)
            .unwrap(),
        change_type: TableChangesChangeType::AddedFile,
        snapshot_id: 11,
        snapshot_timestamp_millis: 1_700_000_000_000,
        change_ordinal: 0,
        path: "s3://warehouse/events/new.parquet".into(),
        start: 0,
        length: 100,
        file_size: 100,
        file_record_count: 10,
        file_format: IcebergFileFormat::Parquet,
        partition_spec_id: 0,
        partition_data_json: partition.clone(),
        manifest_schema_json: Arc::from(serde_json::to_string(&schema).unwrap()),
        manifest_partition_spec_json: Arc::from(spec_json.as_str()),
        decryption_data: None,
        split_weight: SplitWeight::STANDARD,
    })
    .unwrap();
    let (IcebergReadSplit::TableChanges(split), _) =
        read_split(IcebergReadSplit::TableChanges(manifest))
    else {
        panic!("manifest split")
    };
    assert_eq!(split.added_snapshot_id(), Some(11));
    assert_eq!(split.manifest_partition_spec_json(), spec_json);
    assert_eq!(
        split.manifest_schema_json(),
        serde_json::to_string(&schema).unwrap()
    );
    assert_eq!(split.partition_data_json(), partition);
}

#[test]
fn change_window_both_domains_and_column_comment_keep_the_large_schema() {
    let schema = wide_schema();
    let history = specs(1);
    let params = table_params(&schema, &history);
    let column = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
    let window = IcebergChangeWindowHandle::try_new(IcebergChangeWindowHandleParams {
        schema_table_name: params.schema_table_name,
        table_schema_json: params.table_schema_json,
        columns: vec![column.clone()],
        name_mapping_json: None,
        from_snapshot_id_exclusive: 10,
        to_snapshot_id_inclusive: 11,
        from_read_domain: crate::delete_semantics::test_read_domain(&schema, &history, 10),
        to_read_domain: params.read_domain.unwrap(),
        partition_spec_jsons: params.partition_spec_jsons,
    })
    .unwrap();
    let IcebergRuntimeRelation::ChangeWindow(window) =
        read_relation(IcebergRuntimeRelation::ChangeWindow(window))
    else {
        panic!("change window")
    };
    for (domain, snapshot) in [
        (window.from_read_domain(), 10),
        (window.to_read_domain(), 11),
    ] {
        assert_eq!(domain.endpoint().snapshot_id(), snapshot);
        assert_eq!(domain.endpoint().schema().unwrap(), schema);
        assert_eq!(
            domain.endpoint().partition_type(0).unwrap(),
            history[0].partition_type(&schema).unwrap()
        );
    }
    assert_eq!(window.columns()[0].comment(), column.comment());
    assert_eq!(column.comment().unwrap().len(), 9 << 20);
}

#[test]
fn same_delete_uri_preserves_independent_generations_and_absent_evidence() {
    let mut raw = delete(1, 1, partition_json()).to_proto();
    for id in [None, Some(0), Some(7), Some(12)] {
        raw.added_snapshot_id = id;
        let descriptor = IcebergDeleteFile::from_proto(&raw).unwrap();
        let (IcebergReadSplit::Data(split), _) =
            read_split(data(vec![descriptor], partition_json()))
        else {
            panic!("data split")
        };
        let decoded = split.deletes().iter().next().unwrap().unwrap();
        assert_eq!(decoded.path(), raw.path);
        assert_eq!(decoded.added_snapshot_id(), id);
        assert_eq!(decoded.to_proto().encoded_len(), raw.encode_to_vec().len());
    }
}

#[test]
fn complete_window_preserves_long_delete_fields_and_rejects_conflicting_to() {
    let partition = format!("{}{}", partition_json(), " ".repeat(16_384));
    let target = format!("s3://warehouse/{}", "x".repeat(8192));
    let make_delete = |path: &str, added_snapshot_id| {
        IcebergDeleteFile::try_new(IcebergDeleteFileParams {
            partition_spec_id: 0,
            partition_data_json: partition.clone(),
            content: IcebergDeleteFileContent::PositionDeletes,
            path: path.to_owned(),
            format: IcebergFileFormat::Parquet,
            record_count: 1,
            file_size_in_bytes: 32,
            added_snapshot_id,
            equality_field_ids: vec![],
            row_position_lower_bound: None,
            row_position_upper_bound: None,
            data_sequence_number: 2,
            content_offset: None,
            content_size_in_bytes: None,
            referenced_data_file: Some(target.clone()),
            decryption_data: None,
        })
        .unwrap()
    };
    let from = make_delete("from.parquet", Some(7));
    let to = make_delete("next.parquet", Some(12));
    let IcebergReadSplit::Data(data) = data(vec![to.clone()], partition_json()) else {
        unreachable!()
    };
    let mut raw = data.to_proto().unwrap();
    raw.path.clone_from(&target);
    let data = IcebergSplit::from_proto(&raw, SplitWeight::STANDARD, None).unwrap();
    let ordinary = data.retained_size_in_bytes();
    let (decoded, _) = read_split(IcebergReadSplit::Data(data.clone()));
    assert_eq!(ordinary, decoded.retained_size_in_bytes());
    let expected =
        size_of::<IcebergDeleteFile>() + partition.len() + target.len() + to.path().len();
    assert_eq!(data.deletes().expanded_descriptor_bytes(), expected);
    let rows = IcebergVisibilityDifferenceRows::try_new(data, vec![from.clone()], vec![to.clone()])
        .unwrap();
    let split = IcebergChangeSplit::VisibilityDifference(rows);
    let expected = ordinary + (size_of::<IcebergChangeSplit>() + 2 * expected) as u64;
    assert_eq!(split.retained_size_in_bytes(), expected);
    let mut wire = encode_change_split(&split).unwrap();
    let (decoded, _) = read_split(IcebergReadSplit::ChangeWindow(split));
    assert_eq!(decoded.retained_size_in_bytes(), expected);
    let IcebergReadSplit::ChangeWindow(IcebergChangeSplit::VisibilityDifference(rows)) = decoded
    else {
        panic!("window")
    };
    assert_eq!(rows.from_deletes().to_vec().unwrap(), [from]);
    assert_eq!(rows.to_deletes().to_vec().unwrap(), [to]);
    let Some(dto::iceberg_change_split::Rows::VisibilityDifference(value)) = &mut wire.rows else {
        unreachable!()
    };
    value.to_deletes.clone_from(&value.from_deletes);
    let header = header(ConnectorCodecCategory::ReadSplit);
    let mut ledger = ConnectorDecodeLedger::new(decode_limits(wire.encoded_len()).unwrap());
    assert!(
        decode_change_split(
            &wire,
            SplitWeight::STANDARD,
            None,
            &mut ConnectorDecodeContext::new(&header, &mut ledger)
        )
        .is_err()
    );
}
