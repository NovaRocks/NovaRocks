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

use std::collections::HashMap;
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorWriteTargetRef};
use novarocks_connector_types::{CatalogName, LocalConnectorBindingEpoch};

use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder, Type,
};
use crate::metadata_batch_reader::MetadataTableType;
use crate::scan_model::IcebergTableInfo;

use super::*;

fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

fn owner() -> LocalConnectorBindingKey {
    LocalConnectorBindingKey {
        catalog_name: CatalogName::parse("ice").expect("instance"),
        incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
    }
}

fn metadata_with_properties(properties: HashMap<String, String>) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/t".to_string(),
        FormatVersion::V2,
        properties,
    )
    .expect("metadata builder")
    .build()
    .expect("metadata")
    .metadata
}

fn metadata() -> TableMetadata {
    metadata_with_properties(HashMap::new())
}

fn table_info(metadata: &TableMetadata) -> IcebergTableInfo {
    IcebergTableInfo {
        catalog: "ice".to_string(),
        namespace: "db".to_string(),
        table: "t".to_string(),
        table_uuid: Some(metadata.uuid().to_string()),
        current_snapshot_id: metadata.current_snapshot_id(),
        schema_id: metadata.current_schema_id(),
        location: metadata.location().to_string(),
        schema: crate::schema_facts::iceberg_schema_def(metadata.current_schema()),
        serialized_metadata: Some(serde_json::to_string(metadata).expect("metadata JSON")),
    }
}

fn table_payload(table_info: Option<IcebergTableInfo>) -> IcebergTablePayload {
    IcebergTablePayload {
        namespace: "db".to_string(),
        table: "t".to_string(),
        metadata_location: None,
        table_info,
        metadata_columns: Vec::new(),
        metadata_table_type: None,
        prepared_files: Vec::new(),
        explicit_files: None,
    }
}

fn table_handle(
    owner: &LocalConnectorBindingKey,
    payload: &IcebergTablePayload,
) -> ConnectorTableHandle {
    ConnectorTableHandle::try_new(
        owner.catalog_name.clone(),
        Bytes::from(serde_json::to_vec(payload).expect("table payload")),
    )
    .expect("table handle")
}

fn data_request(
    owner: &LocalConnectorBindingKey,
    payload: &IcebergTablePayload,
    purpose: ConnectorWriteAdmissionPurpose,
) -> ConnectorWritePreparationRequest {
    ConnectorWritePreparationRequest {
        table: table_handle(owner, payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::Append,
        purpose,
        input: ConnectorWriteInputRequest::Data {
            fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("id", DataType::Int64, false)),
                ConnectorWriteFieldRequest::new(Field::new("name", DataType::Utf8, true)),
            ],
        },
        context: context(),
    }
}

/// `ALTER TABLE ... ADD EQUALITY DELETE` as it reaches the connector: the
/// `RowDelta` intent it declares plus the equality-delete input shape that
/// only this statement produces.
fn equality_delete_request(
    owner: &LocalConnectorBindingKey,
    payload: &IcebergTablePayload,
) -> ConnectorWritePreparationRequest {
    ConnectorWritePreparationRequest {
        table: table_handle(owner, payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::RowDelta,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::EqualityDelete {
            equality_fields: vec![ConnectorWriteFieldRequest::new(Field::new(
                "id",
                DataType::Int64,
                false,
            ))],
        },
        context: context(),
    }
}

/// A target column exactly as preparation signs it. Signed fields are the
/// connector's frozen fields, so they carry the Iceberg field-id annotation
/// the frozen schema authors; a request field only selects the column.
fn connector_field(name: &str, data_type: DataType, nullable: bool, field_id: i32) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
        field_id.to_string(),
    )]))
}

/// The two-column `id`/`name` schema every metadata fixture here shares.
fn fixture_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema")
}

fn metadata_with_format_version(format_version: FormatVersion) -> TableMetadata {
    TableMetadataBuilder::new(
        fixture_schema(),
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/t".to_string(),
        format_version,
        HashMap::new(),
    )
    .expect("metadata builder")
    .build()
    .expect("metadata")
    .metadata
}

/// An identity partition spec over `name`, optionally with a second
/// (default) spec over `id` so the table reads as partition-evolved.
fn partitioned_metadata(evolved: bool) -> TableMetadata {
    let schema = fixture_schema();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("name", "name", crate::iceberg::spec::Transform::Identity)
        .expect("partition field")
        .build()
        .expect("partition spec");
    let builder = TableMetadataBuilder::new(
        schema.clone(),
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/partitioned".to_string(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .expect("metadata builder");
    let builder = if evolved {
        let second = PartitionSpec::builder(schema)
            .with_spec_id(1)
            .add_partition_field("id", "id", crate::iceberg::spec::Transform::Identity)
            .expect("partition field")
            .build()
            .expect("second partition spec");
        builder
            .add_default_partition_spec(second.into_unbound())
            .expect("evolve partition spec")
    } else {
        builder
    };
    builder.build().expect("metadata").metadata
}

/// `ConnectorWritePreparationOutcome` is deliberately not `Debug`, so the
/// fault branches cannot use `expect_err`.
fn expect_error(
    result: Result<ConnectorWritePreparationOutcome, ConnectorError>,
) -> ConnectorError {
    match result {
        Err(error) => error,
        Ok(_) => panic!("expected a fault, not an admission outcome"),
    }
}

fn expect_denied(outcome: ConnectorWritePreparationOutcome) -> ConnectorError {
    match outcome {
        ConnectorWritePreparationOutcome::Denied(error) => error,
        ConnectorWritePreparationOutcome::Prepared(_) => {
            panic!("expected a policy denial, not a prepared admission")
        }
    }
}

fn expect_prepared(outcome: ConnectorWritePreparationOutcome) -> ConnectorWritePreparation {
    match outcome {
        ConnectorWritePreparationOutcome::Prepared(preparation) => preparation,
        ConnectorWritePreparationOutcome::Denied(error) => {
            panic!("expected a prepared admission, got denial: {error}")
        }
    }
}

#[test]
fn variant_and_uuid_data_admission_denies_before_input_binding() {
    for data_type in [
        Type::Variant(crate::iceberg::spec::VariantType),
        Type::Primitive(PrimitiveType::Uuid),
    ] {
        let metadata = TableMetadataBuilder::new(
            Schema::builder()
                .with_fields(vec![NestedField::optional(1, "payload", data_type).into()])
                .build()
                .unwrap(),
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            "file:///warehouse/db/t".to_owned(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let denied = insert_intent_support_denial(
            &metadata,
            ConnectorWriteIntent::Append,
            "main",
            "ice.db.t",
        )
        .expect("data-file writes are denied");
        assert_eq!(denied.kind(), ConnectorErrorKind::Unsupported);
        assert!(denied.message().contains("column payload"), "{denied}");
        let owner = owner();
        let payload = table_payload(Some(table_info(&metadata)));
        // This request asks for absent id/name columns: the type denial
        // must win before any input declaration or execution allocation.
        for purpose in [
            ConnectorWriteAdmissionPurpose::OrdinaryDml,
            ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
        ] {
            let request = data_request(&owner, &payload, purpose);
            let denied = expect_denied(prepare_write(request, &owner).unwrap());
            assert_eq!(denied.kind(), ConnectorErrorKind::Unsupported);
            assert!(denied.message().contains("ice.db.t"), "{denied}");
        }
    }
}

/// SPI-5M relocated the write-support guards out of the SQL layer, which
/// had to load a concrete Iceberg table to run them, into write
/// preparation, which already holds the frozen admitted metadata. These
/// four cases pin the relocated INSERT-shaped behaviour: the two
/// conditional denials, the absence of a false denial on the ordinary path,
/// and the deliberate exclusion of `RowDelta`. The `spi5m_add_equality_delete_*`
/// cases below pin the second, input-shape-keyed family.
///
/// The `INSERT OVERWRITE` evolved-partition-spec and
/// pre-existing-equality-delete denials are covered end to end by
/// `tests/sql/correctness/iceberg-ddl/sql/partition_evolution_unsupported.sql`, which
/// asserts their messages through `@expect_error`.
#[test]
fn spi5m_branch_write_on_a_pre_v3_table_is_denied_by_write_preparation() {
    let owner = owner();
    let metadata = metadata(); // FormatVersion::V2
    let payload = table_payload(Some(table_info(&metadata)));
    let mut request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    request.target_ref = ConnectorWriteTargetRef::parse("nightly").expect("branch ref");

    let error = expect_denied(prepare_write(request, &owner).expect("prepare branch write"));
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.to_string(),
        "InvalidRequest: iceberg ref: branch writes require Iceberg v3 tables \
         (table ice.db.t is v2)",
        "the relocated guard must reproduce the message the SQL layer used to emit"
    );
}

#[test]
fn spi5m_append_on_main_is_not_denied_by_the_relocated_write_guards() {
    let owner = owner();
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );

    // A plain v2 append must stay admissible: relocating the guards must
    // not widen the rejection set.
    let preparation =
        expect_prepared(prepare_write(request, &owner).expect("prepare ordinary append"));
    assert_eq!(preparation.intent(), ConnectorWriteIntent::Append);
}

#[test]
fn spi5m_row_delta_branch_write_is_left_to_row_mutation_admission() {
    let owner = owner();
    let metadata = metadata(); // FormatVersion::V2
    let payload = table_payload(Some(table_info(&metadata)));
    let mut request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    request.intent = ConnectorWriteIntent::RowDelta;
    request.target_ref = ConnectorWriteTargetRef::parse("nightly").expect("branch ref");

    // The INSERT-shaped guards deliberately skip RowDelta: row-mutation
    // admission enforces its own v3 branch rule through
    // `row_mutation_strategy_from_metadata`. Running them here would newly
    // reject tables position-delete and deletion-vector writes accept
    // today. Note this request declares the `Data` input shape, so the
    // equality-delete guards do not apply either.
    //
    // Proof that the guard was skipped: this same request under an
    // INSERT-shaped intent is denied with the v3 message (see the branch
    // test above), whereas RowDelta gets past it and only then hits the
    // pre-existing downstream ref-resolution check.
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error.to_string(),
        "InvalidRequest: Iceberg target branch does not exist: nightly",
        "RowDelta must reach ref resolution, not the INSERT-shaped v3 guard"
    );
}

/// SPI-5M also relocated the three `ALTER TABLE ... ADD EQUALITY DELETE`
/// table-shape gates here from `engine::delete_engine::equality`, which had
/// to load a concrete Iceberg table to answer them. They are keyed on the
/// equality-delete *input shape* rather than on `RowDelta`, so no other
/// row-delta write picks them up. Each message is reproduced byte for byte;
/// the `Iceberg write admission denied:` prefix is added by the Core
/// boundary when it unwraps `Denied`.
#[test]
fn spi5m_add_equality_delete_on_a_v1_table_is_denied_by_write_preparation() {
    let owner = owner();
    let metadata = metadata_with_format_version(FormatVersion::V1);
    let payload = table_payload(Some(table_info(&metadata)));

    let error = expect_denied(
        prepare_write(equality_delete_request(&owner, &payload), &owner)
            .expect("prepare equality delete"),
    );
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.to_string(),
        "InvalidRequest: ADD EQUALITY DELETE requires an Iceberg v2 or v3 table",
    );
}

#[test]
fn spi5m_add_equality_delete_on_an_evolved_partition_spec_is_denied_by_write_preparation() {
    let owner = owner();
    let metadata = partitioned_metadata(true);
    let payload = table_payload(Some(table_info(&metadata)));

    // The evolved-spec gate runs before the unpartitioned gate, which this
    // fixture would also trip: `partition_evolution_unsupported.sql`
    // asserts exactly this message for exactly this table shape.
    let error = expect_denied(
        prepare_write(equality_delete_request(&owner, &payload), &owner)
            .expect("prepare equality delete"),
    );
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(
        error.to_string().starts_with(
            "InvalidRequest: ADD EQUALITY DELETE on an evolved Iceberg table is not \
             supported yet: "
        ),
        "{error}"
    );
}

#[test]
fn spi5m_add_equality_delete_on_a_partitioned_table_is_denied_by_write_preparation() {
    let owner = owner();
    let metadata = partitioned_metadata(false);
    let payload = table_payload(Some(table_info(&metadata)));

    let error = expect_denied(
        prepare_write(equality_delete_request(&owner, &payload), &owner)
            .expect("prepare equality delete"),
    );
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.to_string(),
        "InvalidRequest: ADD EQUALITY DELETE currently supports only unpartitioned \
         iceberg tables",
    );
}

#[test]
fn spi5m_add_equality_delete_on_an_unpartitioned_v2_table_is_admitted() {
    let owner = owner();
    let metadata = metadata(); // unpartitioned, FormatVersion::V2, single spec
    let payload = table_payload(Some(table_info(&metadata)));

    // Relocating the three gates must not widen the rejection set: the
    // shape ADD EQUALITY DELETE actually supports stays admissible.
    let preparation = expect_prepared(
        prepare_write(equality_delete_request(&owner, &payload), &owner)
            .expect("prepare equality delete"),
    );
    assert_eq!(preparation.intent(), ConnectorWriteIntent::RowDelta);
    let ConnectorWriteInputShape::EqualityDelete { equality_fields } = preparation.input() else {
        panic!("equality-delete input must sign an equality-delete shape");
    };
    assert_eq!(
        equality_fields
            .iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
        vec![connector_field("id", DataType::Int64, false, 1)]
    );
}

#[test]
fn equality_preparation_refuses_floating_keys_including_composite_groups() {
    let owner = owner();
    for (ty, carrier) in [
        (PrimitiveType::Float, DataType::Float32),
        (PrimitiveType::Double, DataType::Float64),
    ] {
        let schema = Schema::builder()
            .with_fields([
                NestedField::required(1, "id", PrimitiveType::Long.into()).into(),
                NestedField::required(2, "amount", ty.clone().into()).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///equality".into(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let payload = table_payload(Some(table_info(&metadata)));
        expect_prepared(prepare_write(equality_delete_request(&owner, &payload), &owner).unwrap());
        for single in [false, true] {
            let mut request = equality_delete_request(&owner, &payload);
            let ConnectorWriteInputRequest::EqualityDelete { equality_fields } = &mut request.input
            else {
                unreachable!()
            };
            if single {
                equality_fields.clear();
            }
            equality_fields.push(ConnectorWriteFieldRequest::new(Field::new(
                "amount",
                carrier.clone(),
                false,
            )));
            let error = expect_denied(prepare_write(request, &owner).unwrap());
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(
                error
                    .message()
                    .contains(&format!("key `amount` has unsupported type {ty}")),
                "{error}"
            );
        }
    }
}

#[test]
fn equality_preparation_checks_selected_logical_keys_not_shared_fixed_carriers_or_whole_table() {
    let owner = owner();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "uuid_key", Type::Primitive(PrimitiveType::Uuid)).into(),
            NestedField::optional(3, "raw_key", Type::Primitive(PrimitiveType::Fixed(16))).into(),
        ])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "file:///tmp/equality-logical-types".into(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let payload = table_payload(Some(table_info(&metadata)));
    for (name, carrier, nullable, denied) in [
        ("uuid_key", DataType::FixedSizeBinary(16), true, true),
        ("raw_key", DataType::FixedSizeBinary(16), true, false),
        ("id", DataType::Int64, false, false),
    ] {
        let mut request = equality_delete_request(&owner, &payload);
        request.input = ConnectorWriteInputRequest::EqualityDelete {
            equality_fields: vec![ConnectorWriteFieldRequest::new(Field::new(
                name, carrier, nullable,
            ))],
        };
        let outcome = prepare_write(request, &owner).unwrap();
        if denied {
            let error = expect_denied(outcome);
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(error.message().contains("uuid"));
            assert!(error.message().contains("table `ice.db.t`"));
            assert!(error.message().contains("column `uuid_key`"));
            assert!(!error.retryable_before_progress());
        } else {
            let preparation = expect_prepared(outcome);
            let ConnectorWriteInputShape::EqualityDelete { equality_fields } = preparation.input()
            else {
                panic!("equality input")
            };
            assert_eq!(equality_fields.len(), 1);
            assert_eq!(equality_fields[0].field().name(), name);
        }
    }
}

/// The relocated gates must stay invisible to every other row-delta write.
/// A partitioned table is the sharpest probe: position-delete writes accept
/// it today, and the unpartitioned gate would reject it if the scoping had
/// been widened to `RowDelta`.
#[test]
fn spi5m_position_delete_on_a_partitioned_table_skips_the_equality_delete_gates() {
    let owner = owner();
    let metadata = partitioned_metadata(false);
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::RowDelta,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::PositionDelete {
            identity_fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("_file", DataType::Utf8, false)),
                ConnectorWriteFieldRequest::new(Field::new("_pos", DataType::Int64, false)),
            ],
            partition_source_fields: Vec::new(),
        },
        context: context(),
    };

    let preparation =
        expect_prepared(prepare_write(request, &owner).expect("prepare position delete"));
    assert_eq!(preparation.intent(), ConnectorWriteIntent::RowDelta);
}

#[test]
fn data_write_preparation_signs_the_exact_frozen_schema() {
    let owner = owner();
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let table = request.table.clone();
    let preparation = expect_prepared(prepare_write(request, &owner).expect("prepare data write"));

    assert_eq!(preparation.target_ref().as_str(), "main");
    assert_eq!(preparation.intent(), ConnectorWriteIntent::Append);

    // The frozen schema decides the signed Arrow layout, not the request.
    let ConnectorWriteInputShape::Data { fields } = preparation.input() else {
        panic!("data input must sign a data shape");
    };
    assert_eq!(
        fields
            .iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
        vec![
            connector_field("id", DataType::Int64, false, 1),
            connector_field("name", DataType::Utf8View, true, 2),
        ]
    );

    let uuid = metadata.uuid().to_string();
    let expected_base = ConnectorWriteBaseVersion::try_new(Bytes::from(format!(
        "iceberg/write-base/v1/{uuid}/main/none"
    )))
    .expect("expected base version");
    assert_eq!(preparation.base_version(), &expected_base);

    // Rebuilding with the expected payload must reproduce the digest, which
    // pins the preparation payload string byte for byte.
    let expected = ConnectorWritePreparation::try_new(
        owner.clone(),
        table,
        ConnectorWriteTargetRef::main(),
        ConnectorWriteIntent::Append,
        expected_base,
        preparation.input().clone(),
        Bytes::from(format!("iceberg/write-preparation/v1/ice/{uuid}/main/none")),
    )
    .expect("expected preparation");
    assert_eq!(preparation.digest(), expected.digest());
}

#[test]
fn deletion_vector_preparation_adds_the_connector_owned_partition_projection() {
    let owner = owner();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "region", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("schema");
    let partition_spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field(
            "region",
            "region",
            crate::iceberg::spec::Transform::Identity,
        )
        .expect("partition field")
        .build()
        .expect("partition spec");
    let metadata = TableMetadataBuilder::new(
        schema,
        partition_spec.into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/partitioned".to_string(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .expect("metadata builder")
    .build()
    .expect("metadata")
    .metadata;
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::RowDelta,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::DeletionVector {
            identity_fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("_file", DataType::Utf8, false)),
                ConnectorWriteFieldRequest::new(Field::new("_pos", DataType::Int64, false)),
            ],
            partition_source_fields: Vec::new(),
        },
        context: context(),
    };
    let preparation =
        expect_prepared(prepare_write(request, &owner).expect("prepare deletion vector"));
    let ConnectorWriteInputShape::DeletionVector {
        identity_fields,
        partition_source_fields,
    } = preparation.input()
    else {
        panic!("deletion-vector input must sign a deletion-vector shape");
    };
    assert_eq!(identity_fields.len(), 2);
    assert_eq!(
        partition_source_fields
            .iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
        vec![Field::new("region", DataType::Utf8, false)]
    );
}

/// A row-lineage after-image carries Iceberg's reserved v3 lineage columns
/// so a replaced row keeps the identity it already had. Those columns are
/// reserved table-format metadata: the frozen schema deliberately does not
/// list them, so demanding that it does would refuse every merge-on-read
/// mutation and every incremental MV publication.
#[test]
fn a_row_lineage_after_image_may_carry_the_reserved_lineage_columns() {
    let owner = owner();
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::RowDelta,
        purpose: ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
        input: ConnectorWriteInputRequest::RowLineage {
            data_fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("id", DataType::Int64, false)),
                ConnectorWriteFieldRequest::new(Field::new("name", DataType::Utf8, true)),
                ConnectorWriteFieldRequest::new(Field::new("_row_id", DataType::Int64, true)),
                ConnectorWriteFieldRequest::new(Field::new(
                    "_last_updated_sequence_number",
                    DataType::Int64,
                    true,
                )),
            ],
            row_identity_fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("_file", DataType::Utf8, false)),
                ConnectorWriteFieldRequest::new(Field::new("_pos", DataType::Int64, false)),
            ],
        },
        context: context(),
    };
    let preparation = expect_prepared(prepare_write(request, &owner).expect("prepare row lineage"));
    let ConnectorWriteInputShape::RowLineage { data_fields, .. } = preparation.input() else {
        panic!("a row-lineage input must sign a row-lineage shape");
    };
    // The target's own columns are rebuilt from the frozen schema; the
    // reserved lineage columns pass through as proposed, because the schema
    // holds nothing to rebuild them from.
    assert_eq!(
        data_fields
            .iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
        vec![
            connector_field("id", DataType::Int64, false, 1),
            connector_field("name", DataType::Utf8View, true, 2),
            Field::new("_row_id", DataType::Int64, true),
            Field::new("_last_updated_sequence_number", DataType::Int64, true),
        ]
    );
}

/// The tolerance above belongs to the row-lineage after-image alone. A
/// plain data write that names a reserved lineage column is naming a
/// column the table does not have, and the commit would have nothing to
/// write into it.
#[test]
fn a_plain_data_write_still_refuses_a_reserved_lineage_column() {
    let owner = owner();
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::Append,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::Data {
            fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("id", DataType::Int64, false)),
                ConnectorWriteFieldRequest::new(Field::new("_row_id", DataType::Int64, true)),
            ],
        },
        context: context(),
    };
    let Err(error) = prepare_write(request, &owner) else {
        panic!("a reserved column is not a field the frozen schema can supply");
    };
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg write input column `_row_id` is absent from the frozen target schema",
        )
    );
}

#[test]
fn metadata_table_target_is_denied() {
    let owner = owner();
    let metadata = metadata();
    let mut payload = table_payload(Some(table_info(&metadata)));
    payload.metadata_table_type = Some(MetadataTableType::Snapshots);
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_denied(prepare_write(request, &owner).expect("metadata-table outcome"));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg metadata tables cannot be write targets",
        )
    );
}

#[test]
fn ordinary_dml_does_not_use_column_properties_as_ownership() {
    let owner = owner();
    let prepare = |info| {
        let payload = table_payload(Some(info));
        prepare_write(
            data_request(
                &owner,
                &payload,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
            ),
            &owner,
        )
        .unwrap()
    };
    let ordinary = metadata_with_properties(HashMap::from([
        ("novarocks.mv.hidden-columns".into(), "name".into()),
        ("novarocks.mv.apply-key.column".into(), "id".into()),
        (
            "novarocks.mv.apply-key.source".into(),
            "base._row_id".into(),
        ),
        ("novarocks.mv.apply-key.field-id".into(), "1".into()),
    ]));
    expect_prepared(prepare(table_info(&ordinary)));
    let mut private = table_info(&ordinary);
    private.table = "__novarocks_mv_storage_0123456789abcdef0123456789abcdef".into();
    let denied = expect_denied(prepare(private));
    assert_eq!(denied.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(denied.message().contains("use REFRESH MATERIALIZED VIEW"));

    for (table, proof) in crate::document_storage::keyed::mv_write_guard_cases() {
        let denied = expect_denied(prepare(table_info(&table)));
        if proof.is_some() {
            assert_eq!(denied.kind(), ConnectorErrorKind::InvalidRequest);
            assert!(denied.message().contains("use REFRESH MATERIALIZED VIEW"));
        } else {
            assert_eq!(denied.kind(), ConnectorErrorKind::CorruptData);
        }
    }
}

#[test]
fn managed_materialized_view_denies_ordinary_dml_only() {
    let owner = owner();
    let metadata = metadata_with_properties(HashMap::from([(
        MV_DESCRIPTOR_PACKAGE_ID_PROP.to_string(),
        "package-1".to_string(),
    )]));
    let payload = table_payload(Some(table_info(&metadata)));

    let denied = expect_denied(
        prepare_write(
            data_request(
                &owner,
                &payload,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
            ),
            &owner,
        )
        .expect("managed MV outcome"),
    );
    assert_eq!(
        denied,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "table ice.db.t is a materialized view; use REFRESH MATERIALIZED VIEW to update it",
        )
    );

    // Refresh is the sanctioned writer for the same managed target.
    expect_prepared(
        prepare_write(
            data_request(
                &owner,
                &payload,
                ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
            ),
            &owner,
        )
        .expect("managed MV refresh outcome"),
    );
}

#[test]
fn legacy_managed_marker_refuses_all_writes() {
    let owner = owner();
    let metadata = metadata_with_properties(HashMap::from([(
        "novarocks.managed.owner".to_string(),
        "deployment".to_string(),
    )]));
    let payload = table_payload(Some(table_info(&metadata)));

    let denied = expect_denied(
        prepare_write(
            data_request(
                &owner,
                &payload,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
            ),
            &owner,
        )
        .expect("partial managed marker outcome"),
    );
    assert_eq!(denied.kind(), ConnectorErrorKind::Unsupported);
    assert!(denied.message().contains("only DROP TABLE is supported"));
    let denied = expect_denied(
        prepare_write(
            data_request(
                &owner,
                &payload,
                ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
            ),
            &owner,
        )
        .unwrap(),
    );
    assert_eq!(denied.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn missing_frozen_table_descriptor_is_a_fault() {
    let owner = owner();
    let payload = table_payload(None);
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "admitted Iceberg write table is missing its frozen table descriptor",
        )
    );
}

#[test]
fn missing_frozen_metadata_is_a_fault() {
    let owner = owner();
    let metadata = metadata();
    let mut info = table_info(&metadata);
    info.serialized_metadata = None;
    let payload = table_payload(Some(info));
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "admitted Iceberg write table is missing frozen metadata",
        )
    );
}

#[test]
fn undecodable_frozen_metadata_is_corrupt_data() {
    let owner = owner();
    let metadata = metadata();
    let mut info = table_info(&metadata);
    info.serialized_metadata = Some("{\"not\":\"table metadata\"}".to_string());
    let payload = table_payload(Some(info));
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_error(prepare_write(request, &owner));
    let decode_error = serde_json::from_str::<TableMetadata>("{\"not\":\"table metadata\"}")
        .expect_err("fixture must not decode");
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            format!("decode admitted Iceberg write metadata: {decode_error}"),
        )
    );
}

#[test]
fn missing_table_uuid_is_corrupt_data() {
    let owner = owner();
    let metadata = metadata();
    let mut info = table_info(&metadata);
    info.table_uuid = None;
    let payload = table_payload(Some(info));
    let request = data_request(
        &owner,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "admitted Iceberg write table is missing its table UUID",
        )
    );
}

#[test]
fn write_input_column_outside_the_frozen_schema_is_rejected() {
    let owner = owner();
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::Append,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::Data {
            fields: vec![ConnectorWriteFieldRequest::new(Field::new(
                "absent",
                DataType::Int64,
                true,
            ))],
        },
        context: context(),
    };
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg write input column `absent` is absent from the frozen target schema",
        )
    );
}

#[test]
fn a_table_owned_by_another_instance_is_rejected_before_decoding() {
    let owner = owner();
    let other = LocalConnectorBindingKey {
        catalog_name: CatalogName::parse("other").expect("instance"),
        incarnation: owner.incarnation,
    };
    let metadata = metadata();
    let payload = table_payload(Some(table_info(&metadata)));
    let request = data_request(
        &other,
        &payload,
        ConnectorWriteAdmissionPurpose::OrdinaryDml,
    );
    let error = expect_error(prepare_write(request, &owner));
    assert_eq!(
        error,
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector write preparation table does not match the exact control owner",
        )
    );
}
#[test]
fn deletion_vector_preparation_preserves_declared_i16_partition_source() {
    let owner = owner();
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "region", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("schema");
    let partition_spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field(
            "region",
            "region",
            crate::iceberg::spec::Transform::Identity,
        )
        .expect("partition field")
        .build()
        .expect("partition spec");
    let metadata = TableMetadataBuilder::new(
        schema,
        partition_spec.into_unbound(),
        SortOrder::unsorted_order(),
        "file:///warehouse/db/partitioned".to_string(),
        FormatVersion::V2,
        HashMap::from([(
            crate::schema_mapping::nominal_declaration::PROPERTY.to_string(),
            r#"{"version":1,"fields":[{"id":2,"domain":"smallint"}]}"#.to_string(),
        )]),
    )
    .expect("metadata builder")
    .build()
    .expect("metadata")
    .metadata;
    let payload = table_payload(Some(table_info(&metadata)));
    let request = ConnectorWritePreparationRequest {
        table: table_handle(&owner, &payload),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::RowDelta,
        purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
        input: ConnectorWriteInputRequest::DeletionVector {
            identity_fields: vec![
                ConnectorWriteFieldRequest::new(Field::new("_file", DataType::Utf8, false)),
                ConnectorWriteFieldRequest::new(Field::new("_pos", DataType::Int64, false)),
            ],
            partition_source_fields: Vec::new(),
        },
        context: context(),
    };
    let preparation =
        expect_prepared(prepare_write(request, &owner).expect("prepare deletion vector"));
    let ConnectorWriteInputShape::DeletionVector {
        identity_fields,
        partition_source_fields,
    } = preparation.input()
    else {
        panic!("deletion-vector input must sign a deletion-vector shape");
    };
    assert_eq!(identity_fields.len(), 2);
    assert_eq!(
        partition_source_fields
            .iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
        vec![Field::new("region", DataType::Int16, false)]
    );
}
fn partition_domain_metadata(
    field_type: crate::iceberg::spec::Type,
    transform: crate::iceberg::spec::Transform,
    partition_name: &str,
) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields(vec![NestedField::optional(7, "u", field_type).into()])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("u", partition_name, transform)
        .unwrap()
        .build()
        .unwrap();
    TableMetadataBuilder::new(
        schema,
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        "memory://routing_alias".into(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

#[test]
fn table_uuid_and_routing_alias_keep_separate_complete_declarations() {
    let metadata = partition_domain_metadata(
        crate::iceberg::spec::Type::Primitive(crate::iceberg::spec::PrimitiveType::Uuid),
        crate::iceberg::spec::Transform::Identity,
        "u",
    );
    let requested = [ConnectorWriteFieldRequest::new(Field::new(
        "u",
        DataType::Null,
        true,
    ))];
    let data = crate::metadata::with_pure_schema_creation(&context(), |creation| {
        exact_requested_write_fields(&metadata, &requested, creation)
    })
    .unwrap();
    let aliases = crate::metadata::with_pure_schema_creation(&context(), |creation| {
        position_delete_partition_field_requests(&metadata, creation)
    })
    .unwrap();
    let data_type = data[0].execution_type().unwrap();
    let alias = aliases[0].execution_type().unwrap();
    assert_eq!(
        data_type.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Uuid
    );
    assert_eq!(data_type.data_type(), &DataType::FixedSizeBinary(16));
    assert_eq!(
        alias.logical_type(),
        novarocks_scalar_types::ValueLogicalType::Physical
    );
    assert_eq!(alias.data_type(), &DataType::Utf8);
    assert!(data_type.nullable());
    assert!(alias.nullable());
    assert_eq!(aliases[0].field(), &Field::new("u", DataType::Utf8, true));
    assert!(aliases[0].field().metadata().is_empty());
}

#[test]
fn variant_partition_keeps_the_original_descriptor_refusal() {
    let metadata = partition_domain_metadata(
        crate::iceberg::spec::Type::Variant(crate::iceberg::spec::VariantType),
        // SDK0.11 rejects Variant Identity before our descriptor boundary.
        // Void is a legal frozen source and must still hit the same refusal.
        crate::iceberg::spec::Transform::Void,
        "u_void",
    );
    let error = crate::metadata::with_pure_schema_creation(&context(), |creation| {
        position_delete_partition_field_requests(&metadata, creation)
    })
    .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    assert_eq!(
        error.message(),
        "partition descriptor does not support variant payload"
    );
}
fn declared_session_field(
    value: novarocks_scalar_types::FunctionValueType,
) -> ConnectorWriteFieldRequest {
    ConnectorWriteFieldRequest::try_new_typed(
        Field::new("v", value.data_type().clone(), value.nullable()),
        value,
    )
    .unwrap()
}

#[test]
fn session_complete_input_allows_only_root_null_widening_and_exact_role() {
    use novarocks_scalar_types::FunctionValueType;
    let source = ConnectorWriteInputRequest::Data {
        fields: vec![declared_session_field(FunctionValueType::new(
            DataType::Int64,
            false,
        ))],
    };
    let target = ConnectorWriteInputRequest::Data {
        fields: vec![declared_session_field(FunctionValueType::new(
            DataType::Int64,
            true,
        ))],
    };
    validate_session_write_input_request(&source, &target, &context()).unwrap();
    assert_eq!(
        validate_session_write_input_request(&target, &source, &context())
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let wrong_role = ConnectorWriteInputRequest::EqualityDelete {
        equality_fields: match &target {
            ConnectorWriteInputRequest::Data { fields } => fields.clone(),
            _ => unreachable!(),
        },
    };
    assert_eq!(
        validate_session_write_input_request(&source, &wrong_role, &context())
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let absent = ConnectorWriteInputRequest::Data {
        fields: vec![ConnectorWriteFieldRequest::new(Field::new(
            "v",
            DataType::Int64,
            false,
        ))],
    };
    assert_eq!(
        validate_session_write_input_request(&absent, &target, &context())
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn canonical_session_requires_exact_storage_and_tokens_bind_its_width() {
    use novarocks_scalar_types::FunctionValueType;
    let request = |width: Option<i32>| {
        let input = declared_session_field(FunctionValueType::new(DataType::Binary, false));
        match width {
            Some(width) => input
                .with_storage_type(FunctionValueType::new(
                    DataType::FixedSizeBinary(width),
                    false,
                ))
                .unwrap(),
            None => input,
        }
    };
    let target = ConnectorWriteInputRequest::Data {
        fields: vec![request(Some(4))],
    };
    validate_session_write_input_request(&target, &target, &context()).unwrap();
    for width in [None, Some(8)] {
        let forged = ConnectorWriteInputRequest::Data {
            fields: vec![request(width)],
        };
        let error = validate_session_write_input_request(&forged, &target, &context()).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(error.message().contains("complete storage declaration"));
    }
    let owner = owner();
    let table = table_handle(&owner, &table_payload(Some(table_info(&metadata()))));
    let bound = |width| {
        bind_write_fields(
            &[request(Some(width))],
            &owner,
            &table,
            ConnectorWriteIntent::Append,
            1,
        )
        .unwrap()
        .remove(0)
    };
    let first = bound(4);
    let other = bound(8);
    assert_eq!(first.execution_type(), other.execution_type());
    assert_ne!(first.token(), other.token());
    assert_eq!(
        first.storage_type(),
        Some(&FunctionValueType::new(DataType::FixedSizeBinary(4), false))
    );
}

#[test]
fn session_role_index_preserves_reordering_subsets_ascii_first_match_and_empty_partition() {
    use novarocks_scalar_types::FunctionValueType;
    let field = |name: &str, data_type: DataType| {
        ConnectorWriteFieldRequest::try_new_typed(
            Field::new(name, data_type.clone(), false),
            FunctionValueType::new(data_type, false),
        )
        .unwrap()
    };
    let authored = ConnectorWriteInputRequest::Data {
        fields: vec![
            field("a", DataType::Int64),
            field("b", DataType::Int64),
            field("A", DataType::Utf8),
            field("Ä", DataType::Int64),
        ],
    };
    let proposed = ConnectorWriteInputRequest::Data {
        // Independent declarations: reordered, a subset, and ASCII aliases.
        fields: vec![field("B", DataType::Int64), field("A", DataType::Int64)],
    };
    validate_session_write_input_request(&proposed, &authored, &context()).unwrap();
    let exact_non_ascii = ConnectorWriteInputRequest::Data {
        fields: vec![field("Ä", DataType::Int64)],
    };
    validate_session_write_input_request(&exact_non_ascii, &authored, &context()).unwrap();
    let unicode_case_alias = ConnectorWriteInputRequest::Data {
        fields: vec![field("ä", DataType::Int64)],
    };
    let error = validate_session_write_input_request(&unicode_case_alias, &authored, &context())
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.message(),
        "Iceberg session source field is absent from its authoritative input role"
    );
    let proposed = ConnectorWriteInputRequest::PositionDelete {
        identity_fields: vec![field("_pos", DataType::Int64)],
        partition_source_fields: vec![],
    };
    let authored = ConnectorWriteInputRequest::PositionDelete {
        identity_fields: vec![field("_pos", DataType::Int64)],
        partition_source_fields: vec![field("connector_partition", DataType::Int64)],
    };
    validate_session_write_input_request(&proposed, &authored, &context()).unwrap();
}

#[test]
fn session_complete_input_rejects_same_carrier_nominal_and_child_null_drift() {
    use novarocks_scalar_types::{
        FunctionValueType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let list = |domain, child_nullable| {
        let storage = ValueTypeStorageLifetime::pure();
        let child =
            FunctionValueType::try_with_logical_type(DataType::LargeBinary, child_nullable, domain)
                .unwrap();
        let semantic = ValueTypeRef::try_new(
            ValueKind::List(child.value_type().clone()),
            false,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(
            &DataType::List(std::sync::Arc::new(Field::new(
                "item",
                DataType::LargeBinary,
                child_nullable,
            ))),
            storage,
        )
        .unwrap();
        FunctionValueType::try_from_value(semantic, layout).unwrap()
    };
    let target_value = list(ValueLogicalType::Json, false);
    let target = ConnectorWriteInputRequest::Data {
        fields: vec![declared_session_field(target_value.clone())],
    };
    validate_session_write_input_request(&target, &target, &context()).unwrap();
    for wrong in [
        list(ValueLogicalType::Physical, false),
        list(ValueLogicalType::Json, true),
    ] {
        let source = ConnectorWriteInputRequest::Data {
            fields: vec![declared_session_field(wrong)],
        };
        assert_eq!(
            validate_session_write_input_request(&source, &target, &context())
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }
}

#[test]
fn append_checks_the_kind_of_the_named_reference_before_opening_a_writer() {
    use crate::iceberg::spec::{
        Operation, Snapshot, SnapshotReference, SnapshotRetention, Summary,
    };
    let metadata = metadata();
    let snapshot = Snapshot::builder()
        .with_snapshot_id(42)
        .with_sequence_number(1)
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_manifest_list("memory://list".to_owned())
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let metadata = metadata
        .into_builder(None)
        .add_snapshot(snapshot)
        .unwrap()
        .set_ref(
            "main",
            SnapshotReference::new(42, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .upgrade_format_version(FormatVersion::V3)
        .unwrap()
        .set_ref(
            "feat",
            SnapshotReference::new(42, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .set_ref(
            "snap0",
            SnapshotReference::new(
                42,
                SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let owner = owner();
    let payload = table_payload(Some(table_info(&metadata)));
    let prepare = |name| {
        let mut request = data_request(
            &owner,
            &payload,
            ConnectorWriteAdmissionPurpose::OrdinaryDml,
        );
        request.target_ref = ConnectorWriteTargetRef::parse(name).unwrap();
        prepare_write(request, &owner).unwrap()
    };
    expect_prepared(prepare("feat"));
    for (name, reason) in [("snap0", "is a tag"), ("missing", "does not exist")] {
        let error = expect_denied(prepare(name));
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(error.to_string().contains(reason), "{error}");
    }
}
