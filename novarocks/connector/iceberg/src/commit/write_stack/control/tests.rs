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

//! Verify frozen write statistics bindings before the private writer is published.

mod incremental_statistics;

use super::resolve_statistics_field_with_declaration;
use super::statistics_contract_tests::{resolve_statistics_field, schema};
use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
use arrow::datatypes::{DataType, Field};
use std::sync::Arc;

#[test]
fn equality_session_recipe_rejects_float_before_projecting_a_write_schema() {
    use crate::commit::write_stack::test_support::binding;
    use crate::iceberg::spec::{FormatVersion, PartitionSpec, SortOrder, TableMetadataBuilder};
    let metadata = TableMetadataBuilder::new(
        schema(vec![
            NestedField::required(1, "id", PrimitiveType::Int.into()).into(),
            NestedField::required(2, "total", PrimitiveType::Double.into()).into(),
        ]),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "memory:///test".into(),
        FormatVersion::V2,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let fields = [
        binding("id", 1, DataType::Int32),
        binding("total", 2, DataType::Float64),
    ];
    super::equality_delete_recipe(&metadata, &fields[..1], "ice.db.t").unwrap();
    let error = super::equality_delete_recipe(&metadata, &fields, "ice.db.t")
        .err()
        .unwrap();
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::Unsupported
    );
    assert!(error.message().contains("total"));
}

#[test]
fn statistics_canonical_bytes_preserve_storage_identity_and_reject_forged_width() {
    use novarocks_connector_types::ConnectorWriteFieldRequest;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let iceberg = schema(vec![Arc::new(NestedField::required(
        31,
        "payload",
        Type::Primitive(PrimitiveType::Fixed(4)),
    ))]);
    let input = FunctionValueType::new(DataType::Binary, false);
    let storage = FunctionValueType::new(DataType::FixedSizeBinary(4), false);
    let field = Field::new("payload", DataType::Binary, false);
    let declaration = ConnectorWriteFieldRequest::try_new_typed(field.clone(), input.clone())
        .unwrap()
        .with_storage_type(storage.clone())
        .unwrap();
    let (id, actual) = resolve_statistics_field_with_declaration(
        &iceberg,
        &field,
        false,
        &input,
        Some(&storage),
        &declaration,
    )
    .unwrap()
    .unwrap();
    assert_eq!(id, 31);
    assert_eq!(actual, input);
    assert_eq!(actual.logical_type(), ValueLogicalType::Physical);
    for forged in [
        None,
        Some(FunctionValueType::new(DataType::FixedSizeBinary(8), false)),
    ] {
        assert!(
            resolve_statistics_field_with_declaration(
                &iceberg,
                &field,
                false,
                &input,
                forged.as_ref(),
                &declaration,
            )
            .is_err()
        );
    }
    let nominal =
        FunctionValueType::try_with_logical_type(DataType::Binary, false, ValueLogicalType::Object)
            .unwrap();
    assert!(
        resolve_statistics_field_with_declaration(
            &iceberg,
            &field,
            false,
            &nominal,
            Some(&storage),
            &declaration,
        )
        .is_err()
    );
}

#[test]
fn write_statistics_keeps_frozen_domains_independently_of_source_tags() {
    let iceberg = schema(vec![
        Arc::new(NestedField::optional(
            1,
            "tiny",
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::optional(
            2,
            "small",
            Type::Primitive(PrimitiveType::Int),
        )),
        Arc::new(NestedField::optional(
            3,
            "n",
            Type::Primitive(PrimitiveType::Fixed(16)),
        )),
        Arc::new(NestedField::optional(
            4,
            "raw",
            Type::Primitive(PrimitiveType::Binary),
        )),
    ]);
    let properties = [(
        crate::schema_mapping::nominal_declaration::PROPERTY.into(),
        r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"},{"id":2,"domain":"smallint"}]}"#
            .into(),
    )]
    .into();
    let arrow = crate::scalar_integer_domain::sql_schema(&iceberg, &properties).unwrap();
    use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueLogicalType};
    for (ordinal, logical) in [
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
        ValueLogicalType::Physical,
    ]
    .into_iter()
    .enumerate()
    {
        let field = arrow.field(ordinal);
        let frozen = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            field.data_type().clone(),
            true,
            logical,
        )
        .unwrap();
        let (field_id, actual) = resolve_statistics_field(&iceberg, &arrow, field, false, &frozen)
            .unwrap()
            .unwrap();
        assert_eq!(field_id, ordinal as i32 + 1);
        assert_eq!(actual.logical_type(), logical);
        let wrong_tag = "uuid";
        let forged =
            field
                .clone()
                .with_metadata(std::collections::HashMap::<String, String>::from([(
                    NR_LOGICAL_TYPE_KEY.into(),
                    wrong_tag.into(),
                )]));
        let (_, actual) = resolve_statistics_field(&iceberg, &arrow, &forged, false, &frozen)
            .unwrap()
            .unwrap();
        assert_eq!(actual, frozen);
        assert_eq!(forged.metadata()[NR_LOGICAL_TYPE_KEY], wrong_tag);
    }
}

// Observe the private session's (target, identity) contract and the actual Puffin contents.
#[tokio::test]
async fn write_statistics_merge_target_sketches_into_one_blob_per_field() {
    use crate::commit::write_stack::domain::{
        IcebergFrozenRewriteBranchInput, IcebergSealedWriteTarget, IcebergSessionFacts,
        IcebergWriteBranch, IcebergWriteCommitSession, IcebergWriteFlavor, IcebergWriteSessionId,
    };
    use crate::commit::write_stack::test_support::table_facts;
    use crate::fixtures::statistics::theta;
    use crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1;
    use crate::stats_loader::StatsLoader;
    use novarocks_connector_api::connector::{
        ConnectorWriteAdmissionPurpose, StatisticsArtifactDraft, StatisticsArtifactIdentity,
        write_stack::WriteStatisticsArtifact,
    };
    use novarocks_connector_types::{ConnectorErrorKind, WriteTargetOrdinal};
    use novarocks_iceberg_functions::estimate_compact_theta;

    let target = |id| WriteTargetOrdinal::try_new(id).unwrap();
    let identity =
        StatisticsArtifactIdentity::try_new(vec![7], APACHE_DATASKETCHES_THETA_V1).unwrap();
    let mut facts =
        IcebergSessionFacts::ordinary(ConnectorWriteAdmissionPurpose::OrdinaryDml, None);
    facts.rewrite_inputs = vec![IcebergFrozenRewriteBranchInput::default(); 6];
    let handle = IcebergWriteCommitSession::try_new_sealed(
        IcebergWriteSessionId::new(),
        table_facts(),
        IcebergWriteFlavor::DistributedRewrite,
        facts,
        (0..6)
            .map(|id| IcebergSealedWriteTarget::new(target(id), IcebergWriteBranch::Data))
            .collect(),
    )
    .unwrap()
    .with_statistics_expectations([0, 5].map(|id| (target(id), vec![identity.clone()])).into())
    .unwrap();
    let artifact = |id, values| {
        WriteStatisticsArtifact::new(
            target(id),
            StatisticsArtifactDraft::from_identity(
                identity.clone(),
                theta(values),
                Default::default(),
            )
            .unwrap(),
        )
    };
    let first = artifact(0, [1, 2]);
    for invalid in [
        vec![first.clone()],
        vec![first.clone(), artifact(0, [2, 3])],
    ] {
        let error = super::validate_statistics_artifacts(&handle, &invalid).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }
    let merged =
        super::validate_statistics_artifacts(&handle, &[first, artifact(5, [2, 3])]).unwrap();
    let io = crate::iceberg::io::FileIO::new_with_memory();
    let file = crate::stats_assembler::write_puffin_artifacts(
        &io,
        "memory://warehouse/merged.puffin",
        17,
        1,
        &merged,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(file.blob_metadata.len(), 1);
    assert_eq!(
        file.blob_metadata[0].properties[crate::stats_loader::NDV_PROPERTY],
        "3"
    );
    let bodies = StatsLoader::load_theta_blobs(&file.statistics_path, &[7].into(), &io)
        .await
        .unwrap();
    assert_eq!(estimate_compact_theta(bodies[&7].data()).unwrap(), 3.0);
}
