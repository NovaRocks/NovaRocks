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

use arrow_schema::DataType;

use novarocks_physical_plan::testkit::plan::{
    connector_binding, dop, encoded, ty, unconstrained, write_target_ordinal,
};
use novarocks_physical_plan::testkit::runtime_filter::append_literal;
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

#[derive(Clone, Copy)]
enum TableWriterFixture {
    InputPort,
    TargetField,
    Distribution,
    SchemaRevision,
    SchemaRole,
    ProviderName(usize),
}

fn invalid_table_writer_fragment(
    fixture: TableWriterFixture,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> Result<Fragment, ValidationErrors> {
    use novarocks_connector_types::{ConnectorCodecCategory, ConnectorWriteFieldToken};

    let mut builder = FragmentBuilder::new(FragmentId::new(105));
    let (input, input_value) = append_literal(&mut builder, false, fixture_constants);
    let writer = builder.reserve_node_id().unwrap();
    let output_specs = [
        (
            "kind",
            DataType::Int8,
            false,
            WriterRelationFieldRole::Kind,
            WriterDerivedKind::RelationKind,
        ),
        (
            "write_target_ordinal",
            DataType::Int32,
            false,
            WriterRelationFieldRole::TargetOrdinal,
            WriterDerivedKind::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            WriterRelationFieldRole::RowCount,
            WriterDerivedKind::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            WriterRelationFieldRole::CommitFragment,
            WriterDerivedKind::CommitFragment,
        ),
    ];
    let mut output_fields = output_specs
        .into_iter()
        .map(|(name, data_type, nullable, role, kind)| {
            let value_type = ty(data_type, nullable);
            let value = builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role,
            }
        })
        .collect::<Vec<_>>();
    if matches!(fixture, TableWriterFixture::SchemaRole) {
        output_fields[1].role = WriterRelationFieldRole::Auxiliary;
    }
    let output_value = output_fields[2].value;
    let binding = connector_binding();
    let writer_distribution = if matches!(fixture, TableWriterFixture::Distribution) {
        Distribution::Singleton
    } else {
        Distribution::Unconstrained
    };
    let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> =
        Box::from([WriterTargetField {
            storage_type: None,
            projected: builder
                .add_value(
                    (ty(DataType::Int64, false)).clone(),
                    novarocks_physical_plan::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: match fixture {
                TableWriterFixture::ProviderName(bytes) => "v".repeat(bytes).into(),
                _ => "v".into(),
            },
            token: ConnectorWriteFieldToken::from_bytes([7; 32]),
            input: if matches!(fixture, TableWriterFixture::TargetField) {
                output_value
            } else {
                input_value
            },
            ty: ty(DataType::Int64, false),
            hidden: false,
        }]);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([input]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: writer,
                columns: output_fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: encoded(&binding, ConnectorCodecCategory::WriteHandle, 7).into(),
                    write_target_ordinal: write_target_ordinal(0),
                    input: Box::from([if matches!(fixture, TableWriterFixture::InputPort) {
                        output_value
                    } else {
                        input_value
                    }]),
                    required_distribution: writer_distribution,
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: if matches!(fixture, TableWriterFixture::SchemaRevision) {
                            WRITER_MULTIPLEX_SCHEMA_REVISION + 1
                        } else {
                            WRITER_MULTIPLEX_SCHEMA_REVISION
                        },
                        fields: output_fields.into_boxed_slice(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .unwrap();
    builder.finish_fixture_definition(
        writer,
        FragmentSink::Noop,
        dop(),
        novarocks_physical_plan::StagePlacementPolicy::Singleton,
    )
}

#[test]
fn table_writer_input_must_equal_its_exact_child_port() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::InputPort, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer input differs from its exact child output"));
}

#[test]
fn table_writer_target_fields_must_come_from_its_exact_child_port() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::TargetField, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer target field is absent from its exact child output"));
}

#[test]
fn table_writer_has_one_input_distribution_authority() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::Distribution, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("table writer has two different input distribution contracts"));
}

#[test]
fn table_writer_rejects_an_unknown_relation_schema_revision() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::SchemaRevision, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer relation schema has an unsupported revision or width"));
}

#[test]
fn table_writer_rejects_a_relabelled_fixed_relation_field() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let error =
        invalid_table_writer_fragment(TableWriterFixture::SchemaRole, &mut fixture_constants)
            .unwrap_err()
            .to_string();
    assert!(error.contains("writer relation field differs from its closed role contract"));
}

#[test]
fn table_writer_connector_name_accepts_wide_nonempty_names() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    invalid_table_writer_fragment(TableWriterFixture::ProviderName(1), &mut fixture_constants)
        .unwrap();
    invalid_table_writer_fragment(
        TableWriterFixture::ProviderName(1024),
        &mut fixture_constants,
    )
    .unwrap();
    let empty =
        invalid_table_writer_fragment(TableWriterFixture::ProviderName(0), &mut fixture_constants)
            .unwrap_err();
    assert!(empty.to_string().contains("empty connector name"));
    invalid_table_writer_fragment(
        TableWriterFixture::ProviderName(1025),
        &mut fixture_constants,
    )
    .unwrap();
}
