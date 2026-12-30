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

//! Frozen writer recipes authored from the sealing write session, checked by
//! the original extraction law and carried byte-identically by the v2
//! package codec.
//!
//! The plan is the single-writer dataflow `INSERT INTO t VALUES (1, 'a'),
//! (2, 'b')` lowers to without statistics, built through the real physical
//! builders: `Values -> TableWriter -> Stream` and `ExchangeSource ->
//! TableFinish -> Result`. The session is a scripted sealing session over a
//! minimal connector; it is not an installed Iceberg session.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteTargetPlan, TypedConnectorWriteRuntime, WriteRuntimeAdapter,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteFieldBinding, ConnectorWriteFieldToken,
    ConnectorWriteInputShape,
};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan as p;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, EvaluationDemand, FunctionValueType,
};
use novarocks_sql::compiler::SqlCompileControl;

use super::package_writes::WriteRecipeSession;

use novarocks_connector_types::ConnectorWriteRecipeDraft;
use novarocks_physical_plan::WriteTargetOrdinal;

use crate::preparation::package_writes::author_frozen_writes;

/// A connector that owns nothing but a marker recipe.
struct MarkerConnector {
    binding: novarocks_connector_types::ConnectorWriteBinding,
}

impl TypedConnectorWriteRuntime for MarkerConnector {
    type CommitSession = ();
    type WriterHandle = ();
    type CommitFragment = ();

    fn binding(&self) -> &novarocks_connector_types::ConnectorWriteBinding {
        &self.binding
    }
}

fn adapter() -> WriteRuntimeAdapter<MarkerConnector> {
    let selected_catalog_name = CatalogName::parse("lake").expect("instance");
    WriteRuntimeAdapter::new(Arc::new(MarkerConnector {
        binding: novarocks_connector_types::ConnectorWriteBinding::new(
            CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
            ConnectorName::parse("alpha").expect("connector"),
        ),
    }))
}

/// The connector's own input fields: a NOT NULL `c1` and a nullable `c2`.
fn input_shape() -> ConnectorWriteInputShape {
    ConnectorWriteInputShape::Data {
        fields: vec![
            ConnectorWriteFieldBinding::try_new_typed(
                ConnectorWriteFieldToken::from_bytes([1; 32]),
                Field::new("c1", DataType::Int64, false),
                ty(DataType::Int64, false),
            )
            .expect("connector c1 complete declaration"),
            ConnectorWriteFieldBinding::try_new_typed(
                ConnectorWriteFieldToken::from_bytes([2; 32]),
                Field::new("c2", DataType::Utf8, true),
                ty(DataType::Utf8, true),
            )
            .expect("connector c2 complete declaration"),
        ],
    }
}

/// A scripted sealing session: the sealed target plans and the encoder the
/// plan's handle payloads come from.
pub struct SealedSession {
    targets: Vec<ConnectorWriteTargetPlan>,
    payloads: Vec<Arc<ConnectorEncodedPayload>>,
}

impl SealedSession {
    fn sealing(ordinals: &[u32]) -> Self {
        let adapter = adapter();
        Self {
            targets: ordinals
                .iter()
                .map(|ordinal| {
                    ConnectorWriteTargetPlan::new(
                        WriteTargetOrdinal::try_new(*ordinal).expect("ordinal"),
                        adapter.wrap_writer_handle(()),
                        input_shape(),
                    )
                })
                .collect(),
            payloads: ordinals
                .iter()
                .map(|_| {
                    Arc::new(ConnectorEncodedPayload::new(
                        ConnectorEnvelopeHeader::new(
                            adapter.binding().connector_name().clone(),
                            adapter.binding().catalog_handle().clone(),
                            ConnectorCodecCategory::WriteHandle,
                        ),
                        bytes::Bytes::from_static(b"sealed-writer-handle"),
                    ))
                })
                .collect(),
        }
    }
}

impl WriteRecipeSession for SealedSession {
    fn write_targets(&self) -> &[ConnectorWriteTargetPlan] {
        &self.targets
    }

    fn writer_handle_payload(
        &self,
        ordinal: WriteTargetOrdinal,
    ) -> Result<Arc<ConnectorEncodedPayload>, String> {
        Ok(self.payloads[ordinal.get() as usize].clone())
    }
}

fn ty(data_type: DataType, nullable: bool) -> FunctionValueType {
    FunctionValueType::new(data_type, nullable)
}

fn property(distribution: p::Distribution) -> p::PhysicalProperties {
    p::PhysicalProperties {
        local: p::LocalLayout::Unknown,
        distribution,
        row_multiplicity: p::RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn dop() -> p::PipelineDopDomain {
    p::PipelineDopDomain {
        min: 1,
        max: 8,
        requires_power_of_two: false,
    }
}

/// The writer multiplex relation (`root == false`) or the Root result
/// relation (`root == true`), exactly as the SPI defines them.
fn relation_fields(
    builder: &mut p::FragmentBuilder,
    owner: p::NodeId,
    root: bool,
) -> Box<[p::WriterRelationField]> {
    use novarocks_connector_api::connector::write_stack::{
        root_write_result_schema, writer_output_schema,
    };
    use p::WriterDerivedKind as K;
    use p::WriterRelationFieldRole as R;
    // The relation is the SPI's own schema, field by field; only the planner
    // roles are stated here.
    let schema = if root {
        root_write_result_schema(0)
    } else {
        writer_output_schema()
    };
    let specs = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let (role, kind) = match index {
                0 => (R::Kind, K::RelationKind),
                1 => (R::TargetOrdinal, K::WriteTargetOrdinal),
                2 => (R::RowCount, K::AffectedRows),
                3 => (R::CommitFragment, K::CommitFragment),
                _ => (R::Auxiliary, K::RelationAuxiliary),
            };
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
                role,
                kind,
            )
        })
        .collect::<Vec<_>>();
    specs
        .into_iter()
        .map(|(name, carrier, nullable, role, kind)| {
            let ty = ty(carrier, nullable);
            let value = builder
                .add_value(
                    ty.clone(),
                    p::ValueOrigin::WriterDerived {
                        writer_node: owner,
                        kind,
                    },
                )
                .expect("relation value");
            p::WriterRelationField {
                value,
                name: name.into(),
                ty,
                role,
            }
        })
        .collect()
}

/// One checked constant pool of a whole Values column.
fn pool(
    field: &str,
    value_type: FunctionValueType,
    data: arrow::array::ArrayData,
) -> p::ConstantPool {
    p::ConstantPool::try_new(
        Arc::new(Field::new(field, value_type.data_type().clone(), false)),
        value_type,
        data,
        super::completion_fixture::test_constant_policy(),
        CompilePhase::Validate,
        &SqlCompileControl::unbounded(),
    )
    .expect("constant pool")
}

/// The completed plan `INSERT INTO t VALUES (1, 'a'), (2, 'b')` lowers to
/// without statistics, with the session that sealed its one target.
pub fn insert_values_plan() -> (p::PhysicalPlan, SealedSession) {
    insert_values_plan_writing(0, &[0])
}

pub fn insert_values_plan_writing(
    written: u32,
    sealed: &[u32],
) -> (p::PhysicalPlan, SealedSession) {
    let session = SealedSession::sealing(sealed);
    let handle = session
        .writer_handle_payload(WriteTargetOrdinal::try_new(0).unwrap())
        .expect("handle payload");
    let ordinal = WriteTargetOrdinal::try_new(written).expect("ordinal");
    let ints = p::ConstantPoolId::new(1);
    let strings = p::ConstantPoolId::new(2);
    let writer_fragment = p::FragmentId::new(1);
    let finish_fragment = p::FragmentId::new(2);
    let edge = p::EdgeId::new(7);

    let mut builder = p::FragmentBuilder::new(writer_fragment);
    let source = builder.reserve_node_id().expect("source id");
    let columns = [
        (ints, ty(DataType::Int64, false)),
        (strings, ty(DataType::Utf8, false)),
    ];
    let mut values = Vec::new();
    for (ordinal, (_, value_type)) in columns.iter().enumerate() {
        values.push(
            builder
                .add_value(
                    value_type.clone(),
                    p::ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .expect("values output"),
        );
    }
    let rows = (0..2u32)
        .map(|row| {
            columns
                .iter()
                .map(|(pool, value_type)| {
                    let draft = builder.unit(source).unwrap();
                    let definition = draft
                        .add(
                            None,
                            value_type.clone(),
                            ExprKind::Constant(p::ConstantReference {
                                pool: *pool,
                                ordinal: row,
                            }),
                        )
                        .expect("constant cell");
                    draft
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                })
                .collect::<Box<[_]>>()
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(p::PhysicalNode {
            expressions: None,
            id: source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(p::Distribution::Singleton),
            output: p::OutputPort {
                node: source,
                columns: values.clone().into_boxed_slice(),
            },
            kind: p::NodeKind::Values { rows },
        })
        .expect("values");
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let ports = builder.node_ports(source).unwrap();
    let unit = builder
        .take_unit_builder(source)
        .unwrap()
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    builder.install_unit(source, Arc::new(unit)).unwrap();
    work.finish().unwrap();
    let writer = builder.reserve_node_id().expect("writer id");
    let fields = relation_fields(&mut builder, writer, false);
    let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> =
        input_shape()
            .fields_iter()
            .zip(&values)
            .map(|(binding, value)| p::WriterTargetField {
                storage_type: None,
                projected: builder
                    .add_value(
                        binding
                            .execution_type()
                            .expect("connector complete target declaration")
                            .clone(),
                        novarocks_physical_plan::ValueOrigin::WriterDerived {
                            writer_node: writer,
                            kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                        },
                    )
                    .unwrap(),
                provider_name: binding.field().name().clone().into(),
                token: binding.token(),
                input: *value,
                ty: binding
                    .execution_type()
                    .expect("connector complete target declaration")
                    .clone(),
                hidden: false,
            })
            .collect();
    builder
        .insert_node_unchecked(p::PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(p::Distribution::Singleton)]),
            output_properties: property(p::Distribution::Unconstrained),
            output: p::OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: p::NodeKind::TableWriter {
                target: p::WriterTarget {
                    handle,
                    write_target_ordinal: ordinal,
                    input: values.clone().into_boxed_slice(),
                    required_distribution: p::Distribution::Singleton,
                    target_fields: projected_target_fields_0,
                    output_schema: p::WriterRelationSchema {
                        revision: p::WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .expect("writer");
    let producer = builder
        .finish_definition(
            writer,
            p::FragmentSink::Stream { edge },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("writer fragment");

    let mut builder = p::FragmentBuilder::new(finish_fragment);
    let exchange = builder.reserve_node_id().expect("exchange id");
    let imported = fields
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    p::ValueOrigin::ExchangeImport {
                        edge,
                        source_value: field.value,
                    },
                )
                .expect("import");
            p::WriterRelationField {
                value,
                name: field.name.clone(),
                ty: field.ty.clone(),
                role: field.role,
            }
        })
        .collect::<Box<[_]>>();
    let mapping = fields
        .iter()
        .zip(&imported)
        .map(|(a, b)| (a.value, b.value))
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(p::PhysicalNode {
            expressions: None,
            id: exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(p::Distribution::Singleton),
            output: p::OutputPort {
                node: exchange,
                columns: imported.iter().map(|field| field.value).collect(),
            },
            kind: p::NodeKind::ExchangeSource {
                edge,
                imports: mapping.clone(),
            },
        })
        .expect("exchange");
    let finish = builder.reserve_node_id().expect("finish id");
    let outputs = relation_fields(&mut builder, finish, true);
    builder
        .insert_node_unchecked(p::PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([property(p::Distribution::Singleton)]),
            output_properties: property(p::Distribution::Singleton),
            output: p::OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            kind: p::NodeKind::TableFinish(p::WriterFinishSpec {
                count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([ordinal]),
                input_schema: p::WriterRelationSchema {
                    revision: p::WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: imported,
                },
                output_schema: p::WriterRelationSchema {
                    revision: p::ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: outputs.clone(),
                },
                final_aggregates: Box::default(),
                statistics_targets: Box::default(),
            }),
        })
        .expect("finish");
    let consumer = builder
        .finish_definition(
            finish,
            p::FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .expect("finish fragment");

    let mut plan = p::PlanBuilder::new(p::PlanVersionId::try_new([4; 16]).expect("version"));
    plan.insert_constant_pool(
        ints,
        pool(
            "c1",
            ty(DataType::Int64, false),
            Int64Array::from(vec![1, 2]).to_data(),
        ),
    )
    .expect("int pool");
    plan.insert_constant_pool(
        strings,
        pool(
            "c2",
            ty(DataType::Utf8, false),
            StringArray::from(vec!["a", "b"]).to_data(),
        ),
    )
    .expect("string pool");
    plan.add_fragment(producer).expect("add writer fragment");
    plan.add_fragment(consumer).expect("add finish fragment");
    plan.add_edge(p::Edge {
        merge_keys: None,
        role: p::OutputRole::WriterResults,
        delivery: p::DeliveryRequirement::MustDrain,
        id: edge,
        kind: p::EdgeKind::Stream,
        source: p::EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: writer_fragment,
            projection: fields.iter().map(|field| field.value).collect(),
        },
        destination: p::EdgeDestination {
            fragment: finish_fragment,
            node: exchange,
            receive_mapping: mapping,
        },
        partitioning: p::EdgePartitioning {
            source: p::Distribution::Singleton,
            source_multiplicity: p::RowMultiplicity::SingleCopy,
            destination: p::Distribution::Singleton,
            destination_multiplicity: p::RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .expect("edge");
    plan.set_result_port(p::ResultPort {
        fragment: finish_fragment,
        output: p::OutputPort {
            node: finish,
            columns: outputs.iter().map(|field| field.value).collect(),
        },
        fields: outputs
            .iter()
            .map(|field| p::ResultField {
                domain: p::ResultValueDomain::Plain,
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .expect("result port");
    (
        plan.finish_observed(&SqlCompileControl::unbounded())
            .expect("validated writer plan"),
        session,
    )
}

/// Explicit package extraction bounds for write fixtures.
fn admission() -> p::FragmentPackageAdmission {
    p::FragmentPackageAdmission {
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: p::PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

pub fn extract(
    plan: &p::PhysicalPlan,
    writes: &BTreeMap<WriteTargetOrdinal, ConnectorWriteRecipeDraft>,
) -> Result<BTreeMap<p::FragmentId, p::FragmentPackage>, p::FragmentPackageExtractionError> {
    let control = SqlCompileControl::unbounded();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        admissions.insert(id, admission());
    }
    p::extract_fragment_packages(plan, &BTreeMap::new(), writes, &admissions, &control)
}

/// Real checked writer/finish packages frozen by the production artifact author.
/// This component fixture installs no connector runtime or application workload.
pub fn frozen_write_fragments() -> (
    p::PhysicalPlan,
    crate::preparation::frozen::FragmentAttachment,
) {
    let (plan, session) = insert_values_plan();
    let control = SqlCompileControl::unbounded();
    let writes = author_frozen_writes(&plan, &session, &control).expect("sealed write recipes");
    let packages = extract(&plan, &writes).expect("checked writer/finish packages");
    let fragments = packages
        .into_iter()
        .map(|(id, package)| {
            let artifact = crate::preparation::frozen::FragmentArtifact::freeze_package(
                &package,
                plan.edges(),
                &crate::preparation::package_freeze::CompiledPackageCarrier::for_test(),
                &control,
            )
            .expect("production frozen writer facts");
            (id.get(), artifact)
        })
        .collect();
    let root = crate::preparation::physical_encoding::completed_plan_topology(&plan)
        .unwrap()
        .anchor;
    let attachment =
        crate::preparation::frozen::FragmentAttachment::for_completed_plan(fragments, root)
            .unwrap();
    (plan, attachment)
}
