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

//! Exercise compiled writer and finish bindings, pipeline preparation and
//! the pages delivered to a recording connector through the actual Exchange.

mod input_routing;
mod inputs;
mod router;
mod statistics;

pub(crate) use statistics::{
    compiled_statistics_finish_fixture, compiled_statistics_writer_fixture,
};

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, BinaryArray, Int8Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorWriteExecution, root_write_result_schema, writer_output_schema,
};
use novarocks_connector_api::{
    ConnectorWriteRecipeCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition,
};
use novarocks_connector_types::{CatalogHandle, ConnectorErrorKind};
use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorError,
    ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    ConnectorWriteRecipeDraft, PureConnectorCompileError,
};
use novarocks_expression_types::RootScope;
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{
    Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
    FragmentId, FragmentPackage, FragmentSink, NodeId, NodeKind, OutputPort, PhysicalNode,
    PhysicalPlan, PhysicalProperties, PipelineDopDomain, PlanVersionId,
    ROOT_WRITE_RESULT_SCHEMA_REVISION, ResultField, ResultPort, RowMultiplicity, ValueOrigin,
    WRITER_MULTIPLEX_SCHEMA_REVISION, WriteTargetOrdinal, WriterDerivedKind, WriterFinishSpec,
    WriterRelationField, WriterRelationFieldRole, WriterRelationSchema, WriterTarget,
    WriterTargetField, extract_fragment_packages,
};
use novarocks_scalar_types::{
    CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};

use super::super::family_fixture;
use super::exchange_support::{FixtureControl, admission, options};
use crate::exec::chunk::Chunk;
use crate::exec::node::table_finish::TableFinishRuntimeBinding;
use crate::exec::node::table_write_relation::ConnectorCommitFragmentCarrierValidator;
use crate::exec::node::table_writer::{
    TableWriterPhysicalContextTemplate, TableWriterRuntimeBinding,
};
use crate::exec::operators::table_writer::tests::{
    TestFragmentEncoder, TestWriteExecution, WriteExecutionStats, adapter, catalog_handle,
    commit_fragment, request_context, writer_handle,
};
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::ExchangeBindings;
use crate::exec::pipeline::executor::{
    prepare_compiled_program_pipeline_execution_with_profiler,
    prepare_compiled_program_with_sink_materializer,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::endpoint::{RuntimeEndpoint, TaskDestination};
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::CompiledWriterBindings;
use crate::runtime::task::instance::TaskSinkAssignment;
use crate::runtime::task::io::NoopTaskEventSink;
use crate::runtime::task::io::exchange::test_support::Fixture;
use crate::runtime::task::sink::{MaterializedCompiledSink, materialize_compiled_sink};

const WRITER_FINST: UniqueId = UniqueId::new(0x81, 0x01);
const FINISH_FINST: UniqueId = UniqueId::new(0x82, 0x02);
const EDGE: EdgeId = EdgeId::new(9);

fn ty(data_type: DataType, nullable: bool) -> FunctionValueType {
    FunctionValueType::new(data_type, nullable)
}

fn property(distribution: Distribution) -> PhysicalProperties {
    PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 4,
        requires_power_of_two: false,
    }
}

/// The connector's own input fields: a NOT NULL `c1` and a nullable `c2`.
fn target_fields() -> Vec<Field> {
    vec![
        Field::new("c1", DataType::Int64, false),
        Field::new("c2", DataType::Utf8, true),
    ]
}

/// The recipe of the test connector's writer handle: its exact binding, a
/// handle payload under that binding, and the connector's input fields.
fn draft() -> ConnectorWriteRecipeDraft {
    draft_with_fields(target_fields())
}

fn draft_with_fields(fields: Vec<Field>) -> ConnectorWriteRecipeDraft {
    let storage = vec![None; fields.len()];
    draft_with_storage(fields, storage)
}

fn draft_with_storage(
    fields: Vec<Field>,
    storage: Vec<Option<FunctionValueType>>,
) -> ConnectorWriteRecipeDraft {
    let binding = adapter().binding().clone();
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            ConnectorCodecCategory::WriteHandle,
        ),
        bytes::Bytes::from_static(b"writer-handle"),
    );
    ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        ConnectorWriteInputShape::Data {
            fields: fields
                .into_iter()
                .enumerate()
                .map(|(ordinal, field)| {
                    let execution = ty(field.data_type().clone(), field.is_nullable());
                    // These are the fixed connector's independent value
                    // declarations; the original source Field carries no
                    // semantic authority for the complete typed projection.
                    let binding = ConnectorWriteFieldBinding::try_new_typed(
                        ConnectorWriteFieldToken::from_bytes([ordinal as u8 + 1; 32]),
                        field,
                        execution,
                    )
                    .unwrap();
                    match storage[ordinal].clone() {
                        Some(storage) => binding.with_storage_type(storage).unwrap(),
                        None => binding,
                    }
                })
                .collect(),
        },
    )
    .unwrap()
}

/// The multiplex relation or the Root relation with the given statistics width.
fn relation_fields(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    owner: NodeId,
    statistics: Option<usize>,
) -> Box<[WriterRelationField]> {
    let schema = if let Some(width) = statistics {
        root_write_result_schema(width)
    } else {
        writer_output_schema()
    };
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let (role, kind) = match index {
                0 => (
                    WriterRelationFieldRole::Kind,
                    WriterDerivedKind::RelationKind,
                ),
                1 => (
                    WriterRelationFieldRole::TargetOrdinal,
                    WriterDerivedKind::WriteTargetOrdinal,
                ),
                2 => (
                    WriterRelationFieldRole::RowCount,
                    WriterDerivedKind::AffectedRows,
                ),
                3 => (
                    WriterRelationFieldRole::CommitFragment,
                    WriterDerivedKind::CommitFragment,
                ),
                _ => (
                    WriterRelationFieldRole::Auxiliary,
                    WriterDerivedKind::RelationAuxiliary,
                ),
            };
            let ty = ty(field.data_type().clone(), field.is_nullable());
            let value = builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: owner,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: field.name().as_str().into(),
                ty,
                role,
            }
        })
        .collect()
}

/// The two-fragment plan of `INSERT INTO t VALUES <rows>` without statistics.
/// A `None` cell is a NULL literal of a nullable BIGINT.
fn plan(rows: &[(Option<i64>, &str)]) -> (PhysicalPlan, NodeId) {
    let nullable = rows.iter().any(|(value, _)| value.is_none());
    plan_with_cells(
        [ty(DataType::Int64, nullable), ty(DataType::Utf8, false)],
        rows.iter()
            .map(|(value, text)| {
                [
                    value.map_or(
                        crate::exec::operators::family_fixture::constant_sources::null(),
                        crate::exec::operators::family_fixture::constant_sources::i64,
                    ),
                    crate::exec::operators::family_fixture::constant_sources::utf8((*text).into()),
                ]
            })
            .collect(),
        &draft(),
        novarocks_physical_plan::ConstantPools::empty(),
    )
}

fn plan_with_cells(
    types: [FunctionValueType; 2],
    rows: Vec<[novarocks_functions::ConstantValue; 2]>,
    draft: &ConnectorWriteRecipeDraft,
    constants: novarocks_physical_plan::ConstantPools,
) -> (PhysicalPlan, NodeId) {
    let fixture_sources =
        crate::exec::operators::family_fixture::constant_sources::Sources::from_pools(
            constants.clone(),
        );
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(1),
            &fixture_sources,
        );
    let source = builder.reserve_node_id().unwrap();
    let values = types
        .iter()
        .enumerate()
        .map(|(ordinal, value_type)| {
            builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let cells = rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .zip(&types)
                .map(|(value, ty)| {
                    let definition = builder.constant(source, ty.clone(), value);
                    builder
                        .unit(source)
                        .unwrap()
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                })
                .collect::<Box<[_]>>()
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: source,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Values { rows: cells },
        })
        .unwrap();
    plan_over_input(
        &fixture_sources,
        builder,
        (source, values, Distribution::Singleton),
        draft,
        constants,
        None,
    )
}

/// The writer over the node `input` of its own fragment, and the finish.
/// An `upstream` fragment feeds that node through its edge.
fn plan_over_input(
    fixture_sources: &crate::exec::operators::family_fixture::constant_sources::Sources,
    mut builder: crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    (source, values, distribution): (NodeId, Vec<novarocks_physical_plan::ValueId>, Distribution),
    draft: &ConnectorWriteRecipeDraft,
    constants: novarocks_physical_plan::ConstantPools,
    upstream: Option<(
        crate::exec::operators::family_fixture::constant_sources::Fragment,
        Edge,
    )>,
) -> (PhysicalPlan, NodeId) {
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let writer = builder.reserve_node_id().unwrap();
    let fields = relation_fields(&mut builder, writer, None);
    let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> = draft
        .input()
        .fields_iter()
        .zip(&values)
        .map(|(binding, value)| WriterTargetField {
            storage_type: binding.storage_type().cloned(),
            projected: builder
                .add_value(
                    (ty(
                        binding.field().data_type().clone(),
                        binding.field().is_nullable(),
                    ))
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
            ty: ty(
                binding.field().data_type().clone(),
                binding.field().is_nullable(),
            ),
            hidden: false,
        })
        .collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(distribution.clone())]),
            output_properties: property(Distribution::Unconstrained),
            output: OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: draft.payload().clone(),
                    write_target_ordinal: ordinal,
                    input: values.clone().into_boxed_slice(),
                    required_distribution: distribution,
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .unwrap();
    family_fixture::seal_no_call_units(&mut builder);
    let producer = builder
        .finish_definition(
            writer,
            FragmentSink::Stream { edge: EDGE },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(2),
            fixture_sources,
        );
    let exchange = builder.reserve_node_id().unwrap();
    let imported = fields
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: field.value,
                    },
                )
                .unwrap();
            WriterRelationField {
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
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: exchange,
                columns: imported.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::ExchangeSource {
                edge: EDGE,
                imports: mapping.clone(),
            },
        })
        .unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let outputs = relation_fields(&mut builder, finish, Some(0));
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([ordinal]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: imported,
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: outputs.clone(),
                },
                final_aggregates: Box::default(),
                statistics_targets: Box::default(),
            }),
        })
        .unwrap();
    family_fixture::seal_no_call_units(&mut builder);
    let consumer = builder
        .finish_definition(
            finish,
            FragmentSink::Result,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([8; 16]).unwrap(),
        fixture_sources,
    )
    .with_constant_pools(constants);
    if let Some((fragment, edge)) = upstream {
        plan.add_fragment(fragment).unwrap();
        plan.add_edge(edge).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        merge_keys: None,
        role: novarocks_physical_plan::OutputRole::WriterResults,
        delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: FragmentId::new(1),
            projection: fields.iter().map(|field| field.value).collect(),
        },
        destination: EdgeDestination {
            fragment: FragmentId::new(2),
            node: exchange,
            receive_mapping: mapping,
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        fragment: FragmentId::new(2),
        output: OutputPort {
            node: finish,
            columns: outputs.iter().map(|field| field.value).collect(),
        },
        fields: outputs
            .iter()
            .map(|field| ResultField {
                domain: crate::test_result_domain::result_value_domain(&field.ty),
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    (
        plan.finish_observed(&FixtureControl)
            .unwrap_or_else(|error| panic!("the writer plan validates: {error:?}")),
        exchange,
    )
}

fn packages(plan: &PhysicalPlan) -> BTreeMap<FragmentId, FragmentPackage> {
    packages_with_draft(plan, draft())
}

fn packages_with_draft(
    plan: &PhysicalPlan,
    draft: ConnectorWriteRecipeDraft,
) -> BTreeMap<FragmentId, FragmentPackage> {
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        admissions.insert(id, admission());
    }
    extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::from([(WriteTargetOrdinal::try_new(0).unwrap(), draft)]),
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

/// Keeps the draft: a pure contract fixture, not the installed Iceberg port.
struct KeepDraft;
impl ConnectorWriteRecipeCompiler for KeepDraft {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        _: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<ConnectorError>> {
        Ok(draft.clone())
    }
}

fn compile(package: FragmentPackage, pipeline_dop: usize, root_sink: bool) -> Arc<LocalProgram> {
    let connector = adapter().binding().connector_name().clone();
    let connectors = PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            false,
            true,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            None,
            Some(Arc::new(KeepDraft)
                as Arc<
                    dyn ConnectorWriteRecipeCompiler<Error = ConnectorError>,
                >),
        )],
        &FixtureControl,
    )
    .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(package), &connectors, &FixtureControl).unwrap();
    Arc::new(
        compile_fragment(
            validated,
            &crate::test_catalogue::random(),
            LocalCompileOptions {
                pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
                ..options(root_sink.then(|| NonZeroUsize::new(1).unwrap()))
            },
            &FixtureControl,
        )
        .unwrap_or_else(|error| {
            panic!(
                "fixture fragment compiles: unsupported={}, kind={error:?}; {error}",
                error.is_unsupported()
            )
        }),
    )
}

/// Records every page the connector writer accepts and stages one artifact
/// per writer.
#[derive(Default)]
struct Recorded {
    opened: usize,
    batches: Vec<RecordBatch>,
    /// The driver whose writer accepted the batch at the same position.
    drivers: Vec<u32>,
}

struct RecordingExecution {
    catalog_handle: CatalogHandle,
    recorded: Arc<Mutex<Recorded>>,
    expected_fields: Vec<Field>,
}

#[async_trait::async_trait]
impl ConnectorWriteExecution for RecordingExecution {
    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }

    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        assert_eq!(request.physical.writer_ordinal(), 0);
        assert_eq!(
            request.expected_schema.as_ref(),
            &Schema::new(self.expected_fields.clone()),
            "the writer opens over the connector's exact input schema"
        );
        self.recorded.lock().unwrap().opened += 1;
        Ok(Box::new(RecordingWriter {
            driver: request.physical.driver_id(),
            recorded: Arc::clone(&self.recorded),
        }))
    }
}

struct RecordingWriter {
    driver: u32,
    recorded: Arc<Mutex<Recorded>>,
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for RecordingWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        let mut recorded = self.recorded.lock().unwrap();
        recorded.batches.push(batch);
        recorded.drivers.push(self.driver);
        Ok(())
    }

    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        Ok(vec![commit_fragment(b"staged".to_vec())])
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }
}

/// Accepts every canonical carrier; the real one belongs to the backend.
struct AcceptCarriers;
impl ConnectorCommitFragmentCarrierValidator for AcceptCarriers {
    fn validate(&self, _: WriteTargetOrdinal, encoded: &[u8]) -> Result<(), ConnectorError> {
        if encoded.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "empty carrier",
            ));
        }
        Ok(())
    }
}

fn root_of(program: &LocalProgram) -> ProgramNodeId {
    program.graph().root()
}

fn writer_bindings(
    program: &LocalProgram,
    recorded: &Arc<Mutex<Recorded>>,
) -> CompiledWriterBindings {
    let mut bindings = CompiledWriterBindings::default();
    bindings
        .bind_writer(
            root_of(program),
            TableWriterRuntimeBinding::try_new(
                novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter::new(
                    writer_handle(),
                    (),
                ),
                Arc::new(RecordingExecution {
                    catalog_handle: catalog_handle(),
                    recorded: Arc::clone(recorded),
                    expected_fields: program.write_recipes()[&root_of(program)]
                        .draft()
                        .input()
                        .fields_iter()
                        .map(|binding| binding.field().clone())
                        .collect(),
                }),
                TableWriterPhysicalContextTemplate::new([1; 16], 1, [2; 16], 0),
                request_context(),
                Arc::new(TestFragmentEncoder),
            )
            .unwrap(),
        )
        .unwrap();
    bindings
}

fn finish_bindings(program: &LocalProgram) -> CompiledWriterBindings {
    let mut bindings = CompiledWriterBindings::default();
    bindings
        .bind_finish(
            root_of(program),
            TableFinishRuntimeBinding::new(Arc::new(AcceptCarriers)),
        )
        .unwrap();
    bindings
}

fn run(
    fixture: &Fixture,
    program: &Arc<LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    exchange: ExchangeBindings,
    writers: CompiledWriterBindings,
    instance: UniqueId,
    pipeline_dop: i32,
) -> crate::runtime::task::ExecutionResult<()> {
    prepare_compiled_program_pipeline_execution_with_profiler(
        Arc::clone(program),
        sink,
        exchange,
        crate::exec::pipeline::binding::ScanBindings::default(),
        writers,
        Some((instance.high(), instance.low())),
        None,
        pipeline_dop,
        fixture.state(instance),
        Arc::new(NoopTaskEventSink),
    )?
    .start()
    .join()
}

struct Insert {
    writer: Arc<LocalProgram>,
    finish: Arc<LocalProgram>,
}

fn insert(rows: &[(Option<i64>, &str)], writer_dop: usize) -> Insert {
    let (plan, _) = plan(rows);
    let mut packages = packages(&plan);
    Insert {
        writer: compile(
            packages.remove(&FragmentId::new(1)).unwrap(),
            writer_dop,
            false,
        ),
        finish: compile(packages.remove(&FragmentId::new(2)).unwrap(), 1, true),
    }
}

/// Run the writer fragment into the finish fragment's receiver and return
/// the writer's outcome; the finish is run only when the writer succeeded.
fn run_insert(
    insert: &Insert,
    writer_dop: i32,
    recorded: &Arc<Mutex<Recorded>>,
) -> crate::runtime::task::ExecutionResult<Vec<Chunk>> {
    run_insert_in(
        &Fixture::new(),
        insert,
        ExchangeBindings::default(),
        writer_dop,
        recorded,
    )
}

/// The same run whose writer fragment reads the exchange inputs `input`.
fn run_insert_in(
    fixture: &Fixture,
    insert: &Insert,
    input: ExchangeBindings,
    writer_dop: i32,
    recorded: &Arc<Mutex<Recorded>>,
) -> crate::runtime::task::ExecutionResult<Vec<Chunk>> {
    let bindings = fixture.receivers(&insert.finish, FINISH_FINST, |_| vec![WRITER_FINST]);
    let writer_sink = fixture
        .sink(
            &insert.writer,
            &TaskSinkAssignment::StreamDestinations {
                destinations: vec![
                    TaskDestination::new(
                        fixture.task(FINISH_FINST),
                        RuntimeEndpoint::new("127.0.0.1", 9030).expect("endpoint"),
                        0,
                        1,
                    )
                    .expect("destination"),
                ],
            },
            WRITER_FINST,
            fixture.transport.clone(),
            None,
            None,
        )
        .expect("compiled stream sink");
    run(
        fixture,
        &insert.writer,
        writer_sink,
        input,
        writer_bindings(&insert.writer, recorded),
        WRITER_FINST,
        writer_dop,
    )?;
    let output = ResultSinkBuffer::new();
    let finish_sink = materialize_compiled_sink(
        &insert.finish,
        &TaskSinkAssignment::None,
        FINISH_FINST,
        crate::runtime::task::io::exchange::discard_exchange_transmitter(),
        Some(Box::new(ResultSinkFactory::new(output.clone()))),
        None,
        &fixture.runtime,
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .expect("compiled result sink");
    run(
        fixture,
        &insert.finish,
        finish_sink,
        bindings,
        finish_bindings(&insert.finish),
        FINISH_FINST,
        1,
    )?;
    Ok(output.take_chunks())
}

#[test]
fn the_stream_sink_of_a_writer_task_delivers_its_output() {
    let rows = [(Some(1), "a"), (Some(2), "b")];
    for dop in [1, 2] {
        let insert = insert(&rows, dop);
        let fixture = Fixture::new();
        let state = fixture.measured_state(WRITER_FINST);
        run_insert_in(
            &fixture,
            &insert,
            ExchangeBindings::default(),
            i32::try_from(dop).unwrap(),
            &Arc::default(),
        )
        .unwrap();
        let control = state.error_state();
        let (operators, _) = control
            .execution_measurements()
            .unwrap()
            .operator_snapshot();
        let ends = family_fixture::pipeline_ends(&operators);
        // The writer passes on one summary and one staged fragment.
        assert_eq!(ends, [(root_of(&insert.writer).index() as i32, false, 2)]);
    }
}

#[test]
fn compiled_insert_values_writes_pages_and_publishes_the_root_relation() {
    let rows = [(Some(1), "a"), (Some(2), "b")];
    let insert = insert(&rows, 1);
    let writer = root_of(&insert.writer);
    let ProgramNodeKind::TableWriter { projection, .. } =
        insert.writer.graph().nodes()[writer.index()].kind()
    else {
        panic!("the compiled root is a TableWriter");
    };
    // The connector keeps its independently signed nullable target declaration.
    let connector_fields = target_fields();
    let connector_types = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    let recipe = insert.writer.write_recipes().get(&writer).unwrap();
    assert_eq!(recipe.draft().input().field_count(), connector_fields.len());
    for (ordinal, binding) in recipe.draft().input().fields_iter().enumerate() {
        assert_eq!(binding.field(), &connector_fields[ordinal]);
        assert_eq!(binding.execution_type(), Some(&connector_types[ordinal]));
    }
    // The independent projected values carry the complete signed Connector input.
    let projected_types = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    let execution_schema = Schema::new(vec![
        Field::new("c1", DataType::Int64, false),
        Field::new("c2", DataType::Utf8, true),
    ]);
    assert_eq!(projection.layout.schema().as_ref(), &execution_schema);
    for (ordinal, projected) in projected_types.iter().enumerate() {
        assert_eq!(
            projection.layout.value_binding_at(ordinal),
            Some(projected.typed_binding())
        );
    }
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let chunks = run_insert(&insert, 1, &recorded).expect("the compiled insert runs");

    // Every page retains that exact complete execution projection.
    let recorded = recorded.lock().unwrap();
    assert_eq!(recorded.opened, 1, "one driver opens one writer");
    let mut written = Vec::new();
    for batch in &recorded.batches {
        assert_eq!(batch.schema().as_ref(), &execution_schema);
        let c1 = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let c2 = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            written.push((c1.value(row), c2.value(row).to_string()));
        }
    }
    assert_eq!(
        written,
        [(1, "a".to_string()), (2, "b".to_string())],
        "both literal rows are written once, in order"
    );

    // The Root relation is the exact SPI schema, nested child names
    // included, so the coordinator's exact-schema decoder reads it: one summary
    // of two rows and one prepared fragment of the writer's staged artifact.
    let mut summary = None;
    let mut fragments = Vec::new();
    for chunk in &chunks {
        assert_eq!(
            chunk.schema().as_ref(),
            root_write_result_schema(0).as_ref()
        );
        let kinds = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let counts = chunk
            .record_batch()
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let payloads = chunk
            .record_batch()
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for row in 0..chunk.len() {
            match kinds.value(row) {
                1 => summary = Some(counts.value(row)),
                2 => fragments.push(payloads.value(row).to_vec()),
                other => panic!("unexpected Root row kind {other}"),
            }
        }
    }
    assert_eq!(summary, Some(2));
    assert_eq!(fragments, [b"staged".to_vec()]);
}

#[test]
fn task_output_policy_sizes_writer_fragments_through_the_compiled_pipeline() {
    let insert = insert(&[(Some(1), "a"), (Some(2), "b")], 1);
    let fragment_bytes = 64 * 1024 + 1;
    let fixture = Fixture::new();
    let output = ResultSinkBuffer::new();
    let mut bindings = CompiledWriterBindings::default();
    bindings
        .bind_writer(
            root_of(&insert.writer),
            TableWriterRuntimeBinding::try_new(
                novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter::new(
                    writer_handle(),
                    (),
                ),
                Arc::new(
                    TestWriteExecution::new(Arc::new(WriteExecutionStats::default()))
                        .with_fragments(3, fragment_bytes),
                ),
                TableWriterPhysicalContextTemplate::new([1; 16], 1, [2; 16], 0),
                request_context(),
                Arc::new(TestFragmentEncoder),
            )
            .unwrap(),
        )
        .unwrap();
    let policy = novarocks_connector_api::connector::ScanOutputPolicy {
        soft_target_new_column_bytes: 64 * 1024,
        ..novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
    };
    prepare_compiled_program_with_sink_materializer(
        insert.writer,
        |_, authors| {
            authors.seal().expect("no independent summary outputs");
            Ok(MaterializedCompiledSink::single(Box::new(
                ResultSinkFactory::new(output.clone()),
            )))
        },
        ExchangeBindings::default(),
        crate::exec::pipeline::binding::ScanBindings::default(),
        bindings,
        Some((WRITER_FINST.high(), WRITER_FINST.low())),
        None,
        1,
        policy,
        fixture.state(WRITER_FINST),
        Arc::new(NoopTaskEventSink),
        None,
    )
    .expect("build the actual compiled writer")
    .start()
    .join()
    .expect("write and publish the complete relation");
    let chunks = output.take_chunks();
    assert_eq!(
        chunks.iter().map(Chunk::len).collect::<Vec<_>>(),
        [1, 1, 1, 1]
    );
    for (ordinal, chunk) in chunks[1..].iter().enumerate() {
        let fragments = chunk
            .record_batch()
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("writer commit-fragment column");
        assert_eq!(
            fragments.value(0),
            vec![u8::try_from(ordinal).unwrap(); fragment_bytes]
        );
    }
}

/// A Task that binds no writer capability, or binds one for a node that is
/// not its writer, is refused before any driver is prepared.
#[test]
fn compiled_writer_bindings_cover_exactly_the_programs_writer_family() {
    let insert = insert(&[(Some(1), "a")], 1);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    assert!(
        CompiledWriterBindings::default()
            .validate(&insert.writer)
            .unwrap_err()
            .to_string()
            .contains("table writers")
    );
    assert!(
        writer_bindings(&insert.writer, &recorded)
            .validate(&insert.finish)
            .unwrap_err()
            .to_string()
            .contains("table writers")
    );
    assert!(
        CompiledWriterBindings::default()
            .validate(&insert.finish)
            .unwrap_err()
            .to_string()
            .contains("table finishes")
    );
    // Look up each validated capability by the same root the pipeline builder uses.
    let writer = writer_bindings(&insert.writer, &recorded);
    writer.validate(&insert.writer).unwrap();
    let writer_root = root_of(&insert.writer);
    assert!(writer.writer(writer_root).is_some());
    assert!(writer.finisher(writer_root).is_none());

    let finish = finish_bindings(&insert.finish);
    finish.validate(&insert.finish).unwrap();
    let finish_root = root_of(&insert.finish);
    assert!(finish.finisher(finish_root).is_some());
    assert!(finish.writer(finish_root).is_none());
}

/// Inspect the writer factory before a driver acquires the Task's writer.
#[test]
fn writer_assembly_keeps_values_and_writer_origins_distinct() {
    let insert = insert(&[(Some(1), "a")], 1);
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let program = &insert.writer;
    let error = super::assemble(program, Default::default(), 1)
        .err()
        .expect("missing writer");
    assert!(
        error.to_string().contains("missing Task write binding"),
        "{error}"
    );
    let graph = super::assemble(program, writer_bindings(program, &recorded), 1).unwrap();
    let [pipeline] = graph.pipelines.as_slice() else {
        panic!("one writer pipeline")
    };
    let nodes = program.graph().nodes();
    let first = pipeline.factories.first().unwrap();
    let last = pipeline.factories.last().unwrap();
    assert_eq!(first.measurement_operator_name(), Some("ValuesSource"));
    assert_eq!(
        first.compiled_operator_profile().unwrap().sources.as_ref(),
        nodes[0].physical_sources()
    );
    assert_eq!(
        last.compiled_operator_profile().unwrap().sources.as_ref(),
        nodes[root_of(program).index()].physical_sources()
    );
}
