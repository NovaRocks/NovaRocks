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

//! The compiled writer binder against the installed test write execution.
//!
//! The test write execution belongs to connector `test` over catalog
//! `write_catalog` at generation `[9; 32]`; its codec decodes a non-empty
//! UTF-8 handle payload under exactly that header. The pure write compiler
//! keeps the draft, because the test connector has no private facts.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use bytes::Bytes;
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::ConnectorWriteRecipeCompiler;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorError, ConnectorName, ConnectorWriteBinding,
    ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    ConnectorWriteRecipeDraft, PureConnectorCompileError,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_resource_api::stop::StopSource;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

use super::*;
use crate::connector_write_test_support::{
    RecordingWriteExecution, TEST_WRITE_CATALOG, test_write_adapter, test_write_scan_runtime,
};

struct Unbounded;
impl PureCompileControl for Unbounded {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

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

/// A write binding of connector `test` over `catalog` at generation `[9; 32]`.
fn binding(catalog: &str) -> ConnectorWriteBinding {
    let selected_catalog_name = CatalogName::try_from_canonical(catalog).unwrap();
    ConnectorWriteBinding::new(
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([9; 32])),
        ConnectorName::parse("test").unwrap(),
    )
}

/// A connector-validated recipe whose handle payload is `handle` under its
/// binding's own header.
fn recipe(binding: ConnectorWriteBinding, handle: &'static [u8]) -> ConnectorWriteRecipe {
    let payload = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            ConnectorCodecCategory::WriteHandle,
        ),
        Bytes::from_static(handle),
    );
    let draft = ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        ConnectorWriteInputShape::Data {
            fields: vec![
                ConnectorWriteFieldBinding::try_new_typed(
                    ConnectorWriteFieldToken::from_bytes([1; 32]),
                    Field::new("c1", DataType::Int64, false),
                    novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                )
                .unwrap(),
            ],
        },
    )
    .unwrap();
    ConnectorWriteRecipe::try_compile_with_connector(&draft, &KeepDraft, &Unbounded).unwrap()
}

fn execution_id() -> QueryExecutionId {
    QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(5, 6),
        novarocks_execution_types::AttemptId::new(3).expect("attempt"),
    )
    .expect("execution id")
}

const FINST: UniqueId = UniqueId::new(7, 8);

fn bind(
    runtime: &crate::ConnectorScanRuntime,
    recipe: &ConnectorWriteRecipe,
) -> Result<TableWriterRuntimeBinding, CompiledWriterBindingError> {
    bind_target(runtime, recipe, 0, &mut TaskWriterPreparations::default())
}
fn bind_target<'a>(
    runtime: &crate::ConnectorScanRuntime,
    recipe: &'a ConnectorWriteRecipe,
    ordinal: u32,
    cache: &mut TaskWriterPreparations<'a>,
) -> Result<TableWriterRuntimeBinding, CompiledWriterBindingError> {
    let options = QueryOptions::default();
    bind_compiled_writer(
        ProgramNodeId::new(1),
        WriteTargetOrdinal::try_new(ordinal).unwrap(),
        recipe,
        &CompiledWriteTaskFacts {
            identity: &crate::connector_scan_test_support::test_support::operation_identity(),
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
            worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
            runtime,
            task_key: FINST,
            query_options: &options,
            stop: StopSource::new().view(),
            physical_written_bytes: Default::default(),
        },
        cache,
    )
}

/// A recipe binds the installed write execution of exactly its binding: the
/// handle is decoded from the recipe's own payload and names that binding,
/// and the writer context is the Task's attempt with writer ordinal 0.
#[test]
fn a_compiled_writer_binds_the_installed_execution_of_its_binding() {
    let runtime = test_write_scan_runtime(
        execution_id(),
        FINST,
        Arc::new(RecordingWriteExecution::new()),
    );
    let writer = bind(&runtime, &recipe(binding(TEST_WRITE_CATALOG), b"target-0"))
        .expect("the recipe binds");
    assert_eq!(writer.handle().binding(), test_write_adapter().binding());
    let physical = writer.physical_template().for_driver(2);
    assert_eq!(physical.writer_ordinal(), 0);
    assert_eq!(physical.driver_id(), 2);
    assert_eq!(physical.execution_attempt_id(), 3);
}

/// A recipe for a catalog this query installed no write execution for has no
/// write capability on this backend; nothing is defaulted.
#[test]
fn a_recipe_for_an_uninstalled_catalog_is_refused() {
    let runtime = test_write_scan_runtime(
        execution_id(),
        FINST,
        Arc::new(RecordingWriteExecution::new()),
    );
    let error = match bind(&runtime, &recipe(binding("other_catalog"), b"target-0")) {
        Ok(_) => panic!("an uninstalled catalog must be refused"),
        Err(error) => error,
    };
    assert_eq!(error.node(), Some(1));
    use crate::CatalogExecutionAccessError;
    let actual = crate::execution_test_support::find_source::<CatalogExecutionAccessError>(&error)
        .expect("original query-leased catalog lookup");
    assert_eq!(
        actual,
        &CatalogExecutionAccessError::LeaseUnavailable {
            catalog: binding("other_catalog").catalog_handle().clone()
        }
    );
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(error.failure_fact(), actual.failure_fact());
}

/// A handle payload the installed decoder refuses is refused, not repaired.
#[test]
fn a_handle_the_installed_decoder_refuses_is_refused() {
    let runtime = test_write_scan_runtime(
        execution_id(),
        FINST,
        Arc::new(RecordingWriteExecution::new()),
    );
    let error = match bind(&runtime, &recipe(binding(TEST_WRITE_CATALOG), b"")) {
        Ok(_) => panic!("an undecodable handle must be refused"),
        Err(error) => error,
    };
    use novarocks_connector_types::{
        ConnectorCodecError, ConnectorCodecErrorKind, ConnectorFieldPath,
    };
    let actual = crate::execution_test_support::find_source::<ConnectorCodecError>(&error)
        .expect("the installed decoder's actual source");
    assert_eq!(actual.kind(), &ConnectorCodecErrorKind::InvalidValue);
    assert_eq!(
        actual.path(),
        &ConnectorFieldPath::root("writer_handle").field("connector_payload")
    );
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(error.failure_fact(), actual.failure_fact());
}

/// A finish binds the Task's canonical carrier validator, which refuses a
/// carrier that is not a canonical commit fragment.
#[test]
fn a_compiled_finish_binds_the_canonical_carrier_validator() {
    use novarocks_execution::exec::node::table_write_relation::ConnectorCommitFragmentCarrierValidator;

    let runtime = test_write_scan_runtime(
        execution_id(),
        FINST,
        Arc::new(RecordingWriteExecution::new()),
    );
    let options = QueryOptions::default();
    bind_compiled_finish(
        ProgramNodeId::new(2),
        &CompiledWriteTaskFacts {
            identity: &crate::connector_scan_test_support::test_support::operation_identity(),
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
            worker_process_id: novarocks_cluster_types::testkit::worker_process_id(),
            runtime: &runtime,
            task_key: FINST,
            query_options: &options,
            stop: StopSource::new().view(),
            physical_written_bytes: Default::default(),
        },
    )
    .expect("the finish binds");
    let validator = RootCommitFragmentCarrierValidator::new(execution_id(), 2);
    assert!(
        validator
            .validate(
                novarocks_connector_types::WriteTargetOrdinal::try_new(0).unwrap(),
                b"not a canonical carrier",
            )
            .is_err()
    );
}

/// The pure connector catalog that seals the test connector's writer recipes.
pub(crate) fn writer_connectors()
-> novarocks_connector_api::PureConnectorProgramCatalog<ConnectorError> {
    use novarocks_connector_api::{
        PureConnectorManifestEntry, PureConnectorProgramCatalog, PureConnectorProgramDefinition,
    };
    let connector = ConnectorName::parse("test").unwrap();
    PureConnectorProgramCatalog::try_new(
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
        &Unbounded,
    )
    .unwrap()
}

/// The v2 bytes of the writer fragment of `INSERT INTO t VALUES (42)`
/// without statistics over the test write catalog, streaming its writer
/// relation to a finish fragment's receiver. Returns the bytes and that
/// receiver node.
pub(crate) fn writer_producer_package() -> (Vec<u8>, u32) {
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_physical_plan::*;
    use novarocks_plan_codec::physical_package_v2::encode_fragment_package;

    use novarocks_connector_api::connector::write_stack::{
        root_write_result_schema, writer_output_schema,
    };
    use novarocks_scalar_types::{CompileCheckpoints, EvaluationDemand};
    use prost::Message;
    use std::collections::BTreeMap;

    const EDGE: EdgeId = EdgeId::new(3);
    let int64 = || ValueType::new(DataType::Int64, false);
    let property = |distribution| PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let dop = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    let draft = recipe(binding(TEST_WRITE_CATALOG), b"target-0")
        .draft()
        .clone();
    let relation = |builder: &mut FragmentBuilder, owner: NodeId, root: bool| {
        let schema = if root {
            root_write_result_schema(0)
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
                let ty = ValueType::new(field.data_type().clone(), field.is_nullable());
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
            .collect::<Box<[_]>>()
    };

    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let pool = ConstantPoolId::new(42);
    let mut builder = FragmentBuilder::new(FragmentId::new(1));
    let source = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: source,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let unit = builder.unit(source).unwrap();
    let definition = unit
        .add(
            None,
            int64(),
            ExprKind::Constant(ConstantReference { pool, ordinal: 0 }),
        )
        .unwrap();
    let cell = unit
        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: source,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([cell])]),
            },
        })
        .unwrap();
    let writer = builder.reserve_node_id().unwrap();
    let fields = relation(&mut builder, writer, false);
    let input = draft.input().fields_iter().next().unwrap();
    let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> =
        Box::from([WriterTargetField {
            storage_type: None,
            projected: builder
                .add_value(
                    (int64()).clone(),
                    novarocks_physical_plan::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: input.field().name().clone().into(),
            token: input.token(),
            input: value,
            ty: int64(),
            hidden: false,
        }]);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Unconstrained),
            output: OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: draft.payload().clone(),
                    write_target_ordinal: ordinal,
                    input: Box::from([value]),
                    required_distribution: Distribution::Singleton,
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
    let ports = builder.node_ports(source).unwrap();
    let mut work = CompileCheckpoints::try_new(&Unbounded, CompilePhase::Validate).unwrap();
    let unit = builder
        .take_unit_builder(source)
        .unwrap()
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(source, Arc::new(unit)).unwrap();
    let producer = builder
        .finish_definition(
            writer,
            FragmentSink::Stream { edge: EDGE },
            dop,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut builder = FragmentBuilder::new(FragmentId::new(2));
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
    let outputs = relation(&mut builder, finish, true);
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
    let consumer = builder
        .finish_definition(
            finish,
            FragmentSink::Result,
            dop,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    // Explicit fixture admission; these values are not production defaults.
    let constants =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        });
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([6; 16]).unwrap());
    plan.insert_constant_pool(
        pool,
        ConstantPool::try_new(
            Arc::new(int64().try_to_field("c1").unwrap()),
            int64(),
            arrow::array::Array::to_data(&arrow::array::Int64Array::from(vec![42_i64])),
            constants,
            CompilePhase::Validate,
            &Unbounded,
        )
        .unwrap(),
    )
    .unwrap();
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
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    let plan = plan.finish_observed(&Unbounded).unwrap();

    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        admissions.insert(
            id,
            FragmentPackageAdmission {
                source_retained_bytes: 64 << 20,
                property_projection_limits: PropertyProofProjectionLimits {
                    max_request_bytes: 16 << 20,
                    max_coexisting_bytes: 256 << 20,
                    max_projection_work: 16 << 20,
                },
            },
        );
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::from([(ordinal, draft)]),
        &admissions,
        &Unbounded,
    )
    .unwrap();
    let producer = packages.remove(&FragmentId::new(1)).unwrap();
    let bytes = encode_fragment_package(&producer, &Unbounded)
        .unwrap()
        .encode_to_vec();
    (bytes, exchange.get())
}

/// Observe the actual Worker resource factory with two independent physical
/// writers. Explicit small blocks and tagged storage must both return to
/// their original child. Scan storage belongs directly to the Task.
#[test]
fn admitted_writers_bind_independent_views_and_leave_scans_on_the_task() {
    use crate::ConnectorResourceBindingError;
    use novarocks_connector_api::connector::ConnectorExecutionResources;
    use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{
        AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryConsumerBytes,
        attribution::AttributingAllocator,
    };
    use std::alloc::{GlobalAlloc, Layout, System};

    let execution = execution_id();
    let runtime =
        test_write_scan_runtime(execution, FINST, Arc::new(RecordingWriteExecution::new()));
    assert!(matches!(
        runtime.admitted_writer_resource_factory(execution),
        Err(ConnectorResourceBindingError::BeforeAdmission)
    ));
    let manager = LocalMemoryManager::for_worker(8192, 0, 4096).unwrap();
    let query = manager.open_query(ExternalRef::new(5, 6), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding =
        QueryMemoryBinding::for_worker_context(execution, &manager, task.clone()).unwrap();
    runtime
        .install_connector_resource_binding(&binding)
        .unwrap();
    let scan = runtime
        .admitted_connector_resources_for_bound_task(execution)
        .unwrap();
    let create = runtime.admitted_writer_resource_factory(execution).unwrap();
    let first = create();
    let second = create();
    let resources = ConnectorExecutionResources::from_admitted_ledger(first.clone());
    assert!(
        resources
            .checkpoint()
            .unwrap_err()
            .to_string()
            .contains("before fragment admission")
    );
    let first_child = task.open_child("TableWriterOperator").unwrap();
    let second_child = task.open_child("TableWriterOperator").unwrap();
    first.bind_memory(&first_child).unwrap();
    assert!(second.checkpoint().is_err());
    second.bind_memory(&second_child).unwrap();
    assert!(first.bind_memory(&second_child).is_err());

    let allocator = AttributingAllocator::new(System);
    let tagged = Layout::new::<[u8; 768]>();
    let allocate = |view: &ConnectorExecutionResources| {
        let mut ptr = std::ptr::null_mut();
        view.run_allocation(tagged, &mut || {
            ptr = unsafe { allocator.alloc(tagged) };
            !ptr.is_null()
        })
        .unwrap();
        assert!(!ptr.is_null());
        ptr
    };
    let scan_block = allocate(&scan);
    let first_block = allocate(&resources);
    let small = Layout::new::<[u8; 80]>();
    let mut second_block = std::ptr::null_mut();
    second
        .allocate_required(small, &mut || {
            second_block = unsafe { allocator.alloc(small) };
            !second_block.is_null()
        })
        .unwrap();
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(first_child.accounted_bytes(), 776);
    assert_eq!(second_child.accounted_bytes(), 80);
    assert_eq!(
        query.top_consumers(),
        vec![
            MemoryConsumerBytes {
                consumer: MemoryConsumer::Named("TableWriterOperator"),
                bytes: 856
            },
            MemoryConsumerBytes {
                consumer: MemoryConsumer::Stage(1),
                bytes: 776
            },
        ]
    );
    // SAFETY: return the single required allocation through its own view
    // and each tagged allocation through its originating allocator.
    unsafe {
        second.release_required(small, &mut || allocator.dealloc(second_block, small));
        allocator.dealloc(first_block, tagged);
        allocator.dealloc(scan_block, tagged);
    }
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[derive(Default)]
struct PreparingExecution {
    inner: RecordingWriteExecution,
    calls: std::sync::atomic::AtomicUsize,
    budget: std::sync::OnceLock<
        Arc<dyn novarocks_execution::exec::node::table_writer::WriterResourceView>,
    >,
    live: Arc<()>,
    replacement:
        std::sync::OnceLock<novarocks_connector_api::connector::write_stack::ConnectorWriterHandle>,
}

#[async_trait::async_trait]
impl novarocks_connector_api::connector::write_stack::ConnectorWriteExecution
    for PreparingExecution
{
    fn catalog_handle(&self) -> &CatalogHandle {
        self.inner.catalog_handle()
    }
    fn prepare_writer(
        &self,
        handle: novarocks_connector_api::connector::write_stack::ConnectorWriterHandle,
        _target: WriteTargetOrdinal,
        _schema: &arrow::datatypes::SchemaRef,
    ) -> Result<ConnectorPreparedWriter, ConnectorError> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let handle = self.replacement.get().cloned().unwrap_or(handle);
        let value = ConnectorPreparedWriter::new(handle, self.live.clone());
        if let Some(view) = self.budget.get() {
            view.allocate_required(std::alloc::Layout::new::<[u8; 16384]>(), &mut || {
                panic!("growth must fail before allocation")
            })?;
        }
        Ok(value)
    }
    async fn open_writer(
        &self,
        _request: novarocks_connector_api::connector::write_stack::ConnectorOpenWriterRequest,
    ) -> Result<
        Box<dyn novarocks_connector_api::connector::write_stack::ConnectorBatchWriter>,
        ConnectorError,
    > {
        panic!("binding cannot open a physical writer")
    }
}

#[test]
fn preparation_reuses_only_the_same_target_definition_and_complete_input() {
    let provider = Arc::new(PreparingExecution::default());
    let runtime = test_write_scan_runtime(execution_id(), FINST, provider.clone());
    let a = recipe(binding(TEST_WRITE_CATALOG), b"same");
    let b = recipe(binding(TEST_WRITE_CATALOG), b"same");
    let mut input = a.draft().input().clone();
    let ConnectorWriteInputShape::Data { fields } = &mut input else {
        unreachable!()
    };
    fields[0] = ConnectorWriteFieldBinding::try_new_typed(
        ConnectorWriteFieldToken::from_bytes([2; 32]),
        fields[0].field().clone(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
    .unwrap();
    let different = ConnectorWriteRecipeDraft::try_new(
        a.draft().binding().clone(),
        a.draft().payload().clone(),
        input,
    )
    .unwrap();
    let c = ConnectorWriteRecipe::try_compile_with_connector(&different, &KeepDraft, &Unbounded)
        .unwrap();
    assert!(Arc::ptr_eq(c.draft().payload(), a.draft().payload()));
    let mut cache = TaskWriterPreparations::default();
    let first = bind_target(&runtime, &a, 0, &mut cache).unwrap();
    let second = bind_target(&runtime, &a, 0, &mut cache).unwrap();
    assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    bind_target(&runtime, &a, 1, &mut cache).unwrap();
    bind_target(&runtime, &b, 0, &mut cache).unwrap();
    bind_target(&runtime, &c, 0, &mut cache).unwrap();
    assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 4);
    drop((cache, first));
    assert_eq!(Arc::strong_count(&provider.live), 2);
    drop(second);
    assert_eq!(Arc::strong_count(&provider.live), 1);
}

/// The connector authors the prepared handle, so one naming another write
/// binding is refused while this writer binds, before any root output opens.
#[test]
fn a_prepared_handle_for_another_binding_is_refused_at_binding() {
    use novarocks_connector_api::connector::write_stack::{
        TypedConnectorWriteRuntime, WriteRuntimeAdapter,
    };
    struct ForeignRuntime(ConnectorWriteBinding);
    impl TypedConnectorWriteRuntime for ForeignRuntime {
        type CommitSession = ();
        type WriterHandle = String;
        type CommitFragment = String;

        fn binding(&self) -> &ConnectorWriteBinding {
            &self.0
        }
    }

    let provider = Arc::new(PreparingExecution::default());
    let foreign = WriteRuntimeAdapter::new(Arc::new(ForeignRuntime(binding("other_catalog"))));
    assert!(
        provider
            .replacement
            .set(foreign.wrap_writer_handle("target-0".to_owned()))
            .is_ok()
    );
    let runtime = test_write_scan_runtime(execution_id(), FINST, provider.clone());
    let error = bind(&runtime, &recipe(binding(TEST_WRITE_CATALOG), b"target-0"))
        .err()
        .expect("a foreign prepared handle must be refused");
    assert_eq!(error.node(), Some(1));
    assert!(
        error
            .detail()
            .contains("does not name the recipe's write binding"),
        "{error}"
    );
    assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(Arc::strong_count(&provider.live), 1);
}

#[test]
fn preparation_preserves_the_original_task_growth_failure_and_releases_partial_state() {
    use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    let provider = Arc::new(PreparingExecution::default());
    let execution = execution_id();
    let runtime = test_write_scan_runtime(execution, FINST, provider.clone());
    let manager = LocalMemoryManager::for_worker(8192, 0, 4096).unwrap();
    let query = manager.open_query(ExternalRef::new(5, 6), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let memory = QueryMemoryBinding::for_worker_context(execution, &manager, task.clone()).unwrap();
    runtime.install_connector_resource_binding(&memory).unwrap();
    let view = runtime.admitted_writer_resource_factory(execution).unwrap()();
    view.bind_memory(&task).unwrap();
    assert!(provider.budget.set(view).is_ok());
    let error = bind(&runtime, &recipe(binding(TEST_WRITE_CATALOG), b"target-0"))
        .err()
        .unwrap();
    let cause = crate::execution_test_support::find_source::<ConnectorError>(&error).unwrap();
    assert_eq!(
        cause.kind(),
        novarocks_connector_types::ConnectorErrorKind::ResourceExhausted
    );
    assert!(crate::execution_test_support::find_source::<ExecutionFailure>(cause).is_some());
    assert_eq!(Arc::strong_count(&provider.live), 1);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(task.accounted_bytes(), 0);
}
