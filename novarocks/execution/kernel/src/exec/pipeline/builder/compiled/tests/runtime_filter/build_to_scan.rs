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

//! A compiled runtime filter authored by local-compiler and run end to end.
//!
//! The fragment is `SELECT v0, v1 FROM t JOIN (VALUES (8), (20), (99)) b ON
//! v0 = c0` on one instance. The physical plan carries one complete-once
//! membership filter: the join's build key produces it and the probe scan's
//! `v0` consumes it at the scan source. It is authored with the real physical
//! builders, extracted as a checked package whose cuts number both endpoints,
//! connector-validated and compiled by local-compiler, then prepared by the
//! compiled pipeline builder.
//!
//! One run collects what the join's producer submits. A second run publishes
//! exactly that membership to the scan before its first read.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use novarocks_connector_api::{
    ConnectorReadProgramCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition,
};
use novarocks_connector_types::*;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    BindingRequirement, KernelAbiVersion, LocalProgram, ProgramNodeKind,
};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
};

use super::super::super::runtime_filter_fixture::{
    ControlledSubscription, FakeSession, Producer, accepting,
};
use super::{RecordingEvents, input, prepare_scan, state};
use crate::exec::operators::ResultSinkBuffer;
use crate::runtime::task::io::TaskEventSink;
use crate::runtime::task::scan::compiled_fixture::{FixtureScanOp, rows};
use crate::runtime_filter as execution;

const FRAGMENT: FragmentId = FragmentId::new(1);
const SCAN: NodeId = NodeId::new(10);
const JOIN: NodeId = NodeId::new(13);
const VALUES: NodeId = NodeId::new(30);
const FILTER: RuntimeFilterId = RuntimeFilterId::new(31);
/// The fragment's slice of the plan numbering: the producer, then the
/// consumer.
const PRODUCER_BINDING: u32 = 1;
const CONSUMER_BINDING: u32 = 2;
/// The build keys the join's producer publishes.
const BUILD_KEYS: [i64; 3] = [8, 20, 99];

struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn int64() -> ValueType {
    ValueType::new(DataType::Int64, false)
}

fn binding() -> ConnectorReadBinding {
    let instance = CatalogName::parse("lake").unwrap();
    ConnectorReadBinding::new(
        CatalogHandle::new(instance, CatalogVersion::from_bytes([3; 32])),
        ConnectorName::parse("alpha").unwrap(),
    )
}

fn payload(category: ConnectorCodecCategory, value: &'static [u8]) -> ConnectorEncodedPayload {
    let binding = binding();
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        Bytes::from_static(value),
    )
}

fn relation_payload() -> ConnectorReadRelationPayload {
    ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(ConnectorCodecCategory::ReadTable, b"table"),
        payload(ConnectorCodecCategory::ReadView, b"view"),
    )
}

fn columns() -> [ConnectorColumnReference; 2] {
    [b"c0" as &'static [u8], b"c1"].map(|bytes| ConnectorColumnReference {
        column_payload: payload(ConnectorCodecCategory::ReadColumn, bytes),
    })
}

fn public_schema() -> Schema {
    Schema::new_with_metadata(
        ["v0", "v1"]
            .into_iter()
            .enumerate()
            .map(|(id, name)| {
                Field::new(name, DataType::Int64, false).with_metadata(HashMap::from([(
                    "provider.field-id".into(),
                    (id + 1).to_string(),
                )]))
            })
            .collect::<Vec<_>>(),
        HashMap::from([("provider.schema".into(), "generation-1".into())]),
    )
}

fn singleton() -> PhysicalProperties {
    PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

/// The join fragment, its one runtime filter and the frozen read of its scan.
fn plan() -> (PhysicalPlan, FrozenConnectorRead) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let columns = columns();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FRAGMENT,
            &fixture_sources,
        );
    let scan = columns.clone().map(|field| {
        builder
            .add_value(
                int64(),
                ValueOrigin::ConnectorField {
                    scan_node: SCAN,
                    field,
                },
            )
            .unwrap()
    });
    builder
        .add_scan(
            SCAN,
            NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(Relation::Data(DataRelation {
                    read: ConnectorReadReference {
                        binding: binding(),
                        input_version: ExactInputVersion::try_new([9]).unwrap(),
                        relation: relation_payload(),
                    },

                    selection_digest: [7; 32],
                    schema: columns
                        .iter()
                        .map(|column| RelationField {
                            column: column.clone(),
                            ty: int64(),
                        })
                        .collect(),
                    provided_properties: singleton(),
                })),
                connector_outputs: columns.iter().cloned().zip(scan).collect(),
                residuals: Box::default(),
            },
            Box::from(scan),
        )
        .unwrap();
    let build = builder
        .add_value(
            int64(),
            ValueOrigin::NodeOutput {
                node: VALUES,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let cells = BUILD_KEYS
        .map(|key| {
            let definition = builder.constant(
                VALUES,
                int64(),
                crate::exec::operators::family_fixture::constant_sources::i64(key),
            );
            Box::from([builder
                .unit(VALUES)
                .unwrap()
                .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap()])
        })
        .into_iter()
        .collect();
    builder
        .add_values(VALUES, cells, Box::from([build]))
        .unwrap();
    let probe = builder
        .unit(JOIN)
        .unwrap()
        .add(None, int64(), ExprKind::input(scan[0]))
        .unwrap();
    let build_key = builder
        .unit(JOIN)
        .unwrap()
        .add(None, int64(), ExprKind::input(build))
        .unwrap();
    let probe = builder
        .unit(JOIN)
        .unwrap()
        .root(probe, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let build_key = builder
        .unit(JOIN)
        .unwrap()
        .root(build_key, EvaluationDemand::Value, RootScope::Port(1))
        .unwrap();
    let key = JoinKey {
        left: probe,
        right: build_key,
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    };
    builder
        .add_join(
            JOIN,
            [SCAN, VALUES],
            Box::from([singleton(), singleton()]),
            Box::from(scan),
            Distribution::Singleton,
            NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                distribution: JoinDistribution::Singleton,
                null_extended: Box::default(),
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([key]),
                    residual: None,
                },
            },
        )
        .unwrap();
    builder.attach_runtime_filter(FILTER).unwrap();
    crate::exec::operators::family_fixture::seal_no_call_units(&mut builder);
    assert!(
        builder
            .construction_nodes()
            .filter_map(|(_, node)| node.expressions.as_ref())
            .all(|unit| unit
                .control_flow()
                .regions()
                .values()
                .all(|region| region.guard.is_none()))
    );
    let fragment = builder
        .finish_definition(
            JOIN,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 4,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([7; 16]).unwrap(),
        &fixture_sources,
    );
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(ResultPort {
        fragment: FRAGMENT,
        output: OutputPort {
            node: JOIN,
            columns: Box::from(scan),
        },
        fields: scan
            .iter()
            .zip(["a", "b"])
            .map(|(value, label)| ResultField {
                domain: crate::test_result_domain::result_value_domain(&int64()),
                name: label.into(),
                alias: None,
                value: *value,
                ty: int64(),
            })
            .collect(),
    })
    .unwrap();
    plan.add_runtime_filter(RuntimeFilter {
        id: FILTER,
        domain: RuntimeFilterDomain::Membership {
            ty: int64(),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        producer: RuntimeFilterProducer {
            endpoint: RuntimeFilterEndpoint {
                fragment: FRAGMENT,
                node: JOIN,
                values: Box::from([build]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            target: RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal: 0 },
        },
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: FRAGMENT,
                node: SCAN,
                values: Box::from([scan[0]]),
            },
            apply_point: RuntimeFilterApplyPoint::ScanSource,
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            target: RuntimeFilterConsumerTarget::ScanField,
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1 << 20,
            max_artifact_bytes: 1 << 20,
        },
    })
    .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the runtime-filter join plan validates: {error:?}"));

    let draft = ConnectorReadRelationRecipeDraft::try_new(
        binding(),
        relation_payload(),
        columns
            .iter()
            .map(|column| column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    // The scan's frozen dynamic filter names the filter its consumer reads.
    let scan = FrozenConnectorScan::try_new(
        draft,
        ["v0", "v1"]
            .into_iter()
            .map(|name| StaticScanAssignment::new(Arc::from(name), ConnectorValueType::BigInt))
            .collect(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        vec![StaticScanDynamicFilter::new(FILTER.get(), Arc::from("v0"))],
    )
    .unwrap();
    let source = ConnectorReadStaticFacts::try_new(
        ConnectorReadInputVersion::try_new([9]).unwrap(),
        [7; 32],
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Singleton, vec![]).unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        vec![],
    )
    .unwrap();
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let schema = Arc::new(Schema::new(vec![
        Field::new("v0", DataType::Int64, false),
        Field::new("v1", DataType::Int64, false),
    ]));
    let execution = ConnectorReadExecutionSchema::try_new(
        schema.clone(),
        vec![int64(), int64()].into_boxed_slice(),
        storage.clone(),
    )
    .unwrap();
    let original_source = public_schema();
    let shape = ConnectorSourceSchemaShape::try_new(schema, storage.clone()).unwrap();
    let source_fields = [0_u32, 1]
        .into_iter()
        .map(|ordinal| {
            ConnectorSourceFieldFacts::try_new(
                vec![ordinal].into_boxed_slice(),
                Some((ordinal + 1) as i32),
                None,
                HashMap::from([("provider.field-id".into(), (ordinal + 1).to_string())]),
                &[],
                storage.clone(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let source_schema = ConnectorSourceSchemaFacts::try_new(
        shape,
        std::collections::HashMap::from(original_source.metadata()),
        source_fields,
        storage.clone(),
    )
    .unwrap();
    let public =
        ConnectorReadPublicFacts::try_new_typed(source, None, execution, source_schema, storage)
            .unwrap();
    (plan, FrozenConnectorRead::try_new(scan, public).unwrap())
}

/// Keeps the complete frozen read, private bytes included; the public facts
/// are borrowed unchanged.
struct Port;
impl ConnectorReadProgramCompiler for Port {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        input: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<ConnectorError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
        work.step()?;
        work.finish()?;
        Ok(input.scan().recipe().clone())
    }
}

fn connectors() -> PureConnectorProgramCatalog<ConnectorError> {
    let connector = ConnectorName::parse("alpha").unwrap();
    PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            true,
            false,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            Some(Arc::new(Port)
                as Arc<
                    dyn ConnectorReadProgramCompiler<Error = ConnectorError>,
                >),
            None,
        )],
        &FixtureControl,
    )
    .unwrap()
}

/// Extract the one package and compile it for `dop` drivers with local-compiler.
fn compile(dop: usize) -> Arc<LocalProgram> {
    let (plan, read) = plan();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        // Conservative retained-source invoice and independent projection
        // ceilings for this small fixture only; not a production default.
        admissions.insert(
            id,
            FragmentPackageAdmission {
                source_retained_bytes: 64 * 1024 * 1024,
                property_projection_limits: PropertyProofProjectionLimits {
                    max_request_bytes: 16 * 1024 * 1024,
                    max_coexisting_bytes: 256 * 1024 * 1024,
                    max_projection_work: 16 * 1024 * 1024,
                },
            },
        );
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]),
        &BTreeMap::new(),
        &admissions,
        &FixtureControl,
    )
    .unwrap_or_else(|error| panic!("the runtime-filter package extracts: {error:?}"));
    let package = Arc::new(packages.remove(&FRAGMENT).unwrap());
    let validated = validate_fragment_connectors(package, &connectors(), &FixtureControl).unwrap();
    let functions = crate::test_catalogue::random();
    let options = LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(dop).unwrap(),
        // The result is published by one root sink driver.
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        // Explicit fixture admission; these values are not production defaults.
        constants: novarocks_functions::ConstantValidation::bounded(
            novarocks_functions::ConstantPolicy {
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
            },
        ),
    };
    Arc::new(
        compile_fragment(validated, &functions, options, &FixtureControl)
            .unwrap_or_else(|error| panic!("the runtime-filter fragment compiles: {error}")),
    )
}

/// Everything one run of the compiled join exchanged with its session.
struct JoinRun {
    rows: Vec<(i64, i64)>,
    effects: Vec<(u32, u64, u64)>,
    claims: usize,
    producer: Arc<Producer>,
    session: Arc<FakeSession>,
}

fn run(program: &Arc<LocalProgram>, subscription: &Arc<ControlledSubscription>) -> JoinRun {
    let producer = Arc::<Producer>::default();
    let session = Arc::new(FakeSession {
        subscriptions: BTreeMap::from([(CONSUMER_BINDING, Arc::clone(subscription))]),
        producers: BTreeMap::from([(
            PRODUCER_BINDING,
            Arc::clone(&producer) as execution::SharedRuntimeFilterProducer,
        )]),
        ..FakeSession::default()
    });
    let op = FixtureScanOp::new(input(program), false);
    let events = Arc::new(RecordingEvents::default());
    let output = ResultSinkBuffer::new();
    prepare_scan(
        program,
        &op,
        &output,
        state(Some(Arc::clone(&session))),
        Arc::clone(&events) as Arc<dyn TaskEventSink>,
    )
    .expect("the compiled join prepares")
    .start()
    .join()
    .expect("the compiled join runs");
    let mut rows = rows(&output.take_chunks());
    rows.sort_unstable();
    JoinRun {
        rows,
        effects: events.rows(),
        claims: op.claims(),
        producer,
        session,
    }
}

// The join's build publishes exactly its build keys whether or not the scan
// waited for them, and that set, published to the scan the compiler bound to
// it, drops the scan's unmatched rows without changing the join.
#[test]
fn a_compiled_join_membership_filters_its_compiled_probe_scan() {
    for dop in [1, 2] {
        let program = compile(dop);
        let graph = program.graph();
        let producers = graph
            .nodes()
            .iter()
            .filter_map(|node| match node.kind() {
                ProgramNodeKind::Join {
                    runtime_filters, ..
                } => Some(runtime_filters.len()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(producers, vec![1], "dop {dop}: one join producer site");
        let required = graph
            .requirements()
            .entries()
            .iter()
            .filter_map(|requirement| match requirement {
                BindingRequirement::RuntimeFilter { binding_id } => Some(binding_id.get()),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            required,
            BTreeSet::from([PRODUCER_BINDING, CONSUMER_BINDING])
        );

        let subscription = ControlledSubscription::new();
        let unfiltered = run(&program, &subscription);
        assert!(
            unfiltered.effects.is_empty(),
            "dop {dop}: an unpublished filter evaluates no row"
        );
        let members = unfiltered.producer.values.lock().unwrap().clone();
        subscription.publish(accepting(
            CONSUMER_BINDING,
            &members.iter().copied().collect::<Vec<_>>(),
        ));
        let filtered = run(&program, &subscription);
        // One evaluated effect per chunk the scan read, the empty one included.
        assert_eq!(
            filtered.effects,
            [
                (CONSUMER_BINDING, 3, 1),
                (CONSUMER_BINDING, 0, 0),
                (CONSUMER_BINDING, 2, 1)
            ],
            "dop {dop}"
        );

        for run in [&unfiltered, &filtered] {
            assert_eq!(run.rows, [(8, 80), (20, 200)], "dop {dop}");
            assert_eq!(run.claims, 1, "dop {dop}: one driver owns the scan stream");
            assert_eq!(
                *run.producer.values.lock().unwrap(),
                BTreeSet::from(BUILD_KEYS),
                "dop {dop}: the producer submitted exactly its build keys"
            );
            assert_eq!(
                *run.producer.closed.lock().unwrap(),
                Some(0),
                "dop {dop}: the build completes its partition"
            );
            assert!(run.producer.failed.lock().unwrap().is_empty());

            // Both sites bound the contracts the compiler froze.
            let opened = run.session.opened.lock().unwrap();
            assert_eq!(opened.len(), 1, "dop {dop}");
            let opened = opened[0].contract();
            assert_eq!(opened.binding_id().get(), PRODUCER_BINDING);
            assert_eq!(opened.channel_id().get(), FILTER.get());
            assert_eq!(
                opened.kind(),
                execution::RuntimeFilterProducerKind::Membership
            );
            let subscribed = run.session.subscribed.lock().unwrap();
            assert_eq!(subscribed.len(), 1, "dop {dop}");
            assert_eq!(subscribed[0].binding_id().get(), CONSUMER_BINDING);
            assert_eq!(subscribed[0].channel_id().get(), FILTER.get());
            assert!(matches!(
                subscribed[0].contract(),
                execution::RuntimeFilterExecutionContract::Membership(_)
            ));
        }
    }
}
