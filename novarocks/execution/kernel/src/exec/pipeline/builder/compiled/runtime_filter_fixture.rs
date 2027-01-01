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

//! Checked graph, subscription and Scan support for runtime-filter tests.
//! SQL authors own their expressions. Execution installs the supplied unit at
//! the original Scan and drives its actual consumer once per memory binding.
use crate::exec::chunk::Chunk;
use crate::exec::node::scan::ScanOp;
use crate::exec::operators::scan::StreamScanSourceOperatorFactory;
use crate::exec::pipeline::{
    driver_step::with_test_step,
    operator::{ExitReason, input_construction::try_runtime_input_construction_factory},
    operator_factory::OperatorFactory,
    pipeline::representation_construction_profile,
};
use crate::runtime::{
    execution_runtime::{ExecutionRuntime, component_worker_with_memory, test_memory_manager},
    function_set::SealedExecutionFunctionSet,
    layout_probe::LayoutProbe,
    query_options::QueryOptions,
    runtime_state::RuntimeState,
    task::scan::scripted::{FixtureScanOp, SCAN_NODE},
};
use crate::runtime_filter as execution;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use novarocks_connector_types::ConnectorScalarValue;
use novarocks_expression::CompiledExprSet;
use novarocks_expression_types::RootOrdinal;
use novarocks_local_program::{
    BindingRequirement, BindingRequirements, CompiledProgramFacts, FilterConsumerAtExpr,
    FilterNullSemantics, LocalProgram, LocalProgramGraph, ProgramNode, ProgramNodeId,
    ProgramNodeKind, ProgramRootRef, ProgramUnitId, StaticFilterConsumer, StaticFilterContract,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

pub(super) struct NoControl;
impl PureCompileControl for NoControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

/// Actual units and fragment facts added by one fixture author.
#[derive(Default)]
pub(super) struct Additions {
    pub(super) units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
    pub(super) requirements: Vec<BindingRequirement>,
}

/// Publish the same actual graph with real unit-table and relation facts.
pub(super) fn rebuild(
    program: &LocalProgram,
    nodes: Vec<ProgramNode>,
    additions: Additions,
) -> Result<Arc<LocalProgram>, String> {
    let control = NoControl;
    let graph = program.graph();
    let mut entries = graph.requirements().entries().to_vec();
    entries.extend(additions.requirements);
    let mut units = program.units().to_vec();
    units.extend(additions.units);
    let graph = LocalProgramGraph::try_new_with_outputs(
        nodes,
        graph.root(),
        &units,
        graph.profile(),
        BindingRequirements::try_new(entries).map_err(|error| format!("{error:?}"))?,
        graph.sink().cloned(),
        graph.summaries().to_vec(),
    )
    .map_err(|error| error.to_string())?;
    let calls = program
        .resolved_calls()
        .calls()
        .iter()
        .map(|(site, call)| (*site, call.specialization().clone()))
        .collect();
    let channels = program
        .channels()
        .channels()
        .iter()
        .map(|(site, value)| (*site, value.clone()))
        .collect();
    let operators = program
        .provenance()
        .operators()
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let allowed = operators
        .iter()
        .flat_map(|operator| operator.sources.iter().copied())
        .chain(
            graph
                .nodes()
                .iter()
                .flat_map(|node| node.physical_sources().iter().copied()),
        )
        .collect::<BTreeSet<_>>();
    LocalProgram::try_new(
        graph,
        units,
        calls,
        channels,
        operators,
        &allowed,
        CompiledProgramFacts {
            input_completion: novarocks_local_program::InputCompletion::MayShortCircuit,
            writes: program.write_recipes().clone(),
            exchange_inputs: program.exchange_inputs().clone(),
            scan_inputs: program.scan_inputs().clone(),
            aggregates: program.aggregates().clone(),
        },
        &control,
    )
    .map(Arc::new)
    .map_err(|error| error.to_string())
}

pub(super) fn appended_root(
    program: &LocalProgram,
    added: usize,
    root: novarocks_expression_types::RootOrdinal,
) -> ProgramRootRef {
    ProgramRootRef::new(ProgramUnitId::new(program.units().len() + added), root)
}

#[cfg(test)]
pub(super) struct AuthoredInputRoot {
    pub(super) unit: Arc<novarocks_expression::CompiledExprSet>,
    pub(super) root: novarocks_expression_types::RootOrdinal,
}

/// Author an independent root for a Scan consumer over the original input facts.
#[cfg(test)]
pub(super) fn read_unit_like(program: &LocalProgram, like: ProgramRootRef) -> AuthoredInputRoot {
    use novarocks_expression::{EvaluationEnvironment, ScopeLayouts, compile_expr_set_pure};
    use novarocks_expression_types::{BoundExprSetBuilder, ExprKind, ExprPort};
    use novarocks_scalar_types::{CompileCheckpoints, EvaluationDemand, SemanticParameters};
    let source = program.unit(like.unit).unwrap();
    let root = source.root(like.root).unwrap();
    assert!(matches!(
        source.definitions().node(root.definition).unwrap().kind(),
        novarocks_expression::StaticExprKind::Input
    ));
    let input = source.input(root.use_id).unwrap();
    assert_eq!(input.scope, root.scope);
    let scope = source.scope(input.scope).unwrap();
    let column = scope
        .columns()
        .iter()
        .find(|column| column.ordinal == input.ordinal)
        .unwrap();
    let ports = source
        .scopes()
        .iter()
        .map(|scope| ExprPort {
            values: scope
                .columns()
                .iter()
                .map(|column| (column.value, column.ty.clone()))
                .collect(),
        })
        .collect();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::Validate).unwrap();
    let mut draft = BoundExprSetBuilder::new();
    let definition = draft
        .add(None, column.ty.clone(), ExprKind::input(column.value))
        .unwrap();
    let root = draft
        .root(definition, EvaluationDemand::Value, root.scope)
        .unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    let pools = novarocks_physical_plan::ConstantPools::empty();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let functions = crate::test_catalogue::random();
    let mut work = CompileCheckpoints::try_new(&NoControl, CompilePhase::LowerProgram).unwrap();
    let compiled = compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &pools,
            parameters: &parameters,
        },
        ScopeLayouts {
            ports: source.scopes(),
            all_ports: source.scope(novarocks_expression_types::RootScope::AllPorts),
        },
        super::family_fixture::constant_policy(),
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    AuthoredInputRoot {
        unit: compiled,
        root,
    }
}

pub(super) fn scan_consumer_root(program: &LocalProgram, scan: ProgramNodeId) -> ProgramRootRef {
    let ProgramNodeKind::Scan {
        runtime_filters, ..
    } = program.graph().nodes()[scan.index()].kind()
    else {
        panic!("the fixture consumer belongs to a Scan");
    };
    assert_eq!(runtime_filters.len(), 1);
    runtime_filters[0].expr_id
}

/// `program`'s nodes with the node at `id` replaced by `kind`.
pub(super) fn with_kind(
    program: &LocalProgram,
    id: ProgramNodeId,
    kind: ProgramNodeKind,
) -> Vec<ProgramNode> {
    program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .map(|(index, node)| {
            let kind = if index == id.index() {
                kind.clone()
            } else {
                node.kind().clone()
            };
            ProgramNode::new_local(
                node.local_id(),
                node.physical_sources().to_vec(),
                kind,
                node.output_layout().clone(),
            )
        })
        .collect()
}

pub(super) fn requirement(binding_id: u32) -> BindingRequirement {
    BindingRequirement::RuntimeFilter {
        binding_id: std::num::NonZeroU32::new(binding_id).unwrap(),
    }
}

pub(super) fn membership(
    data_type: &DataType,
    null_semantics: FilterNullSemantics,
) -> StaticFilterContract {
    // These fixtures declare nullable scalar keys before any row is evaluated.
    let declared = FunctionValueType::new(data_type.clone(), true);
    StaticFilterContract::membership(&declared, null_semantics).expect("membership contract")
}

pub(super) fn membership_consumer(binding_id: u32) -> StaticFilterConsumer {
    StaticFilterConsumer::try_new(
        binding_id,
        binding_id,
        membership(&DataType::Int64, FilterNullSemantics::NeverMatches),
    )
    .expect("membership consumer")
}

/// An Int64 membership artifact accepting exactly `accepted`.
pub(super) struct Int64Membership {
    pub(super) accepted: BTreeSet<i64>,
}

impl execution::RuntimeFilterArtifactQuery for Int64Membership {
    fn data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn matches_null(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(false)
    }

    fn has_non_null_matches(&self) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(!self.accepted.is_empty())
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, execution::RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
}
impl crate::runtime_filter::MembershipBatchQuery for Int64Membership {
    fn probe(
        &self,
        values: crate::runtime_filter::MembershipValuesRef<'_>,
        hits: &mut [u64],
        _control: Option<&dyn crate::runtime_filter::KernelEvaluationControl>,
    ) -> Result<(), crate::runtime_filter::RuntimeFilterControlledQueryError> {
        let crate::runtime_filter::MembershipValuesRef::Int64(keys) = values else {
            panic!("unexpected membership carrier")
        };

        for (i, key) in keys.iter().enumerate() {
            if self.accepted.contains(key) {
                hits[i / 64] |= 1 << (i % 64);
            }
        }
        Ok(())
    }
}

/// The complete set `binding_id` publishes when it accepts exactly `values`.
pub(super) fn accepting(binding_id: u32, values: &[i64]) -> Arc<execution::RuntimeFilterSnapshot> {
    Arc::new(execution::RuntimeFilterSnapshot::new(
        execution::RuntimeFilterBindingId::new(binding_id),
        execution::LogicalVersion::FIRST,
        [0; 32],
        crate::runtime_filter::RuntimeFilterQuery::Membership(Arc::new(Int64Membership {
            accepted: values.iter().copied().collect(),
        })),
    ))
}

/// A subscription to one channel whose publication and terminal the test sets.
#[derive(Default)]
pub(super) struct ControlledSubscription {
    published: Mutex<Published>,
}

#[derive(Default)]
struct Published {
    snapshot: Option<Arc<execution::RuntimeFilterSnapshot>>,
    terminal: Option<execution::LiveTerminal>,
}

impl ControlledSubscription {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Publishes the channel's one complete set.
    pub(super) fn publish(&self, snapshot: Arc<execution::RuntimeFilterSnapshot>) {
        *self.published.lock().expect("published lock") = Published {
            snapshot: Some(snapshot),
            terminal: Some(execution::LiveTerminal::Completed),
        };
    }

    /// Ends the channel as `terminal`, retaining what it published.
    #[cfg(test)]
    pub(super) fn terminate(&self, terminal: execution::LiveTerminal) {
        self.published.lock().expect("published lock").terminal = Some(terminal);
    }
}

impl execution::RuntimeFilterSubscription for ControlledSubscription {
    fn snapshot(&self) -> Option<Arc<execution::RuntimeFilterSnapshot>> {
        self.published
            .lock()
            .expect("published lock")
            .snapshot
            .clone()
    }

    fn poll_after(
        &self,
        observed: Option<execution::LogicalVersion>,
    ) -> execution::LivePollOutcome {
        let published = self.published.lock().expect("published lock");
        match &published.snapshot {
            Some(snapshot) if observed < Some(snapshot.logical_version()) => {
                execution::LivePollOutcome::Updated {
                    snapshot: Arc::clone(snapshot),
                    terminal: published.terminal,
                }
            }
            snapshot => execution::LivePollOutcome::Idle {
                latest_version: snapshot.as_ref().map(|value| value.logical_version()),
                terminal: published.terminal,
            },
        }
    }
}

/// A Task runtime-filter session double: controlled subscriptions and
/// recording producers by binding, and every request it was asked.
#[derive(Default)]
pub(super) struct FakeSession {
    pub(super) subscriptions: BTreeMap<u32, Arc<ControlledSubscription>>,
    pub(super) producers: BTreeMap<u32, execution::SharedRuntimeFilterProducer>,
    pub(super) subscribed: Mutex<Vec<execution::RuntimeFilterConsumerContract>>,
    pub(super) opened: Mutex<Vec<execution::RuntimeFilterProducerOpenRequest>>,
    pub(super) installed_producers: BTreeMap<u32, execution::RuntimeFilterProducerContract>,
}

impl FakeSession {
    pub(super) fn consumers(subscriptions: &[(u32, &Arc<ControlledSubscription>)]) -> Arc<Self> {
        Arc::new(Self {
            subscriptions: subscriptions
                .iter()
                .map(|(binding, subscription)| (*binding, Arc::clone(subscription)))
                .collect(),
            ..Self::default()
        })
    }
}

impl execution::RuntimeFilterSession for FakeSession {
    fn open_producer(
        &self,
        request: execution::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterProducer>,
        execution::RuntimeFilterContractViolation,
    > {
        if let Some(installed) = self
            .installed_producers
            .get(&request.contract().binding_id().get())
            && request.contract() != installed
        {
            return Err(execution::RuntimeFilterContractViolation::new(
                execution::RuntimeFilterContractViolationKind::ContractMismatch,
                "producer contract differs from the independently installed complete declaration",
            ));
        }
        let producer = self
            .producers
            .get(&request.contract().binding_id().get())
            .cloned()
            .ok_or_else(|| {
                execution::RuntimeFilterContractViolation::new(
                    execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "fake session has no such producer",
                )
            })?;
        self.opened.lock().expect("opened").push(request);
        Ok(execution::RuntimeFilterBindOutcome::Bound(producer))
    }

    fn subscribe(
        &self,
        request: execution::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterSubscription>,
        execution::RuntimeFilterContractViolation,
    > {
        let subscription = self
            .subscriptions
            .get(&request.contract().binding_id().get())
            .cloned()
            .ok_or_else(|| {
                execution::RuntimeFilterContractViolation::new(
                    execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
                    "fake session has no such subscription",
                )
            })?;
        self.subscribed
            .lock()
            .expect("subscribed")
            .push(request.contract().clone());
        Ok(execution::RuntimeFilterBindOutcome::Bound(subscription))
    }
}

/// A local runtime state bound to `session`.
pub(super) fn state_with_runtime(
    session: Option<Arc<FakeSession>>,
    runtime: Arc<ExecutionRuntime>,
) -> Arc<RuntimeState> {
    Arc::new(
        RuntimeState::for_local_execution(Some(QueryOptions::default()), None, None, Some(runtime))
            .with_runtime_filter_session(
                session.map(|session| session as execution::RuntimeFilterSessionRef),
            ),
    )
}

/// Install one membership consumer on the actual compiled Scan.
/// Return its output and number of source claims, first without query funding
/// and then with a binding validated against this worker.
pub fn run_scan_membership_for_test(
    base: Arc<LocalProgram>,
    scan: ProgramNodeId,
    unit: Arc<CompiledExprSet>,
    actual_root: RootOrdinal,
    batch: RecordBatch,
    members: &[i64],
    functions: Arc<SealedExecutionFunctionSet>,
) -> [(Chunk, usize); 2] {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    let definition = appended_root(&base, 0, actual_root);
    let consumer = membership_consumer(7);
    let ProgramNodeKind::Scan {
        source,
        residuals,
        limit,
        ..
    } = base.graph().nodes()[scan.index()].kind()
    else {
        panic!("actual Scan")
    };
    let program = rebuild(
        &base,
        with_kind(
            &base,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                residuals: residuals.clone(),
                limit: *limit,
                runtime_filters: vec![FilterConsumerAtExpr {
                    expr_id: definition,
                    consumer: consumer.clone(),
                }]
                .into(),
            },
        ),
        Additions {
            requirements: vec![requirement(consumer.binding_id())],
            units: vec![unit],
        },
    )
    .unwrap();

    [false, true].map(|funded| {
        let (runtime, _memory, _pump) =
            component_worker_with_memory(Arc::clone(&functions), test_memory_manager());
        let subscription = ControlledSubscription::new();
        subscription.publish(accepting(7, members));
        let state = state_with_runtime(
            Some(FakeSession::consumers(&[(7, &subscription)])),
            Arc::clone(&runtime),
        );
        let binding = crate::runtime::query_memory::test_query_memory_binding(
            QueryExecutionId::new(QueryId::new(37, 304), AttemptId::new(1).unwrap()).unwrap(),
            state.execution_runtime().unwrap().memory_manager().clone(),
        );
        let task = novarocks_execution_types::TaskIdentity::new(
            binding.execution(),
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        binding
            .validate_task_runtime(task, state.execution_runtime().unwrap())
            .unwrap();
        let state = state
            .as_ref()
            .clone()
            .with_query_memory(funded.then_some(binding));
        let layout = program.graph().nodes()[scan.index()].output_layout();
        let chunk = Chunk::try_new_with_chunk_schema(
            batch.clone(),
            crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
        )
        .unwrap();
        let op = FixtureScanOp::new(vec![chunk], true);
        let consumers =
            crate::exec::operators::runtime_filter::CompiledRuntimeFilterConsumers::try_new(
                "Scan",
                program.clone(),
                scan,
                vec![(
                    scan_consumer_root(&program, scan),
                    super::runtime_filter_consumer_contract(&consumer).unwrap(),
                )],
                state.error_state(),
            )
            .unwrap();
        let factory = StreamScanSourceOperatorFactory::new_compiled(
            SCAN_NODE,
            op.clone() as Arc<dyn ScanOp>,
            Some(Arc::new(consumers)),
        );
        let mut operator = factory.create(1, 0);
        // Direct fixtures install the same creator and tracker as the real
        // pipeline, before running the selected expression.
        let tracker = LayoutProbe::new("runtime filter construction");

        operator.set_construction_factory(
            try_runtime_input_construction_factory(
                representation_construction_profile().unwrap(),
                tracker,
                state.error_state(),
            )
            .unwrap(),
        );
        let (mut host, connector) = crate::exec::pipeline::driver_step::ConnectorTurnControl::new();
        host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
        operator.bind_connector_turn(connector, host.observation());
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();

        let step = with_test_step(&state, |step| operator.drive(step)).unwrap();
        let chunk = step
            .output
            .expect("real published membership delivers one row");
        let claims = op.claims();
        // One row is enough; the endless scan still owns its stream.
        operator.begin_exit(ExitReason::DemandEnded).unwrap();
        futures::executor::block_on(std::future::poll_fn(|cx| operator.poll_exit(cx))).unwrap();
        drop(operator);
        runtime.shutdown_driver_execution().unwrap();
        runtime.shutdown_sink_io().unwrap();
        (chunk, claims)
    })
}

/// The join's producer: the complete membership it submitted, and whether
/// its one partition closed.
#[derive(Default)]
pub(super) struct Producer {
    pub(super) values: Mutex<BTreeSet<i64>>,
    pub(super) closed: Mutex<Option<u32>>,
    pub(super) failed: Mutex<Vec<execution::RuntimeFilterProducerFailure>>,
}

impl execution::RuntimeFilterProducer for Producer {
    fn max_contribution_bytes(&self) -> usize {
        64 * 1024
    }

    fn membership_limits(&self) -> Option<execution::membership::MembershipLimits> {
        Some(execution::membership::MembershipLimits::new(
            0,
            novarocks_execution_types::feedback_domain::MAX_FEEDBACK_DOMAIN_BYTES,
            0,
            |_, _, _, _| None,
        ))
    }

    fn finish_membership(
        &self,
        partition: execution::PartitionId,
        members: execution::membership::MembershipCollector,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        let novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact(domain) =
            members.into_domain()
        else {
            panic!("expected exact membership")
        };
        let novarocks_execution_types::filter_domain::MembershipValues::Int64(values) =
            domain.values()
        else {
            panic!("expected Int64 membership")
        };
        self.values.lock().unwrap().extend(values);
        assert!(
            self.closed
                .lock()
                .unwrap()
                .replace(partition.get())
                .is_none()
        );
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }
    fn submit(
        &self,
        _: execution::PartitionId,
        _: execution::ProducerSequence,
        _: execution::RuntimeFilterContribution,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        panic!("expected a complete partition")
    }
    fn close_partition(
        &self,
        _: execution::PartitionId,
        _: execution::ProducerSequence,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        panic!("expected a complete partition")
    }
    fn fail(
        &self,
        reason: execution::RuntimeFilterProducerFailure,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.failed.lock().expect("failed").push(reason);
        Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop)
    }
}

/// What the probe scan applied and what the three fragments exchanged.
#[cfg(novarocks_dev_controls)]
pub struct PartitionedMembershipRun {
    /// The membership the build driver submitted.
    pub published: BTreeSet<i64>,
    /// Rows entering and leaving the scan filter, one pair per evaluation.
    pub filtered: Vec<(u64, u64)>,
    pub chunks: Vec<Chunk>,
}

#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct RowEffects(Mutex<Vec<(u64, u64)>>);

#[cfg(novarocks_dev_controls)]
impl crate::runtime::task::io::TaskEventSink for RowEffects {
    fn record(&self, event: crate::runtime::task::io::TaskEvent) {
        if let crate::runtime::task::io::TaskEvent::RuntimeFilterRowEffect(effect) = event {
            self.0
                .lock()
                .expect("row effects")
                .push((effect.input_rows(), effect.output_rows()));
        }
    }
}

/// Connect three independently compiled fragments through the real exchange.
/// The loopback passes only the membership collected by the build driver.
#[cfg(novarocks_dev_controls)]
pub fn run_partitioned_membership_for_test(
    build: Arc<LocalProgram>,
    probe: Arc<LocalProgram>,
    join: Arc<LocalProgram>,
    batch: RecordBatch,
    producer_id: u32,
    consumer_id: u32,
    functions: Arc<SealedExecutionFunctionSet>,
) -> PartitionedMembershipRun {
    use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
    use crate::exec::pipeline::{
        binding::{ExchangeBindings, ScanBindings},
        executor::prepare_compiled_program_with_sink_materializer,
    };
    use crate::runtime::task::{
        instance::TaskSinkAssignment, io::exchange::test_support::Fixture,
        sink::MaterializedCompiledSink,
    };
    use novarocks_cluster_types::UniqueId;

    let (runtime, _memory, _pump) =
        crate::runtime::execution_runtime::component_worker_runtime(functions);
    let fixture = Fixture::with_runtime(runtime.clone());
    let join_id = UniqueId::new(1, 1);
    let build_id = UniqueId::new(1, 2);
    let probe_id = UniqueId::new(1, 3);
    let receiver = |p: &LocalProgram| p.graph().stream_branches().next().unwrap().dest_node_id();
    let sources = BTreeMap::from([(receiver(&build), build_id), (receiver(&probe), probe_id)]);
    let join_inputs = fixture.receivers(&join, join_id, |input| {
        vec![sources[&i32::try_from(input.receiver_node).unwrap()]]
    });
    let effects = Arc::<RowEffects>::default();
    let prepare = |program: Arc<LocalProgram>,
                   id: UniqueId,
                   sink,
                   exchanges,
                   scans,
                   session: Option<execution::RuntimeFilterSessionRef>| {
        let state = fixture
            .state(id)
            .as_ref()
            .clone()
            .with_runtime_filter_session(session);
        prepare_compiled_program_with_sink_materializer(
            program,
            |_, authors| {
                authors.seal().unwrap();
                Ok(MaterializedCompiledSink::single(sink))
            },
            exchanges,
            scans,
            Default::default(),
            Some((id.high(), id.low())),
            None,
            1,
            novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY,
            Arc::new(state),
            effects.clone(),
            None,
        )
        .unwrap()
    };
    let send = |program: &Arc<LocalProgram>, id| {
        fixture
            .sink(
                program,
                &TaskSinkAssignment::StreamDestinations {
                    destinations: vec![fixture.destination(join_id, 0, 1)],
                },
                id,
                fixture.transport.clone(),
                None,
                None,
            )
            .unwrap()
    };
    let producer = Arc::<Producer>::default();
    let publisher = Arc::new(FakeSession {
        producers: BTreeMap::from([(
            producer_id,
            producer.clone() as execution::SharedRuntimeFilterProducer,
        )]),
        ..FakeSession::default()
    });
    let output = ResultSinkBuffer::new();
    let result = prepare(
        join,
        join_id,
        Box::new(ResultSinkFactory::new(output.clone())),
        join_inputs,
        ScanBindings::default(),
        Some(publisher),
    )
    .start();
    let build_sink = send(&build, build_id);
    prepare(
        build,
        build_id,
        build_sink,
        ExchangeBindings::default(),
        ScanBindings::default(),
        None,
    )
    .start()
    .join()
    .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while producer.closed.lock().unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "producer has not closed"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let values = producer.values.lock().unwrap().clone();
    let subscription = ControlledSubscription::new();
    subscription.publish(accepting(
        consumer_id,
        &values.iter().copied().collect::<Vec<_>>(),
    ));
    let scan = *probe.scan_inputs().keys().next().unwrap();
    let layout = probe.graph().nodes()[scan.index()].output_layout();
    let input = Chunk::try_new_with_chunk_schema(
        batch,
        crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    let mut scans = ScanBindings::default();
    scans.insert(SCAN_NODE, FixtureScanOp::new(vec![input], false));
    let probe_sink = send(&probe, probe_id);
    let subscriber = FakeSession::consumers(&[(consumer_id, &subscription)]);
    prepare(
        probe,
        probe_id,
        probe_sink,
        ExchangeBindings::default(),
        scans,
        Some(subscriber),
    )
    .start()
    .join()
    .unwrap();
    result.join().unwrap();
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    let filtered = effects.0.lock().expect("row effects").clone();
    PartitionedMembershipRun {
        published: values,
        filtered,
        chunks: output.take_chunks(),
    }
}
