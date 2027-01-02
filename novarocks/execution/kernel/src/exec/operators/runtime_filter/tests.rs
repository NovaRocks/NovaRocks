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

//! Membership consumers apply their one complete set from the first batch
//! after its publication. These tests observe the consumer state directly: the
//! batch boundary, the state drivers share and what settles a binding are not
//! visible in a scan's result rows.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, Int32Array};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorScalarValue;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::{ProgramNodeKind, SlotId};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
};

use super::*;
use crate::exec::chunk::ChunkSchema;
use crate::runtime::task::ExecutionFailureCause;
use crate::runtime_filter::{
    LiveTerminal, LogicalVersion, RuntimeFilterArtifactQueryError, RuntimeFilterBindingId,
    RuntimeFilterChannelId, RuntimeFilterConsumerContract, RuntimeFilterContractViolationKind,
    RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics, RuntimeFilterSnapshot,
    UnavailableReason,
};

struct NoControl;
impl PureCompileControl for NoControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

struct CompiledFixture {
    consumers: Arc<CompiledRuntimeFilterConsumers>,
    input_schema: arrow::datatypes::SchemaRef,
}

/// LocalCompiler authors the typed Values and the identity Project, whose
/// one root is the filter key over the Values rows.
fn compiled_consumers(
    error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
) -> CompiledFixture {
    compiled_same_input(error, 1)
}

fn compiled_same_input(
    error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    count: u32,
) -> CompiledFixture {
    use crate::exec::pipeline::builder::{compile_family_fixture, family_package_with_sink};
    use novarocks_physical_plan::{
        ConstantPoolId, ConstantPools, ConstantReference, FragmentId, FragmentSink, NodeId,
        ValueOrigin,
    };
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(19),
            &fixture_sources,
        );
    let source = NodeId::new(18);
    let project = NodeId::new(19);
    let declared = FunctionValueType::new(DataType::Int32, false);
    // Physical Int64 literals have an exact Int64 carrier. Preserve the
    // original Int32 input through its checked immutable backing instead.
    let pool_id = ConstantPoolId::new(0);
    let pool = novarocks_functions::ConstantPool::try_new(
        Arc::new(declared.try_to_field("rf_key").unwrap()),
        declared.clone(),
        Int32Array::from(vec![1]).to_data(),
        crate::exec::expr::test_support::constant_policy(),
        CompilePhase::Validate,
        &NoControl,
    )
    .unwrap();
    let cell = builder
        .unit(source)
        .unwrap()
        .add(
            None,
            declared.clone(),
            ExprKind::Constant(ConstantReference {
                pool: pool_id,
                ordinal: 0,
            }),
        )
        .unwrap();
    let cell = builder
        .unit(source)
        .unwrap()
        .root(cell, EvaluationDemand::Value, RootScope::AllPorts)
        .unwrap();
    let input = builder
        .add_value(
            declared.clone(),
            ValueOrigin::NodeOutput {
                node: source,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_values(source, Box::from([Box::from([cell])]), Box::from([input]))
        .unwrap();
    let mut constants = ConstantPools::empty();
    constants.insert(pool_id, pool).unwrap();
    let expression = builder
        .unit(project)
        .unwrap()
        .add(None, declared.clone(), ExprKind::input(input))
        .unwrap();
    let root = builder
        .unit(project)
        .unwrap()
        .root(expression, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let rf_value = builder
        .add_value(
            declared.clone(),
            ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project,
            source,
            Box::from([(root, rf_value)]),
            Box::from([rf_value]),
        )
        .unwrap();
    let package = family_package_with_sink(builder, project, constants, 1, FragmentSink::Result);
    let base = compile_family_fixture(Arc::clone(&package), 1);
    let graph = base.graph();
    let node = graph.root();
    let ProgramNodeKind::Project { input, exprs, .. } = graph.nodes()[node.index()].kind() else {
        panic!("the fixture root is its Project")
    };
    let key = exprs[0];
    let input_schema = Arc::clone(graph.nodes()[input.index()].output_layout().schema());
    CompiledFixture {
        consumers: Arc::new(
            CompiledRuntimeFilterConsumers::try_new(
                "Scan",
                base,
                node,
                (1..=count)
                    .map(|id| (key, membership_contract(id)))
                    .collect(),
                error,
            )
            .expect("actual compiled consumers"),
        ),
        input_schema,
    }
}

fn actual_evaluation_factory(
    state: &RuntimeState,
) -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("runtime filter evaluation construction"),
        state.error_state(),
    )
    .unwrap()
}

/// An Int32 membership artifact accepting `accepted`, and NULL as declared.
struct Int32Membership {
    accepted: Vec<i32>,
    accepts_null: bool,
}

impl execution::RuntimeFilterArtifactQuery for Int32Membership {
    fn data_type(&self) -> &DataType {
        &DataType::Int32
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(self.accepts_null)
    }

    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(!self.accepted.is_empty())
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
}

impl execution::MembershipBatchQuery for Int32Membership {
    fn probe(
        &self,
        values: execution::MembershipValuesRef<'_>,
        hits: &mut [u64],
        _control: Option<&dyn execution::KernelEvaluationControl>,
    ) -> Result<(), execution::RuntimeFilterControlledQueryError> {
        let execution::MembershipValuesRef::Int32(keys) = values else {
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

fn snapshot(binding_id: u32, version: u64, query: Int32Membership) -> Arc<RuntimeFilterSnapshot> {
    Arc::new(RuntimeFilterSnapshot::new(
        RuntimeFilterBindingId::new(binding_id),
        LogicalVersion::new(version),
        [0; 32],
        execution::RuntimeFilterQuery::Membership(Arc::new(query)),
    ))
}

/// The complete set of `binding_id` accepting exactly `value`.
fn accepting(binding_id: u32, value: i32) -> Arc<RuntimeFilterSnapshot> {
    snapshot(
        binding_id,
        1,
        Int32Membership {
            accepted: vec![value],
            accepts_null: false,
        },
    )
}

/// What a channel answers its next poll with.
#[derive(Default)]
struct Channel {
    snapshot: Option<Arc<RuntimeFilterSnapshot>>,
    terminal: Option<LiveTerminal>,
    version_without_set: Option<LogicalVersion>,
}

#[derive(Default)]
struct Subscription {
    channel: Mutex<Channel>,
    polls: AtomicUsize,
}

impl Subscription {
    fn set(&self, channel: Channel) {
        *self.channel.lock().unwrap() = channel;
    }

    fn publish(&self, snapshot: Arc<RuntimeFilterSnapshot>) {
        self.set(Channel {
            snapshot: Some(snapshot),
            terminal: Some(LiveTerminal::Completed),
            ..Channel::default()
        });
    }

    fn polls(&self) -> usize {
        self.polls.load(Ordering::SeqCst)
    }
}

impl execution::RuntimeFilterSubscription for Subscription {
    fn snapshot(&self) -> Option<Arc<RuntimeFilterSnapshot>> {
        self.channel.lock().unwrap().snapshot.clone()
    }

    fn poll_after(&self, observed: Option<LogicalVersion>) -> execution::LivePollOutcome {
        assert!(observed.is_none(), "a settled set is not polled again");
        self.polls.fetch_add(1, Ordering::SeqCst);
        let channel = self.channel.lock().unwrap();
        match &channel.snapshot {
            Some(snapshot) => execution::LivePollOutcome::Updated {
                snapshot: Arc::clone(snapshot),
                terminal: channel.terminal,
            },
            None => execution::LivePollOutcome::Idle {
                latest_version: channel.version_without_set,
                terminal: channel.terminal,
            },
        }
    }
}

/// Binds the subscriptions it has and has no route for any other binding.
struct SubscriptionSession {
    subscriptions: BTreeMap<u32, Arc<Subscription>>,
    calls: Arc<AtomicUsize>,
}

impl execution::RuntimeFilterSession for SubscriptionSession {
    fn open_producer(
        &self,
        _: execution::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterProducer>,
        execution::RuntimeFilterContractViolation,
    > {
        Err(execution::RuntimeFilterContractViolation::new(
            RuntimeFilterContractViolationKind::UnauthorizedBinding,
            "consumer-only test session",
        ))
    }

    fn subscribe(
        &self,
        request: execution::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterSubscription>,
        execution::RuntimeFilterContractViolation,
    > {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let binding_id = request.contract().binding_id().get();
        match self.subscriptions.get(&binding_id).cloned() {
            Some(subscription) => Ok(execution::RuntimeFilterBindOutcome::Bound(subscription)),
            None => Ok(execution::RuntimeFilterBindOutcome::Unavailable(
                UnavailableReason::ResourceLimit,
            )),
        }
    }
}

/// A runtime state over `subscriptions`, and how often it was subscribed.
fn subscribing_state(
    subscriptions: &[(u32, &Arc<Subscription>)],
) -> (RuntimeState, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let session: execution::RuntimeFilterSessionRef = Arc::new(SubscriptionSession {
        subscriptions: subscriptions
            .iter()
            .map(|(binding_id, subscription)| (*binding_id, Arc::clone(subscription)))
            .collect(),
        calls: Arc::clone(&calls),
    });
    let state = RuntimeState::default().with_runtime_filter_session(Some(session));
    (state, calls)
}

fn membership_contract(binding_id: u32) -> RuntimeFilterConsumerContract {
    let schema = RuntimeFilterMembershipSchema::new(
        &DataType::Int32,
        RuntimeFilterNullSemantics::NeverMatches,
    )
    .expect("membership schema");
    RuntimeFilterConsumerContract::new(
        RuntimeFilterBindingId::new(binding_id),
        RuntimeFilterChannelId::new(binding_id),
        RuntimeFilterExecutionContract::Membership(schema),
    )
}

/// One consumer set over bindings 1 to `count`, the binding at position `n`
/// keyed by input column `n`.
fn consumer_state(count: u32) -> RuntimeFilterConsumerState {
    RuntimeFilterConsumerState::from_contracts(
        "Scan",
        (1..=count).map(membership_contract).collect(),
        |_, _| Ok(()),
    )
    .expect("membership consumer state")
}

/// A bound consumer set of one binding.
fn single_consumer() -> (RuntimeFilterConsumerState, Arc<Subscription>) {
    let subscription = Arc::<Subscription>::default();
    let consumers = consumer_state(1);
    consumers
        .bind(&subscribing_state(&[(1, &subscription)]).0)
        .expect("bind");
    (consumers, subscription)
}

/// These tests supply an already declared Arrow key per binding. This is not
/// an expression evaluator. Compiled key execution is exercised below.
struct ColumnKeys;
impl RuntimeFilterKeyProvider for ColumnKeys {
    fn prepare_input(&mut self, chunk: Chunk) -> ExecutionResult<Chunk> {
        Ok(chunk)
    }
    fn evaluate_key(&mut self, binding: usize, input: &Chunk) -> ExecutionResult<ArrayRef> {
        Ok(Arc::clone(&input.columns()[binding]))
    }
}

/// A chunk that no binding may evaluate a key over.
struct NoKeys;
impl RuntimeFilterKeyProvider for NoKeys {
    fn prepare_input(&mut self, _: Chunk) -> ExecutionResult<Chunk> {
        panic!("an inactive binding cannot prepare a key")
    }
    fn evaluate_key(&mut self, _: usize, _: &Chunk) -> ExecutionResult<ArrayRef> {
        panic!("an inactive binding cannot evaluate a key")
    }
}

/// Nullable Int32 columns.
fn chunk_of(columns: &[&[Option<i32>]]) -> Chunk {
    let fields = (0..columns.len())
        .map(|index| arrow::datatypes::Field::new(format!("v{index}"), DataType::Int32, true))
        .collect::<Vec<_>>();
    let slots = (1..)
        .map(SlotId::new)
        .take(columns.len())
        .collect::<Vec<_>>();
    let schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        &arrow::datatypes::Schema::new(fields),
        &slots,
    )
    .expect("chunk schema");
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema.arrow_schema_ref(),
        columns
            .iter()
            .map(|column| Arc::new(Int32Array::from(column.to_vec())) as ArrayRef)
            .collect(),
    )
    .expect("batch");
    Chunk::new_with_chunk_schema(batch, schema)
}

fn int_chunk(values: &[i32]) -> Chunk {
    chunk_of(&[&values.iter().copied().map(Some).collect::<Vec<_>>()])
}

/// The rows left of `chunk`'s first column, or `None` when none is.
fn apply(
    consumers: &RuntimeFilterConsumerState,
    chunk: Chunk,
) -> ExecutionResult<Option<Vec<Option<i32>>>> {
    let output = consumers.apply_chunk_observed(chunk, &mut ColumnKeys, None)?;
    Ok(output.map(|chunk| {
        chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int32 column")
            .iter()
            .collect()
    }))
}

/// `chunk` passes without a key evaluation and keeps its original columns.
fn assert_passes_unread(consumers: &RuntimeFilterConsumerState, chunk: Chunk) {
    let output = consumers
        .apply_chunk_observed(chunk.clone(), &mut NoKeys, None)
        .expect("apply")
        .expect("pass-through output");
    assert!(Arc::ptr_eq(&output.columns()[0], &chunk.columns()[0]));
}

fn assert_contract_violation(
    error: &ExecutionFailure,
    kind: RuntimeFilterContractViolationKind,
    detail: &str,
) {
    let ExecutionFailureCause::RuntimeFilter(execution::RuntimeFilterFailure::Contract(cause)) =
        error.cause()
    else {
        panic!("expected a runtime-filter contract violation: {error:?}")
    };
    assert_eq!(cause.kind(), kind);
    assert_eq!(cause.detail(), detail);
}

#[test]
fn a_consumer_set_accepts_only_distinct_membership_bindings() {
    let build = |contracts| {
        RuntimeFilterConsumerState::from_contracts("Scan", contracts, |_, _| Ok(())).map(|_| ())
    };
    build(vec![membership_contract(1), membership_contract(2)]).expect("distinct bindings");
    let error = build(vec![membership_contract(1), membership_contract(1)])
        .expect_err("one binding cannot consume twice");
    assert_contract_violation(
        &error,
        RuntimeFilterContractViolationKind::ContractMismatch,
        "duplicate runtime filter consumer binding_id=1",
    );
}

#[test]
fn a_consumer_set_subscribes_once_when_it_first_binds() {
    let (state, calls) = subscribing_state(&[]);
    let consumers = consumer_state(1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Every driver of the set binds the state it shares.
    for driver in [consumers.clone(), consumers] {
        driver.bind(&state).expect("bind");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn consumers_without_a_session_or_a_binding_are_refused() {
    let consumers = consumer_state(1);
    let error = consumers
        .bind(&RuntimeState::default())
        .expect_err("binding needs the Task's session");
    assert_contract_violation(
        &error,
        RuntimeFilterContractViolationKind::MissingSession,
        "runtime filter consumers require an installed execution context",
    );
    let error = apply(&consumers, int_chunk(&[1])).expect_err("an unbound set cannot apply");
    assert_contract_violation(
        &error,
        RuntimeFilterContractViolationKind::ContractMismatch,
        "runtime filter consumers must bind before they apply",
    );
}

#[test]
fn a_set_published_before_the_first_batch_filters_it() {
    let (consumers, subscription) = single_consumer();
    subscription.publish(accepting(1, 2));
    assert_eq!(
        apply(&consumers, int_chunk(&[1, 2, 3])).expect("apply"),
        Some(vec![Some(2)])
    );
}

#[test]
fn a_set_published_between_batches_filters_from_the_next_one() {
    let (consumers, subscription) = single_consumer();
    assert_passes_unread(&consumers, int_chunk(&[1, 2, 3]));
    subscription.publish(accepting(1, 2));
    for _ in 0..2 {
        assert_eq!(
            apply(&consumers, int_chunk(&[1, 2, 3])).expect("apply"),
            Some(vec![Some(2)])
        );
    }
    assert_eq!(subscription.polls(), 2, "the published set settles once");
}

#[test]
fn a_set_published_after_the_last_batch_leaves_every_batch_unread() {
    let (consumers, subscription) = single_consumer();
    for _ in 0..3 {
        assert_passes_unread(&consumers, int_chunk(&[1, 2, 3]));
    }
    subscription.publish(accepting(1, 2));
    assert_eq!(subscription.polls(), 3, "only a batch polls its channel");
}

#[test]
fn drivers_of_one_consumer_share_the_set_one_of_them_settled() {
    let (first, subscription) = single_consumer();
    let second = first.clone();
    assert_passes_unread(&second, int_chunk(&[1, 2, 3]));
    subscription.publish(accepting(1, 2));
    for driver in [&first, &second] {
        assert_eq!(
            apply(driver, int_chunk(&[1, 2, 3])).expect("apply"),
            Some(vec![Some(2)])
        );
    }
    assert_eq!(
        subscription.polls(),
        2,
        "the second driver uses the settled set"
    );
}

#[test]
fn a_published_binding_filters_while_its_sibling_is_pending() {
    let first = Arc::<Subscription>::default();
    let second = Arc::<Subscription>::default();
    let consumers = consumer_state(2);
    consumers
        .bind(&subscribing_state(&[(1, &first), (2, &second)]).0)
        .expect("bind");
    let input = || {
        chunk_of(&[
            &[Some(1), Some(1), Some(2)],
            &[Some(10), Some(20), Some(20)],
        ])
    };
    second.publish(accepting(2, 20));
    assert_eq!(
        apply(&consumers, input()).expect("apply"),
        Some(vec![Some(1), Some(2)])
    );
    first.publish(accepting(1, 2));
    assert_eq!(
        apply(&consumers, input()).expect("apply"),
        Some(vec![Some(2)])
    );
    assert_eq!((first.polls(), second.polls()), (2, 1));
}

#[test]
fn an_empty_set_drops_every_row() {
    let (consumers, subscription) = single_consumer();
    subscription.publish(snapshot(
        1,
        1,
        Int32Membership {
            accepted: Vec::new(),
            accepts_null: false,
        },
    ));
    let input = chunk_of(&[&[Some(1), None, Some(3)]]);
    assert_eq!(apply(&consumers, input).expect("apply"), None);
}

#[test]
fn null_rows_follow_the_published_null_semantics() {
    for (accepts_null, expected) in [(false, vec![Some(2)]), (true, vec![None, Some(2), None])] {
        let (consumers, subscription) = single_consumer();
        subscription.publish(snapshot(
            1,
            1,
            Int32Membership {
                accepted: vec![2],
                accepts_null,
            },
        ));
        let input = chunk_of(&[&[None, Some(1), Some(2), None]]);
        assert_eq!(
            apply(&consumers, input).expect("apply"),
            Some(expected),
            "accepts NULL: {accepts_null}"
        );
    }
}

#[test]
fn an_unavailable_subscription_passes_every_batch_unread() {
    let consumers = consumer_state(1);
    consumers.bind(&subscribing_state(&[]).0).expect("bind");
    assert_passes_unread(&consumers, int_chunk(&[1, 2, 3]));
}

#[test]
fn a_channel_that_ends_without_a_usable_set_passes_input_unread() {
    let withdrawn = [
        LiveTerminal::Unavailable(UnavailableReason::ProducerFailed),
        LiveTerminal::Cancelled,
    ];
    let without_set = withdrawn
        .into_iter()
        .chain([LiveTerminal::CompletedWithoutArtifact])
        .map(|terminal| (terminal, None));
    // A withdrawing terminal retains the set it withdraws.
    let with_set = withdrawn
        .into_iter()
        .map(|terminal| (terminal, Some(accepting(1, 2))));
    for (terminal, retained) in without_set.chain(with_set) {
        let (consumers, subscription) = single_consumer();
        subscription.set(Channel {
            snapshot: retained,
            terminal: Some(terminal),
            ..Channel::default()
        });
        for _ in 0..2 {
            assert_passes_unread(&consumers, int_chunk(&[1, 2, 3]));
        }
        assert_eq!(subscription.polls(), 1, "{terminal:?} settles the binding");
    }
}

#[test]
fn a_channel_that_breaks_its_publication_contract_fails_the_batch() {
    let second_version = || {
        snapshot(
            1,
            2,
            Int32Membership {
                accepted: vec![2],
                accepts_null: false,
            },
        )
    };
    let version = LogicalVersion::new(2);
    for (channel, detail) in [
        (
            Channel {
                snapshot: Some(second_version()),
                terminal: Some(LiveTerminal::Completed),
                ..Channel::default()
            },
            format!("runtime-filter binding_id=1 published version {version:?} of a complete set"),
        ),
        (
            Channel {
                snapshot: Some(accepting(1, 2)),
                ..Channel::default()
            },
            "runtime-filter binding_id=1 published a set with terminal None".to_string(),
        ),
        (
            Channel {
                terminal: Some(LiveTerminal::Completed),
                ..Channel::default()
            },
            "runtime-filter binding_id=1 completed without its set".to_string(),
        ),
        (
            Channel {
                version_without_set: Some(version),
                ..Channel::default()
            },
            format!("runtime-filter binding_id=1 reported version {version:?} without its set"),
        ),
    ] {
        let (consumers, subscription) = single_consumer();
        subscription.set(channel);
        let error = apply(&consumers, int_chunk(&[1, 2, 3])).expect_err("a broken channel");
        assert_contract_violation(
            &error,
            RuntimeFilterContractViolationKind::ContractMismatch,
            &detail,
        );
    }
}

#[test]
fn created_keys_preserve_the_original_fragment_failure() {
    let subscription = Arc::<Subscription>::default();
    let (runtime, _) = subscribing_state(&[(1, &subscription)]);
    let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Operational(
        novarocks_functions::KernelDiagnostic::new("runtime-filter fragment failed"),
    ));
    let fixture = compiled_consumers(runtime.error_state());
    let consumers = fixture.consumers;
    consumers.state().bind(&runtime).expect("bind");
    subscription.publish(accepting(1, 2));
    let creation_runtime = RuntimeState::default();
    let factory = actual_evaluation_factory(&creation_runtime);
    let mut keys = consumers.driver_keys();
    keys.bind_construction_factory(factory);
    keys.bind_runtime_state(&creation_runtime);
    runtime.error_state().set_error(original.clone());
    let error = consumers
        .state()
        .apply_chunk_observed(
            compiled_int_chunk(Arc::clone(&fixture.input_schema), &[1, 2, 3]),
            &mut keys,
            None,
        )
        .unwrap_err();
    assert_eq!(error, original);
    assert!(
        error.same_occurrence(&original),
        "the original source occurrence survives the created-key path"
    );
}

pub(super) fn membership_application_fixture(
    state: &RuntimeState,
    values: &[i32],
) -> (
    CompiledRuntimeFilterKeys,
    Chunk,
    Arc<execution::RuntimeFilterSnapshot>,
) {
    let fixture = compiled_consumers(state.error_state());
    let mut keys = fixture.consumers.driver_keys();
    keys.bind_construction_factory(actual_evaluation_factory(state));
    keys.bind_runtime_state(state);
    (
        keys,
        compiled_int_chunk(fixture.input_schema, values),
        accepting(1, 2),
    )
}

fn compiled_int_chunk(schema: arrow::datatypes::SchemaRef, values: &[i32]) -> Chunk {
    let batch = arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(values.to_vec())) as ArrayRef],
    )
    .unwrap();
    crate::exec::chunk::typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    )
}

#[test]
fn scan_open_sees_each_set_of_the_original_direct_input_without_subscribing_again() {
    for order in [[1, 2], [2, 1]] {
        let first = Arc::<Subscription>::default();
        let second = Arc::<Subscription>::default();
        let (state, calls) = subscribing_state(&[(order[0], &first), (order[1], &second)]);
        let scan = compiled_same_input(state.error_state(), 2).consumers;
        scan.state().bind(&state).unwrap();
        let view = scan.scan_filters();
        let inspect = || {
            let mut columns = Vec::new();
            let complete = view.visit(|input, query| {
                columns.push((input, query.has_non_null_matches()?));
                Ok(())
            });
            (complete, columns)
        };
        assert_eq!(inspect(), (false, vec![]));
        first.publish(accepting(order[0], 7));
        assert_eq!(inspect(), (false, vec![(0, true)]));

        // A different scan may use the same local IDs.
        let other = Arc::<Subscription>::default();
        let state2 = subscribing_state(&[(1, &other)]).0;
        let independent = compiled_consumers(state2.error_state()).consumers;
        independent.state().bind(&state2).unwrap();
        assert!(
            !independent
                .scan_filters()
                .visit(|_, _| panic!("unrelated scan"))
        );

        second.publish(accepting(order[1], 9));
        assert_eq!(inspect(), (true, vec![(0, true), (0, true)]));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(first.polls(), 2);
        assert_eq!(second.polls(), 3);
        assert!(state.error().is_none());
    }
}
