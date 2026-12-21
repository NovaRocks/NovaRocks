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

use super::*;
use crate::exec::pipeline::driver_step::DriverTurn;
use crate::runtime::{
    exchange::{ExchangeKey, ExecutionExchangeRegistry, online_unit},
    runtime_state::RuntimeState,
};
use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_local_program::SlotId;
pub(crate) fn summary_layout() -> StaticLayout {
    summary_layout_for(SummaryKind::WriteCounts)
}
pub(crate) fn summary_layout_for(kind: SummaryKind) -> StaticLayout {
    let types = kind
        .fields()
        .iter()
        .map(|field| match field.wire_type() {
            novarocks_result_types::SummaryWireType::Int64 => DataType::Int64,
            novarocks_result_types::SummaryWireType::FixedSizeBinary(width) => {
                DataType::FixedSizeBinary(i32::from(width))
            }
        })
        .collect::<Vec<_>>();
    crate::exec::chunk::typed_fixture::layout(
        Arc::new(arrow::datatypes::Schema::new(
            kind.fields()
                .iter()
                .zip(&types)
                .map(|(field, ty)| arrow::datatypes::Field::new(field.name(), ty.clone(), false))
                .collect::<Vec<_>>(),
        )),
        &(0..types.len())
            .map(|i| SlotId(801 + i as u32))
            .collect::<Vec<_>>(),
        &types
            .into_iter()
            .map(|ty| novarocks_scalar_types::FunctionValueType::new(ty, false))
            .collect::<Vec<_>>(),
    )
}
pub(crate) fn creator(state: &RuntimeState) -> Arc<dyn InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("logical result construction"),
        state.error_state(),
    )
    .unwrap()
}
pub(crate) struct IngressFixture {
    kind: SummaryKind,
    pub(crate) registry: Arc<ExecutionExchangeRegistry>,
    pub(crate) key: ExchangeKey,
    pub(crate) streams: Vec<ExchangeStreamIdentity>,
    pub(crate) layout: StaticLayout,
    pub(crate) schema: ChunkSchemaRef,
    pub(crate) factory: Arc<dyn InputConstructionFactory>,
    offsets: std::sync::Mutex<Vec<u64>>,
    control: crate::exec::operators::compiled_expression::RuntimeKernelControl,
}
impl IngressFixture {
    /// Install the explicit original Task for this operator fixture while
    /// preserving its configured runtime, query options and tracker.
    pub(crate) fn task_state(state: &RuntimeState) -> Arc<RuntimeState> {
        let owner = crate::runtime::task_control::test_support::Owner::new();
        let control = Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
            Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution)),
        ));
        let runtime = state
            .execution_runtime()
            .cloned()
            .map(Arc::new)
            .unwrap_or_else(crate::runtime::execution_runtime::test_execution_runtime);
        Arc::new(RuntimeState::new(
            state.query_options().cloned(),
            state.cache_options().cloned(),
            None,
            Some(UniqueId::new(946801, 946802)),
            state.instance_ordinal(),
            Some(runtime),
            control,
        ))
    }
    pub(crate) fn new(sources: usize, state: &RuntimeState) -> Self {
        Self::new_kind(sources, state, SummaryKind::WriteCounts)
    }
    pub(crate) fn new_kind(sources: usize, state: &RuntimeState, kind: SummaryKind) -> Self {
        let target = state
            .error_state()
            .task_identity()
            .expect("summary ingress fixture requires its original Task");
        let registry = state
            .execution_runtime()
            .expect("summary ingress fixture requires its actual execution runtime")
            .exchange_registry();
        let key = ExchangeKey {
            task: target,
            node_id: match kind {
                SummaryKind::WriteCounts => 31,
                SummaryKind::DeleteVerification => 32,
            },
        };
        let layout = summary_layout_for(kind);
        let factory = creator(state);
        let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
        registry
            .register_expected_chunk_schema(
                key,
                sources,
                (schema.clone()).clone(),
                schema.clone(),
                factory.clone(),
            )
            .unwrap();
        let streams: Vec<_> = (0..sources)
            .map(|i| {
                let source = novarocks_execution_types::TaskIdentity::new(
                    target.query_execution_id(),
                    novarocks_execution_types::StageId::new(99).unwrap(),
                    novarocks_execution_types::TaskId::new(u32::try_from(i + 1).unwrap()).unwrap(),
                    target.worker_process_id(),
                );
                ExchangeStreamIdentity::try_new(
                    novarocks_execution_types::ExchangeSource::new(
                        source,
                        u32::try_from(i).unwrap(),
                    ),
                    target,
                    novarocks_execution_types::FragmentNodeId::new(key.node_id),
                )
                .unwrap()
            })
            .collect();
        registry
            .bind_unit_receiver(
                key,
                streams.clone(),
                state.error_state(),
                novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                    as u64,
                None,
            )
            .unwrap();
        Self {
            kind,
            registry,
            key,
            offsets: std::sync::Mutex::new(vec![0; streams.len()]),
            streams,
            layout,
            schema,
            factory,
            control: crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
                state.error_state(),
            ),
        }
    }
    pub(crate) fn input(&self) -> SourceBoundSummaryInput {
        SourceBoundSummaryInput::new(
            self.kind,
            self.registry
                .get_receiver_pin(self.key, self.streams.len())
                .unwrap(),
            self.streams
                .iter()
                .map(|s| s.source())
                .collect::<Vec<_>>()
                .into(),
            self.layout.clone(),
        )
        .unwrap()
    }
    pub(crate) fn send(
        &self,
        source: usize,
        sequence: u64,
        counts: Option<LogicalChangeCounts>,
        eos: bool,
    ) {
        self.send_value(source, sequence, counts.map(SummaryValue::WriteCounts), eos);
    }
    pub(crate) fn send_value(
        &self,
        source: usize,
        sequence: u64,
        value: Option<SummaryValue>,
        eos: bool,
    ) {
        assert!(value.is_none_or(|value| value.kind() == self.kind));
        let stream = self.streams[source];
        let payload = value
            .map(|c| {
                let recipe =
                    online_unit::prepare_recipe(&self.schema, &[], self.factory.as_ref()).unwrap();
                let chunk = summary_chunk(c, &self.schema, self.factory.as_ref()).unwrap();
                online_unit::encode(&recipe, &chunk, self.factory.as_ref(), &self.control).unwrap()
            })
            .unwrap_or_default();
        use crate::runtime::task::io::exchange_unit::{
            ExchangeDemandEntry, ExchangeUnitReceiverFrame,
        };
        let mut offsets = self.offsets.lock().unwrap();
        let start_offset = offsets[source];
        if value.is_none() {
            assert!(eos, "an empty summary request is an explicit End");
            self.registry
                .register_unit_demand(
                    self.key,
                    ExchangeDemandEntry::test_end(stream, sequence, start_offset),
                )
                .unwrap();
            return;
        }
        let bytes = payload.len() as u64;
        self.registry
            .register_unit_demand(
                self.key,
                ExchangeDemandEntry::test_backlog(stream, sequence, start_offset, bytes),
            )
            .unwrap();
        self.registry
            .receive_unit(
                self.key,
                ExchangeUnitReceiverFrame::test_single_unit(
                    stream,
                    u32::try_from(self.streams.len()).unwrap(),
                    sequence,
                    start_offset,
                    bytes::Bytes::from(payload),
                    eos,
                ),
            )
            .unwrap();
        offsets[source] += bytes;
    }
}
fn declared_output(
    kind: SummaryKind,
    author: novarocks_local_program::StaticSummaryAuthor,
) -> novarocks_local_program::StaticSummaryBranch {
    use novarocks_local_program::*;
    let layout = summary_layout_for(kind);
    let branch = StaticStreamBranch::try_new(
        novarocks_execution_types::ExchangeEdgeId::new(1).unwrap(),
        31,
        DataStreamPartitionType::Unpartitioned,
        vec![],
        layout.slots().to_vec(),
        StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: ProgramOutputRole::Summary(kind),
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain,
            routing: StaticStreamRouting::Ordinary,
        },
    )
    .unwrap();
    StaticSummaryBranch::try_new(kind, author, branch, layout).unwrap()
}
#[test]
fn node_author_declares_one_unit_for_two_probe_groups_and_keeps_fingerprint_wrapping() {
    use novarocks_local_program::{ProgramNodeId, StaticSummaryAuthor};
    let kind = SummaryKind::DeleteVerification;
    let author = StaticSummaryAuthor::Node(ProgramNodeId::new(0));
    let mut assembly =
        SummaryAuthorAssemblyObligation::new(&[declared_output(kind, author)]).unwrap();
    assert!(
        assembly
            .claim(kind, StaticSummaryAuthor::RouterSink)
            .is_err()
    );
    let state = assembly
        .claim(kind, author)
        .unwrap()
        .declare_units(1)
        .unwrap();
    assert!(assembly.claim(kind, author).is_err());
    let states = assembly.seal().unwrap();
    assert!(states.write_counts.is_none());
    let mut unit = state.contributor(0).unwrap();
    // Two independent probe groups contribute through the original author.
    // Its one obligation remains live until both complete their full input.
    unit.accept(SummaryValue::DeleteVerification(
        DeleteVerificationCounts::try_new(3, 2, 1, u128::MAX).unwrap(),
    ))
    .unwrap();
    assert!(state.result().unwrap().is_none());
    unit.accept(SummaryValue::DeleteVerification(
        DeleteVerificationCounts::try_new(4, 3, 2, 2).unwrap(),
    ))
    .unwrap();
    assert!(state.result().unwrap().is_none());
    unit.finish().unwrap();
    assert_eq!(
        state.result().unwrap(),
        Some(SummaryValue::DeleteVerification(
            DeleteVerificationCounts::try_new(7, 5, 3, 1).unwrap()
        ))
    );
}
#[test]
fn every_declared_author_and_unit_must_be_handed_off_before_source_preparation() {
    use novarocks_local_program::StaticSummaryAuthor;
    for kind in SummaryKind::ALL {
        let output = declared_output(kind, StaticSummaryAuthor::RouterSink);
        assert!(
            SummaryAuthorAssemblyObligation::new(std::slice::from_ref(&output))
                .unwrap()
                .seal()
                .is_err()
        );
        let mut assembly = SummaryAuthorAssemblyObligation::new(&[output]).unwrap();
        let state = assembly
            .claim(kind, StaticSummaryAuthor::RouterSink)
            .unwrap()
            .declare_units(2)
            .unwrap();
        assembly.seal().unwrap();
        let _one = state.contributor(0).unwrap();
        assert!(
            SummarySourceOperatorFactory::new(state, summary_layout_for(kind))
                .unwrap()
                .create(1, 0)
                .prepare()
                .is_err(),
            "an unclaimed unit cannot leave a running Source waiting forever"
        );
    }
}
#[test]
fn summary_drain_waits_for_last_contributor_and_publishes_once() {
    let runtime = RuntimeState::default();
    let state = TaskSummaryState::new(SummaryKind::WriteCounts, 1).unwrap();
    let mut contributor = state.contributor(0).unwrap();
    let mut source = SummarySourceOperatorFactory::new(state, summary_layout())
        .unwrap()
        .create(1, 0);
    source.set_construction_factory(creator(&runtime));
    source.prepare().unwrap();
    let Some(SourceDrain::Wait { fact, .. }) = source.source_drain().unwrap() else {
        panic!("the contributor is still live");
    };
    assert!(!fact.is_ready());
    contributor.finish().unwrap();
    assert!(fact.is_ready());
    assert!(matches!(
        source.source_drain().unwrap(),
        Some(SourceDrain::Ready)
    ));
    let control = runtime.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions).with_source_drain(true);
    let output = source.drive(&mut ctx).unwrap();
    assert_eq!(output.output.unwrap().len(), 1);
    assert!(matches!(output.next, NextStep::Finished));
    assert!(matches!(
        source.source_drain().unwrap(),
        Some(SourceDrain::Finished)
    ));
    assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
}

#[test]
fn verification_zero_input_emits_one_exact_raw_fingerprint_row_and_missing_unit_refuses() {
    let kind = SummaryKind::DeleteVerification;
    let state = TaskSummaryState::new(kind, 1).unwrap();
    state.contributor(0).unwrap().finish().unwrap();
    let runtime = RuntimeState::default();
    let mut source = SummarySourceOperatorFactory::new(state, summary_layout_for(kind))
        .unwrap()
        .create(1, 0);
    source.set_construction_factory(creator(&runtime));
    source.prepare().unwrap();
    let output = source.drive_for_test(&runtime).unwrap().output.unwrap();
    assert_eq!(output.len(), 1);
    for column in &output.columns()[..3] {
        assert_eq!(
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
    }
    assert_eq!(
        output.columns()[3]
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap()
            .value(0),
        &[0; 16]
    );
    assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
    let missing = TaskSummaryState::new(kind, 1).unwrap();
    drop(missing.contributor(0).unwrap());
    let error = missing.result().unwrap_err();
    assert!(error.to_string().contains("delete-verification"));
}
#[test]
fn per_kind_coverage_refuses_duplicate_foreign_and_missing_sources_independently() {
    for kind in SummaryKind::ALL {
        let runtime = IngressFixture::task_state(&RuntimeState::default());
        let fixture = IngressFixture::new_kind(3, &runtime, kind);
        let sources = fixture.streams[..2]
            .iter()
            .map(|stream| stream.source())
            .collect::<Vec<_>>();
        let expected = SummarySourceIndex::new(kind, &sources, fixture.factory.as_ref()).unwrap();
        let mut coverage = SummaryCoverage::new(expected).unwrap();
        coverage
            .accept(SourceBoundSummary {
                source: sources[0],
                value: SummaryValue::zero(kind),
            })
            .unwrap();
        assert!(
            coverage
                .accept(SourceBoundSummary {
                    source: sources[0],
                    value: SummaryValue::zero(kind)
                })
                .is_err()
        );
        assert!(
            coverage
                .accept(SourceBoundSummary {
                    source: fixture.streams[2].source(),
                    value: SummaryValue::zero(kind)
                })
                .is_err()
        );
        assert!(
            coverage
                .finish()
                .unwrap_err()
                .to_string()
                .contains(&kind.to_string())
        );
        coverage
            .accept(SourceBoundSummary {
                source: sources[1],
                value: SummaryValue::zero(kind),
            })
            .unwrap();
        assert_eq!(coverage.finish().unwrap(), SummaryValue::zero(kind));
    }
}
#[test]
fn summary_wire_negative_fields_and_each_verification_overflow_are_typed_refusals() {
    let runtime = RuntimeState::default();
    let factory = creator(&runtime);
    for kind in SummaryKind::ALL {
        let schema = factory
            .create_compiled_chunk_schema(&summary_layout_for(kind))
            .unwrap();
        let zero = summary_chunk(SummaryValue::zero(kind), &schema, factory.as_ref()).unwrap();
        for ordinal in 0..3 {
            let mut columns = zero.columns().to_vec();
            columns[ordinal] = Arc::new(Int64Array::from(vec![-1]));
            let corrupt = Chunk::try_new_with_columns(schema.clone(), columns).unwrap();
            assert!(
                decode_summary_value(kind, &corrupt, &schema)
                    .unwrap_err()
                    .to_string()
                    .contains(&kind.to_string())
            );
        }
    }
    for ordinal in 0..3 {
        let mut large = [0; 3];
        large[ordinal] = i64::MAX as u64;
        let mut delta = [0; 3];
        delta[ordinal] = 1;
        let state = TaskSummaryState::new(SummaryKind::DeleteVerification, 2).unwrap();
        let mut first = state.contributor(0).unwrap();
        let mut second = state.contributor(1).unwrap();
        first
            .accept(SummaryValue::DeleteVerification(
                DeleteVerificationCounts::try_new(large[0], large[1], large[2], 0).unwrap(),
            ))
            .unwrap();
        second
            .accept(SummaryValue::DeleteVerification(
                DeleteVerificationCounts::try_new(delta[0], delta[1], delta[2], 0).unwrap(),
            ))
            .unwrap();
        first.finish().unwrap();
        assert!(
            second
                .finish()
                .unwrap_err()
                .to_string()
                .contains("delete-verification")
        );
        assert!(state.result().is_err());
    }
}
#[test]
fn verification_author_unit_patterns_reduce_two_original_sources_without_using_pipeline_width() {
    use novarocks_local_program::{ProgramNodeId, StaticSummaryAuthor};
    for per_driver in [false, true] {
        let runtime = IngressFixture::task_state(&RuntimeState::default());
        let ingress = IngressFixture::new_kind(2, &runtime, SummaryKind::DeleteVerification);
        let mut input = ingress.input();
        input.prepare(ingress.factory.as_ref()).unwrap();
        let mut coverage = SummaryCoverage::new(input.sources().unwrap()).unwrap();
        for source_ordinal in 0..2 {
            let kind = SummaryKind::DeleteVerification;
            let author = StaticSummaryAuthor::Node(ProgramNodeId::new(0));
            let mut assembly =
                SummaryAuthorAssemblyObligation::new(&[declared_output(kind, author)]).unwrap();
            // This test author's three input groups may share one unit or
            // each own a unit. Neither case reads a pipeline profile.
            let units = if per_driver { 3 } else { 1 };
            let state = assembly
                .claim(kind, author)
                .unwrap()
                .declare_units(units)
                .unwrap();
            assembly.seal().unwrap();
            let mut contributors = (0..units)
                .map(|ordinal| state.contributor(ordinal).unwrap())
                .collect::<Vec<_>>();
            let mut source = SummarySourceOperatorFactory::new(state, summary_layout_for(kind))
                .unwrap()
                .create(1, 0);
            source.set_construction_factory(creator(&runtime));
            source.prepare().unwrap();
            for group in 0..3 {
                let unit = if per_driver { group } else { 0 };
                contributors[unit]
                    .accept(SummaryValue::DeleteVerification(
                        DeleteVerificationCounts::try_new(2, 1, 1, source_ordinal as u128 + 1)
                            .unwrap(),
                    ))
                    .unwrap();
                if per_driver {
                    contributors[unit].finish().unwrap();
                }
                if group != 2 {
                    assert!(
                        source.drive_for_test(&runtime).unwrap().output.is_none(),
                        "a partial set of group EOS cannot publish"
                    );
                }
            }
            if !per_driver {
                contributors[0].finish().unwrap();
            }
            let output = source.drive_for_test(&runtime).unwrap().output.unwrap();
            let value = decode_summary_value(kind, &output, &output.chunk_schema_ref()).unwrap();
            ingress.send_value(source_ordinal, 1, Some(value), true);
            assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
        }
        let errors = runtime.error_state();
        let mut work = DriverTurn::new(std::num::NonZeroU64::new(128).unwrap());
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        for _ in 0..2 {
            work.begin_turn().unwrap();
            let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
            let SummaryRead::Summary(summary) = input.poll(&mut ctx).unwrap() else {
                panic!("one row per original source")
            };
            input.accept_received(summary, &mut coverage, &ctx).unwrap();
        }
        work.begin_turn().unwrap();
        assert!(matches!(
            input
                .poll(&mut DriverStep::new(&errors, &mut work, &mut conversions))
                .unwrap(),
            SummaryRead::End
        ));
        assert_eq!(
            coverage.finish().unwrap(),
            SummaryValue::DeleteVerification(
                DeleteVerificationCounts::try_new(12, 6, 6, 9).unwrap()
            )
        );
    }
}
#[test]
fn verification_author_abandoned_unit_never_publishes_for_either_unit_pattern() {
    use novarocks_local_program::{ProgramNodeId, StaticSummaryAuthor};
    for units in [1, 3] {
        let kind = SummaryKind::DeleteVerification;
        let author = StaticSummaryAuthor::Node(ProgramNodeId::new(0));
        let mut assembly =
            SummaryAuthorAssemblyObligation::new(&[declared_output(kind, author)]).unwrap();
        let state = assembly
            .claim(kind, author)
            .unwrap()
            .declare_units(units)
            .unwrap();
        assembly.seal().unwrap();
        let mut contributors = (0..units)
            .map(|ordinal| state.contributor(ordinal).unwrap())
            .collect::<Vec<_>>();
        let runtime = RuntimeState::default();
        let mut source = SummarySourceOperatorFactory::new(state, summary_layout_for(kind))
            .unwrap()
            .create(1, 0);
        source.set_construction_factory(creator(&runtime));
        source.prepare().unwrap();
        let abandoned = contributors.pop().unwrap();
        for unit in &mut contributors {
            unit.finish().unwrap();
        }
        drop(abandoned);
        assert!(
            source
                .drive_for_test(&runtime)
                .unwrap_err()
                .to_string()
                .contains("delete-verification")
        );
    }
}
#[test]
fn logical_change_summary_reduces_actual_contributors_once_and_zero_is_a_real_row() {
    for empty in [true, false] {
        let state = TaskSummaryState::new(SummaryKind::WriteCounts, 3).unwrap();
        let mut contributors = (0..3)
            .map(|i| state.contributor(i).unwrap())
            .collect::<Vec<_>>();
        assert!(state.contributor(0).is_err());
        assert!(state.result().unwrap().is_none());
        if !empty {
            for c in &mut contributors {
                c.accept(SummaryValue::WriteCounts(
                    LogicalChangeCounts::try_new(2, 3, 4).unwrap(),
                ))
                .unwrap();
            }
        }
        contributors[2].finish().unwrap();
        contributors[0].finish().unwrap();
        assert!(state.result().unwrap().is_none());
        contributors[1].finish().unwrap();
        assert!(contributors[1].finish().is_err());
        let runtime = RuntimeState::default();
        let mut source = SummarySourceOperatorFactory::new(state.clone(), summary_layout())
            .unwrap()
            .create(1, 0);
        source.set_construction_factory(creator(&runtime));
        source.prepare().unwrap();
        let output = source.drive_for_test(&runtime).unwrap().output.unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(
            output.columns()[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            if empty { 0 } else { 6 }
        );
        assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
        assert!(
            SummarySourceOperatorFactory::new(state, summary_layout())
                .unwrap()
                .create(1, 0)
                .prepare()
                .is_err()
        );
    }
}
#[test]
fn logical_change_summary_missing_contributor_and_cross_driver_overflow_refuse_output() {
    let state = TaskSummaryState::new(SummaryKind::WriteCounts, 1).unwrap();
    drop(state.contributor(0).unwrap());
    assert!(state.result().is_err());
    let state = TaskSummaryState::new(SummaryKind::WriteCounts, 2).unwrap();
    let mut first = state.contributor(0).unwrap();
    let mut second = state.contributor(1).unwrap();
    first
        .accept(SummaryValue::WriteCounts(
            LogicalChangeCounts::try_new(i64::MAX as u64, 0, 0).unwrap(),
        ))
        .unwrap();
    second
        .accept(SummaryValue::WriteCounts(LogicalChangeCounts::DELETE))
        .unwrap();
    first.finish().unwrap();
    assert!(second.finish().is_err());
    assert!(state.result().is_err());
}
#[test]
fn logical_change_summary_wait_outlives_transport_deadline_and_real_data_end_complete() {
    let owner = crate::runtime::task::io::exchange::test_support::Fixture::with_runtime(
        crate::exec::operators::exchange_source::test_support::runtime_with_transport_timeout(
            std::time::Duration::from_millis(10),
        ),
    );
    let runtime = owner.state(UniqueId::new(946801, 946802));
    let fixture = IngressFixture::new(1, &runtime);
    let mut input = fixture.input();
    input.prepare(fixture.factory.as_ref()).unwrap();
    let mut coverage = SummaryCoverage::new(input.sources().unwrap()).unwrap();
    let errors = runtime.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
    let SummaryRead::Pending(before) = input.poll(&mut ctx).unwrap() else {
        panic!("summary input must actually wait")
    };
    assert!(before.deadline.is_none());
    assert!(!input.ready());
    assert!(
        coverage.finish().is_err(),
        "idle input cannot invent a zero summary"
    );
    std::thread::sleep(
        owner
            .runtime
            .exchange_flow_limits()
            .transport_timeout()
            .saturating_mul(20),
    );
    assert!(
        !input.ready(),
        "elapsed time cannot make an empty summary receiver ready"
    );
    let SummaryRead::Pending(after) = input.poll(&mut ctx).unwrap() else {
        panic!("summary input must still wait")
    };
    assert!(after.deadline.is_none());
    assert!(Arc::ptr_eq(&before.observable, &after.observable));
    assert_eq!(after.observable.generation(), before.observed_generation);
    assert!(runtime.error().is_none());
    fixture.send(
        0,
        1,
        Some(LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
        false,
    );
    assert!(after.observable.generation() > after.observed_generation);
    assert!(input.ready());
    let SummaryRead::Summary(summary) = input.poll(&mut ctx).unwrap() else {
        panic!("actual summary DATA")
    };
    assert_eq!(summary.summary.source, fixture.streams[0].source());
    input.accept_received(summary, &mut coverage, &ctx).unwrap();
    assert_eq!(
        match coverage.finish().unwrap() {
            SummaryValue::WriteCounts(counts) => counts.affected_rows(),
            _ => panic!("wrong kind"),
        },
        9
    );
    let SummaryRead::Pending(before_end) = input.poll(&mut ctx).unwrap() else {
        panic!("summary DATA is not End")
    };
    assert!(before_end.deadline.is_none());
    assert!(!input.ready());
    fixture.send(0, 2, None, true);
    assert!(before_end.observable.generation() > before_end.observed_generation);
    assert!(input.ready());
    assert!(matches!(input.poll(&mut ctx).unwrap(), SummaryRead::End));
    assert!(runtime.error().is_none());
    assert!(
        fixture
            .registry
            .stream_close_facts(fixture.key, &fixture.streams)
            .unwrap()
            .iter()
            .all(|fact| matches!(
                fact.disposition,
                novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
            ))
    );
}

#[test]
fn logical_change_summary_pending_input_preserves_original_task_failure() {
    let runtime = IngressFixture::task_state(&RuntimeState::default());
    let fixture = IngressFixture::new(1, &runtime);
    let mut input = fixture.input();
    input.prepare(fixture.factory.as_ref()).unwrap();
    let errors = runtime.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
    let SummaryRead::Pending(wait) = input.poll(&mut ctx).unwrap() else {
        panic!("summary must be pending")
    };
    assert!(wait.deadline.is_none());
    let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new(
            "original Task failure while waiting for a logical summary",
        ),
    ));
    errors.set_error(original.clone());
    let failure = match input.poll(&mut ctx) {
        Err(error) => error,
        Ok(_) => panic!("Task failure must terminate the summary input wait"),
    };
    assert!(failure.same_occurrence(&original));
    assert!(runtime.error().unwrap().same_occurrence(&original));
}

#[test]
fn logical_change_summary_sources_are_receiver_bound_and_end_is_not_a_summary_row() {
    let runtime = IngressFixture::task_state(&RuntimeState::default());
    let fixture = IngressFixture::new(2, &runtime);
    let mut input = fixture.input();
    input.prepare(fixture.factory.as_ref()).unwrap();
    let mut coverage = SummaryCoverage::new(input.sources().unwrap()).unwrap();
    let errors = runtime.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
    fixture.send(
        1,
        1,
        Some(LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
        true,
    );
    let SummaryRead::Summary(summary) = input.poll(&mut ctx).unwrap() else {
        panic!("actual sourced DATA")
    };
    input.accept_received(summary, &mut coverage, &ctx).unwrap();
    assert!(coverage.finish().is_err());
    assert!(matches!(
        input.poll(&mut ctx).unwrap(),
        SummaryRead::Pending(_)
    ));
    fixture.send(0, 1, Some(LogicalChangeCounts::ZERO), false);
    let SummaryRead::Summary(summary) = input.poll(&mut ctx).unwrap() else {
        panic!("zero sourced DATA")
    };
    input.accept_received(summary, &mut coverage, &ctx).unwrap();
    assert_eq!(
        match coverage.finish().unwrap() {
            SummaryValue::WriteCounts(counts) => counts.affected_rows(),
            _ => panic!("wrong kind"),
        },
        9
    );
    assert!(
        matches!(input.poll(&mut ctx).unwrap(), SummaryRead::Pending(_)),
        "summary coverage alone is not EOS"
    );
    fixture.send(0, 2, None, true);
    assert!(matches!(input.poll(&mut ctx).unwrap(), SummaryRead::End));
    assert!(
        fixture
            .registry
            .stream_close_facts(fixture.key, &fixture.streams)
            .unwrap()
            .iter()
            .all(|f| matches!(
                f.disposition,
                novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
            ))
    );
}
#[test]
fn logical_change_summary_exact_coverage_rejects_duplicate_foreign_missing_and_overflow() {
    let runtime = IngressFixture::task_state(&RuntimeState::default());
    let fixture = IngressFixture::new(3, &runtime);
    let expected: Arc<[_]> = fixture.streams[..2]
        .iter()
        .map(|s| s.source())
        .collect::<Vec<_>>()
        .into();
    let mut coverage = SummaryCoverage::new(
        SummarySourceIndex::new(
            SummaryKind::WriteCounts,
            &expected,
            fixture.factory.as_ref(),
        )
        .unwrap(),
    )
    .unwrap();
    coverage
        .accept(SourceBoundSummary {
            source: fixture.streams[0].source(),
            value: SummaryValue::WriteCounts(
                LogicalChangeCounts::try_new(i64::MAX as u64, 0, 0).unwrap(),
            ),
        })
        .unwrap();
    assert!(
        coverage
            .accept(SourceBoundSummary {
                source: fixture.streams[0].source(),
                value: SummaryValue::WriteCounts(LogicalChangeCounts::ZERO)
            })
            .is_err()
    );
    assert!(
        coverage
            .accept(SourceBoundSummary {
                source: fixture.streams[2].source(),
                value: SummaryValue::WriteCounts(LogicalChangeCounts::ZERO)
            })
            .is_err()
    );
    assert!(
        coverage
            .accept(SourceBoundSummary {
                source: fixture.streams[1].source(),
                value: SummaryValue::WriteCounts(LogicalChangeCounts::DELETE)
            })
            .is_err()
    );
    assert!(coverage.finish().is_err());
}
#[test]
fn logical_change_summary_source_index_accepts_unordered_identity_sets_and_rejects_duplicates() {
    let runtime = IngressFixture::task_state(&RuntimeState::default());
    let fixture = IngressFixture::new(64, &runtime);
    let mut sources = fixture
        .streams
        .iter()
        .map(|s| s.source())
        .collect::<Vec<_>>();
    sources.reverse();

    let index =
        SummarySourceIndex::new(SummaryKind::WriteCounts, &sources, fixture.factory.as_ref())
            .unwrap();
    for source in &sources {
        assert!(index.ordinal(source).is_some());
    }
    let mut coverage = SummaryCoverage::new(index.clone()).unwrap();
    for source in &sources {
        coverage
            .accept(SourceBoundSummary {
                source: *source,
                value: SummaryValue::WriteCounts(LogicalChangeCounts::INSERT),
            })
            .unwrap();
    }
    assert_eq!(
        match coverage.finish().unwrap() {
            SummaryValue::WriteCounts(counts) => counts.affected_rows(),
            _ => panic!("wrong kind"),
        },
        64
    );
    sources.push(sources[0]);
    assert!(
        SummarySourceIndex::new(SummaryKind::WriteCounts, &sources, fixture.factory.as_ref())
            .is_err()
    );
    drop(coverage);
    drop(index);
}
