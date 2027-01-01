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

//! Compiled runtime filters: the installed contracts and join build-key
//! producers. Scan consumers are covered in `compiled/tests/runtime_filter.rs`.
//!
//! These fixtures retain their compiled graph and append units with exact
//! input declarations for runtime-filter roots. The Task's runtime-filter
//! session is a test double that records what the operators ask of it.

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use arrow::datatypes::DataType;
use novarocks_local_program::{
    FilterConsumerAtExpr, FilterNullOrder, FilterNullSemantics, FilterOrderKey,
    FilterProducerAtExpr, FilterSortDirection, LocalProgram, ProgramNodeId, ProgramNodeKind,
    StaticFilterConsumer, StaticFilterContract, StaticFilterProducer,
};
use novarocks_physical_plan::{JoinKind, JoinSide};
use novarocks_scalar_types::FunctionValueType;

use super::aggregate_fixture::result_sink;
use super::family_fixture::int64_rows;
use super::join_tests::{
    Family, LEFT_ROWS, Overflow, RIGHT_ROWS, Rows, SINGLE, SINGLE_FINST, Spec, compile, oracle,
    overflow_plan, packages, single_plan, sorted,
};
use crate::exec::operators::ResultSinkBuffer;
use crate::exec::pipeline::binding::ExchangeBindings;
use crate::exec::pipeline::executor::prepare_compiled_program_pipeline_execution;
use crate::exec::pipeline::operator::ExitReason;
use crate::exec::pipeline::operator_exit::test_support::{ExitProbe, exit_now};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::ExecutionResult;
use crate::runtime::task::io::NoopTaskEventSink;
use crate::runtime_filter as execution;
use novarocks_local_program::SlotId;

use super::runtime_filter_fixture::*;

// Canonical vector for an ascending nullable INT64 key with NULLs first.
// Validate it before testing shape admission, so digest corruption cannot
// replace the specific unsupported-shape refusal the caller intends to pin.
fn ordered_int64_contract() -> StaticFilterContract {
    use execution::contribution::{
        RuntimeOrderContract, RuntimeOrderKey, RuntimeOrderNullOrder, RuntimeOrderSortDirection,
    };
    const COMPARATOR: [u8; 32] = [
        158, 44, 110, 71, 60, 4, 201, 17, 60, 183, 191, 230, 197, 165, 217, 97, 252, 8, 107, 193,
        30, 11, 64, 71, 100, 226, 118, 121, 250, 188, 138, 254,
    ];
    const ORDER: [u8; 32] = [
        96, 52, 127, 179, 84, 179, 212, 155, 42, 163, 147, 170, 172, 113, 186, 152, 247, 217, 123,
        253, 151, 126, 100, 10, 137, 217, 226, 211, 239, 1, 50, 184,
    ];
    let declared = FunctionValueType::new(DataType::Int64, true);
    RuntimeOrderContract::from_fragment_contract(
        [RuntimeOrderKey::with_value_type(
            declared.clone(),
            RuntimeOrderSortDirection::Ascending,
            RuntimeOrderNullOrder::First,
        )],
        COMPARATOR,
        ORDER,
    )
    .expect("the shape fixture carries the independently frozen canonical order");
    StaticFilterContract::Ordered {
        keys: novarocks_local_program::FilterOrderKeys::from_legacy(Arc::from([FilterOrderKey {
            value_type: declared,
            direction: FilterSortDirection::Ascending,
            null_order: FilterNullOrder::First,
        }])),
        comparator_digest: COMPARATOR,
        contract_digest: ORDER,
    }
}

// Independent installed declaration: this author precedes the LocalProgram
// projection and never derives expected types from an operator's request.
fn declared_membership_contract(
    declared: FunctionValueType,
    semantics: execution::RuntimeFilterNullSemantics,
) -> execution::RuntimeFilterExecutionContract {
    let canonical = novarocks_local_program::FilterMembershipSchema::try_new(
        declared.data_type(),
        semantics.canonical(),
    )
    .unwrap();
    execution::RuntimeFilterExecutionContract::Membership(
        execution::RuntimeFilterMembershipSchema::from_canonical_value_type(canonical, declared)
            .expect("independent complete membership declaration"),
    )
}

#[test]
fn checked_filter_contracts_keep_complete_installed_types_and_owned_canonical_storage() {
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use execution::contribution::{
        RuntimeOrderContract, RuntimeOrderKey, RuntimeOrderNullOrder, RuntimeOrderSortDirection,
    };
    use novarocks_local_program::{FilterMembershipSchema, FilterMembershipSchemaError};

    // UUID and physical fixed binary share the same artifact bytes. The
    // declared domain and root NULL guarantee survive static adoption and thaw.
    for nullable in [false, true] {
        let declared = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            nullable,
            novarocks_scalar_types::ValueLogicalType::Uuid,
        )
        .unwrap();
        let source = crate::exec::chunk::typed_fixture::columns(
            &["key"],
            &[SlotId::new(1)],
            std::slice::from_ref(&declared),
            vec![Arc::new(
                arrow::array::FixedSizeBinaryArray::try_from_iter([[0u8; 16]].into_iter()).unwrap(),
            )],
            1,
        );
        let tracker = crate::runtime::layout_probe::LayoutProbe::new("frozen RF canonical owner");
        let state = RuntimeState::default();
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            state.error_state(),
        )
        .unwrap();
        let factory_weak = Arc::downgrade(&factory);
        let owner = factory
            .begin_typed_construction(source.chunk_schema())
            .unwrap();
        let canonical =
            FilterMembershipSchema::try_new_with_storage_observed::<FilterMembershipSchemaError>(
                declared.data_type(),
                FilterNullSemantics::NeverMatches,
                owner.storage_lifetime(),
                |layout| {
                    owner.request(layout).expect("actual canonical creator");
                    Ok(())
                },
                |units| {
                    owner
                        .observe(
                            0,
                            &[],
                            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                                units,
                            },
                        )
                        .expect("original canonical construction control");
                    Ok(())
                },
            )
            .unwrap();
        let original_backing = canonical.canonical_bytes().as_ptr();
        // The neutral static owner adopts the original admitted artifact and
        // independent complete domain. No execution tree or runtime request
        // authors these facts; the real runtime projection is checked below.
        let frozen = StaticFilterConsumer::try_new(
            7,
            7,
            StaticFilterContract::membership_from_canonical(canonical.clone(), declared.clone())
                .unwrap(),
        )
        .unwrap();
        let installed = execution::RuntimeFilterConsumerContract::new(
            execution::RuntimeFilterBindingId::new(7),
            execution::RuntimeFilterChannelId::new(7),
            execution::RuntimeFilterExecutionContract::Membership(
                execution::RuntimeFilterMembershipSchema::from_canonical_value_type(
                    canonical,
                    declared.clone(),
                )
                .unwrap(),
            ),
        );
        let StaticFilterContract::Membership {
            canonical,
            value_type,
        } = frozen.contract()
        else {
            panic!("the frozen membership keeps its two original authors");
        };
        assert_eq!(value_type, &declared);
        assert_eq!(canonical.canonical_bytes().as_ptr(), original_backing);
        let runtime = super::runtime_filter_consumer_contract(&frozen).unwrap();
        assert_eq!(runtime, installed, "the installed contract remains exact");
        let execution::RuntimeFilterExecutionContract::Membership(schema) = runtime.contract()
        else {
            unreachable!()
        };
        assert_eq!(schema.value_type(), Some(&declared));
        assert_eq!(schema.canonical_bytes().as_ptr(), original_backing);
        assert_ne!(
            runtime.contract(),
            &declared_membership_contract(
                FunctionValueType::new(DataType::FixedSizeBinary(16), nullable),
                execution::RuntimeFilterNullSemantics::NeverMatches,
            ),
            "physical artifact equality cannot erase UUID",
        );
        drop((installed, frozen, owner, source, factory, state, declared));
        assert!(factory_weak.upgrade().is_none());
        let retained = tracker.current();
        assert!(
            retained > 0,
            "the remaining runtime contract owns its canonical backing"
        );
        let last = runtime.clone();
        assert_eq!(
            tracker.current(),
            retained,
            "contract cloning shares the original backing"
        );
        drop(runtime);
        assert_eq!(tracker.current(), retained);
        let execution::RuntimeFilterExecutionContract::Membership(schema) = last.contract() else {
            unreachable!()
        };
        assert_eq!(schema.canonical_bytes().as_ptr(), original_backing);
        drop(last);
        assert_eq!(
            tracker.current(),
            0,
            "the final canonical holder releases its finite owner"
        );
    }

    // Fixed canonical order vector: one ascending Int64 key, NULLs first. The
    // existing strict ordered constructor verifies these bytes and digests.
    const COMPARATOR: [u8; 32] = [
        158, 44, 110, 71, 60, 4, 201, 17, 60, 183, 191, 230, 197, 165, 217, 97, 252, 8, 107, 193,
        30, 11, 64, 71, 100, 226, 118, 121, 250, 188, 138, 254,
    ];
    const ORDER: [u8; 32] = [
        96, 52, 127, 179, 84, 179, 212, 155, 42, 163, 147, 170, 172, 113, 186, 152, 247, 217, 123,
        253, 151, 126, 100, 10, 137, 217, 226, 211, 239, 1, 50, 184,
    ];
    for nullable in [false, true] {
        let declared = FunctionValueType::new(DataType::Int64, nullable);
        let order = RuntimeOrderContract::from_fragment_contract(
            [RuntimeOrderKey::with_value_type(
                declared.clone(),
                RuntimeOrderSortDirection::Ascending,
                RuntimeOrderNullOrder::First,
            )],
            COMPARATOR,
            ORDER,
        )
        .unwrap();
        let keys = novarocks_local_program::FilterOrderKeys::try_single_observed::<
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
        >(
            FilterOrderKey {
                value_type: declared.clone(),
                direction: FilterSortDirection::Ascending,
                null_order: FilterNullOrder::First,
            },
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
        )
        .unwrap();
        let frozen = StaticFilterConsumer::try_new(
            12,
            12,
            StaticFilterContract::Ordered {
                keys,
                comparator_digest: COMPARATOR,
                contract_digest: ORDER,
            },
        )
        .unwrap();
        let installed = execution::RuntimeFilterConsumerContract::new(
            execution::RuntimeFilterBindingId::new(12),
            execution::RuntimeFilterChannelId::new(12),
            execution::RuntimeFilterExecutionContract::Ordered(Arc::new(order).into()),
        );
        let StaticFilterContract::Ordered { keys, .. } = frozen.contract() else {
            panic!("the frozen ordered key keeps its full declaration");
        };
        assert_eq!(keys[0].value_type, declared);
        let runtime = super::runtime_filter_consumer_contract(&frozen).unwrap();
        assert_eq!(runtime, installed);
        let execution::RuntimeFilterExecutionContract::Ordered(order) = runtime.contract() else {
            unreachable!()
        };
        assert_eq!(order.keys()[0].value_type(), Some(&declared));
        assert_eq!(order.comparator_digest(), COMPARATOR);
        assert_eq!(order.digest(), ORDER);
    }
}

fn membership_producer(
    binding_id: u32,
    null_semantics: FilterNullSemantics,
) -> StaticFilterProducer {
    StaticFilterProducer::try_new(
        binding_id,
        binding_id,
        membership(&DataType::Int64, null_semantics),
    )
    .expect("membership producer")
}

/// What a producer was asked to do, in order.
#[derive(Debug, Eq, PartialEq)]
enum ProducerEvent {
    Membership {
        partition: u32,
        digest: [u8; 32],
        domain: novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain,
    },

    Submit {
        partition: u32,
        sequence: u64,
        contribution: execution::RuntimeFilterContribution,
    },
    Close {
        partition: u32,
        sequence: u64,
    },
    Fail(execution::RuntimeFilterProducerFailure),
}

#[derive(Default)]
struct RecordingProducer {
    events: Mutex<Vec<ProducerEvent>>,
}

impl execution::RuntimeFilterProducer for RecordingProducer {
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
        self.events.lock().unwrap().push(ProducerEvent::Membership {
            partition: partition.get(),
            digest: members.schema().digest(),
            domain: members.into_domain(),
        });
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }

    fn max_contribution_bytes(&self) -> usize {
        1 << 20
    }

    fn submit(
        &self,
        partition: execution::PartitionId,
        sequence: execution::ProducerSequence,
        contribution: execution::RuntimeFilterContribution,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Submit {
                partition: partition.get(),
                sequence: sequence.get(),
                contribution,
            });
        Ok(execution::RuntimeFilterSubmitOutcome::Applied)
    }

    fn close_partition(
        &self,
        partition: execution::PartitionId,
        sequence: execution::ProducerSequence,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Close {
                partition: partition.get(),
                sequence: sequence.get(),
            });
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }

    fn fail(
        &self,
        reason: execution::RuntimeFilterProducerFailure,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.events
            .lock()
            .expect("producer events")
            .push(ProducerEvent::Fail(reason));
        Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop)
    }
}

impl FakeSession {
    fn producers(producers: &[(u32, &Arc<RecordingProducer>)]) -> Arc<Self> {
        Arc::new(Self {
            producers: producers
                .iter()
                .map(|(binding, producer)| {
                    (
                        *binding,
                        Arc::clone(producer) as execution::SharedRuntimeFilterProducer,
                    )
                })
                .collect(),
            ..Self::default()
        })
    }
}
// ---------------------------------------------------------------------------
// Hash join producers.

fn hash_spec(null_safe: bool) -> Spec {
    Spec {
        family: Family::Hash {
            build_side: JoinSide::Right,
            null_safe,
        },
        ..Spec::hash(JoinKind::Inner, false)
    }
}

fn join_node(program: &LocalProgram) -> ProgramNodeId {
    let index = program
        .graph()
        .nodes()
        .iter()
        .position(|node| matches!(node.kind(), ProgramNodeKind::Join { .. }))
        .expect("one compiled hash join");
    ProgramNodeId::new(index)
}

/// `program` whose hash join produces `producers`, each over the build key
/// at its ordinal.
fn join_with_producers(
    program: &LocalProgram,
    producers: Vec<(usize, StaticFilterProducer)>,
) -> Result<Arc<LocalProgram>, String> {
    let join = join_node(program);
    let mut kind = program.graph().nodes()[join.index()].kind().clone();
    let ProgramNodeKind::Join {
        condition,
        runtime_filters,
        ..
    } = &mut kind
    else {
        unreachable!()
    };
    let mut requirements = Vec::new();
    for (key_ordinal, producer) in producers {
        requirements.push(requirement(producer.binding_id()));
        runtime_filters.push(FilterProducerAtExpr {
            expr_id: condition.keys()[key_ordinal].build,
            key_ordinal,
            producer,
        });
    }
    rebuild(
        program,
        with_kind(program, join, kind),
        Additions {
            requirements,
            ..Additions::default()
        },
    )
}

fn single_join(null_safe: bool) -> Arc<LocalProgram> {
    let mut packages = packages(&single_plan(hash_spec(null_safe), &LEFT_ROWS, &RIGHT_ROWS));
    compile(packages.remove(&SINGLE).unwrap(), 1, true)
}

fn run_join(program: &Arc<LocalProgram>, session: Arc<FakeSession>) -> ExecutionResult<Rows> {
    let output = ResultSinkBuffer::new();
    let sink: Box<dyn OperatorFactory> = result_sink(program, SINGLE_FINST, &output);
    let runtime = state_with_runtime(
        Some(session),
        crate::runtime::execution_runtime::test_execution_runtime(),
    );
    let runtime = Arc::new(Arc::unwrap_or_clone(runtime).with_test_query_memory());
    prepare_compiled_program_pipeline_execution(
        Arc::clone(program),
        sink,
        ExchangeBindings::default(),
        Some((SINGLE_FINST.high(), SINGLE_FINST.low())),
        1,
        runtime,
        Arc::new(NoopTaskEventSink),
    )?
    .start()
    .join()?;
    Ok(sorted(int64_rows(&output.take_chunks())))
}

/// The union of every membership contribution `events` submitted, and the
/// partition and sequence it closed with.
pub(crate) type PublishedMembership = (BTreeSet<i64>, bool, Option<(u32, u64)>);

fn published_membership(events: &[ProducerEvent], digest: [u8; 32]) -> PublishedMembership {
    let mut values = BTreeSet::new();
    let mut contains_null = false;
    let mut close = None;
    for (ordinal, event) in events.iter().enumerate() {
        match event {
            ProducerEvent::Submit {
                partition,
                sequence,
                contribution,
            } => {
                assert_eq!(*partition, 0, "the one build driver is partition 0");
                assert_eq!(*sequence, u64::try_from(ordinal).unwrap());
                assert_eq!(contribution.contract_digest(), digest);
                let decoded = execution::contribution::decode_contribution(
                    contribution.canonical_bytes(),
                    &contribution.contract_digest(),
                    execution::contribution::ContributionCodecExpectation::membership(
                        &DataType::Int64,
                        digest,
                    ),
                    usize::MAX,
                )
                .expect("a canonical membership contribution");
                let execution::contribution::RuntimeFilterContribution::Membership(domain) =
                    decoded
                else {
                    panic!("a membership producer submits membership: {decoded:?}");
                };
                let novarocks_execution_types::filter_domain::MembershipValues::Int64(submitted) =
                    domain.values()
                else {
                    panic!("an Int64 key submits Int64 values");
                };
                values.extend(submitted.iter().copied());
                contains_null |= domain.contains_null();
            }
            ProducerEvent::Close {
                partition,
                sequence,
            } => {
                assert!(close.is_none(), "the partition closes once");
                close = Some((*partition, *sequence));
            }
            ProducerEvent::Membership { .. } => panic!("content demand uses contribution frames"),
            ProducerEvent::Fail(reason) => panic!("a completed build fails nothing: {reason:?}"),
        }
    }
    (values, contains_null, close)
}

pub(crate) fn observe_int64_membership_producer(
    binding: u32,
    digest: [u8; 32],
) -> (
    execution::RuntimeFilterSessionRef,
    impl Fn() -> PublishedMembership,
) {
    let observed = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(binding, &observed)]);
    let report = move || published_membership(&observed.events.lock().unwrap(), digest);
    (session, report)
}

// Ordinary equality never includes NULL. Null-safe equality preserves it.
#[test]
fn a_compiled_hash_join_publishes_the_exact_membership_of_its_build_keys() {
    let build_keys = RIGHT_ROWS
        .iter()
        .filter_map(|(key, _)| *key)
        .collect::<BTreeSet<_>>();
    for (null_safe, null_semantics) in [
        (false, FilterNullSemantics::NeverMatches),
        (true, FilterNullSemantics::NullSafeEqual),
    ] {
        let base = single_join(null_safe);
        let producer = membership_producer(11, null_semantics);
        let StaticFilterContract::Membership { canonical, .. } = producer.contract().clone() else {
            unreachable!()
        };
        let program = join_with_producers(&base, vec![(0, producer)])
            .expect("the join producer program builds");
        let recording = Arc::new(RecordingProducer::default());
        let installed = execution::RuntimeFilterProducerContract::membership(
            execution::RuntimeFilterBindingId::new(11),
            execution::RuntimeFilterChannelId::new(11),
            declared_membership_contract(
                FunctionValueType::new(DataType::Int64, true),
                execution::RuntimeFilterNullSemantics::from_canonical(null_semantics),
            ),
        )
        .unwrap();
        let session = Arc::new(FakeSession {
            producers: BTreeMap::from([(
                11,
                Arc::clone(&recording) as execution::SharedRuntimeFilterProducer,
            )]),
            installed_producers: BTreeMap::from([(11, installed)]),
            ..FakeSession::default()
        });
        let rows = run_join(&program, Arc::clone(&session))
            .unwrap_or_else(|error| panic!("null-safe {null_safe}: the join runs: {error}"));
        assert_eq!(
            rows,
            oracle(hash_spec(null_safe), &LEFT_ROWS, &RIGHT_ROWS),
            "null-safe {null_safe}: a producer does not change the join"
        );
        let events = std::mem::take(&mut *recording.events.lock().unwrap());
        let [
            ProducerEvent::Membership {
                partition: 0,
                digest,
                domain:
                    novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact(
                        domain,
                    ),
            },
        ] = events.as_slice()
        else {
            panic!("expected one exact partition at EOF: {events:?}")
        };
        assert_eq!(*digest, canonical.digest());
        assert_eq!(
            domain.values(),
            &novarocks_execution_types::filter_domain::MembershipValues::Int64(build_keys.clone())
        );
        assert_eq!(domain.contains_null(), null_safe);
        let opened = session.opened.lock().unwrap();
        assert_eq!(opened.len(), 1, "null-safe {null_safe}");
        assert_eq!(
            opened[0].local_partition_count(),
            1,
            "the one build driver is the producers' only partition"
        );
        assert_eq!(opened[0].contract().binding_id().get(), 11);
        assert_eq!(
            opened[0].contract().kind(),
            execution::RuntimeFilterProducerKind::Membership
        );
    }
}

#[test]
fn compiled_semijoin_installs_the_required_scope_build_presence_site() {
    use execution::contribution::{
        ContributionCodecExpectation, RuntimeFilterContribution, decode_contribution,
    };
    use novarocks_execution_types::{
        filter_domain::MembershipValues, filter_domain::ValueDomainDelta,
    };

    let spec = Spec::hash(JoinKind::LeftSemi, false);
    let contract = StaticFilterContract::membership(
        &FunctionValueType::new(DataType::Boolean, false),
        FilterNullSemantics::NullSafeEqual,
    )
    .unwrap();
    let producer = StaticFilterProducer::try_new(11, 17, contract)
        .and_then(StaticFilterProducer::with_exact_true_build_input)
        .unwrap();
    for right in [&RIGHT_ROWS[..0], &RIGHT_ROWS[..]] {
        let mut packages = packages(&single_plan(spec, &LEFT_ROWS, right));
        let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
        let join = join_node(&base);
        let mut kind = base.graph().nodes()[join.index()].kind().clone();
        let ProgramNodeKind::Join {
            runtime_filter_build_presence,
            ..
        } = &mut kind
        else {
            unreachable!()
        };
        *runtime_filter_build_presence = Some(producer.clone());
        let program = rebuild(
            &base,
            with_kind(&base, join, kind),
            Additions {
                requirements: vec![requirement(11)],
                ..Additions::default()
            },
        )
        .unwrap();
        let recording = Arc::new(RecordingProducer::default());
        let session = FakeSession::producers(&[(11, &recording)]);
        assert_eq!(
            run_join(&program, Arc::clone(&session)).unwrap(),
            oracle(spec, &LEFT_ROWS, right)
        );
        let opened = session.opened.lock().unwrap();
        let [request] = opened.as_slice() else {
            panic!("the one required producer must open exactly once");
        };
        assert_eq!(request.contract().binding_id().get(), 11);
        assert_eq!(request.contract().channel_id().get(), 17);
        let events = recording.events.lock().unwrap();
        match (right.is_empty(), events.as_slice()) {
            (
                true,
                [
                    ProducerEvent::Close {
                        partition: 0,
                        sequence: 0,
                    },
                ],
            ) => {}
            (
                false,
                [
                    ProducerEvent::Submit {
                        partition: 0,
                        sequence: 0,
                        contribution,
                    },
                    ProducerEvent::Close {
                        partition: 0,
                        sequence: 1,
                    },
                ],
            ) => {
                let digest = contribution.contract_digest();
                assert_eq!(
                    decode_contribution(
                        contribution.canonical_bytes(),
                        &digest,
                        ContributionCodecExpectation::membership(&DataType::Boolean, digest),
                        1024,
                    )
                    .unwrap(),
                    RuntimeFilterContribution::membership(ValueDomainDelta::new(
                        MembershipValues::boolean([true]),
                        false
                    )),
                );
            }
            _ => panic!("unexpected required scope events: {events:?}"),
        }
    }
}

// A build key row error fails the producer instead of closing it: no
// contribution and no close is ever published for the failed build.
#[test]
fn a_failed_compiled_build_fails_its_runtime_filter_producer() {
    let mut packages = packages(&overflow_plan(Overflow::BuildKey));
    let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let program = join_with_producers(
        &base,
        vec![(
            0,
            membership_producer(11, FilterNullSemantics::NeverMatches),
        )],
    )
    .expect("the overflowing join producer program builds");
    let recording = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(11, &recording)]);
    let error = run_join(&program, session).expect_err("the overflowing build fails");
    assert!(error.to_string().contains("Arithmetic overflow"), "{error}");
    assert_eq!(
        *recording.events.lock().unwrap(),
        vec![ProducerEvent::Fail(
            execution::RuntimeFilterProducerFailure::ExecutionFailed
        )]
    );
}

#[test]
fn compiled_hash_join_producer_shapes_outside_m1_are_refused_by_name() {
    let base = single_join(false);
    let recording = Arc::new(RecordingProducer::default());

    // The producer's NULL semantics must be the ones its key equality fixes.
    let program = join_with_producers(
        &base,
        vec![(
            0,
            membership_producer(11, FilterNullSemantics::NullSafeEqual),
        )],
    )
    .unwrap();
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("a mismatched producer is refused")
        .to_string();
    assert!(
        message.contains("membership schema does not match build key ordinal 0"),
        "{message}"
    );

    let program = join_with_producers(
        &base,
        vec![(
            0,
            StaticFilterProducer::try_new(11, 11, ordered_int64_contract()).unwrap(),
        )],
    )
    .unwrap();
    let message = run_join(&program, FakeSession::producers(&[(11, &recording)]))
        .expect_err("an ordered-bound producer is refused")
        .to_string();
    assert!(
        message.contains(
            "runtime-filter binding_id=11 with a OrderedBound producer is not executable yet"
        ),
        "{message}"
    );
    assert!(recording.events.lock().unwrap().is_empty());
}

/// A checked component declaration over an original LocalCompiler program.
/// This reuses this module's checked M1 rebuild author; it does not qualify a
/// physical compiler mixed-filter route, a Worker artifact or feedback.
/// The original ordered key/root remains full ordinal zero; the independent
/// nullable Int64 membership key is the Scan's numeric second output at one.
pub(crate) fn ordered_scan_with_numeric_membership_fixture(
    program: &LocalProgram,
) -> Result<
    (
        Arc<LocalProgram>,
        ProgramNodeId,
        execution::RuntimeFilterConsumerContract,
    ),
    String,
> {
    let scans = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter_map(|(index, node)| {
            matches!(node.kind(), ProgramNodeKind::Scan { .. }).then_some(ProgramNodeId::new(index))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        scans.len(),
        1,
        "the original ordered component has one Scan"
    );
    let scan = scans[0];
    let ProgramNodeKind::Scan {
        source,
        runtime_filters,
        residuals,
        limit,
    } = program.graph().nodes()[scan.index()].kind()
    else {
        unreachable!()
    };
    assert_eq!(runtime_filters.len(), 1);
    assert!(matches!(
        runtime_filters[0].consumer.contract(),
        StaticFilterContract::Ordered { .. }
    ));
    let partials = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter_map(|(index, node)| match node.kind() {
            ProgramNodeKind::Aggregate {
                input,
                functions,
                need_finalize: false,
                input_is_intermediate: false,
                ..
            } if *input == scan => {
                assert_eq!(
                    functions.len(),
                    4,
                    "the original COUNT/SUM/MIN/MAX declaration"
                );
                Some(ProgramNodeId::new(index))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(partials.len(), 1);
    let ProgramNodeKind::Aggregate { functions, .. } =
        program.graph().nodes()[partials[0].index()].kind()
    else {
        unreachable!()
    };
    let like = functions[1].inputs[0];
    let original_unit = program.unit(like.unit).unwrap();
    let original_root = original_unit.root(like.root).unwrap();
    let source_binding = original_unit.input(original_root.use_id).unwrap();
    assert!(
        matches!(
            original_unit
                .definitions()
                .node(original_root.definition)
                .unwrap()
                .kind(),
            novarocks_expression::StaticExprKind::Input
        ) && source_binding.ordinal == 1
            && Arc::ptr_eq(
                original_unit.scope(source_binding.scope).unwrap().schema(),
                program.graph().nodes()[scan.index()]
                    .output_layout()
                    .schema()
            )
    );
    let unit = read_unit_like(program, like);
    let definition = appended_root(program, 0, unit.root);
    let consumer = StaticFilterConsumer::try_new(
        73,
        74,
        StaticFilterContract::membership(
            &FunctionValueType::new(DataType::Int64, true),
            FilterNullSemantics::NeverMatches,
        )
        .map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    assert_ne!(
        consumer.binding_id(),
        runtime_filters[0].consumer.binding_id()
    );
    assert_ne!(
        consumer.channel_id(),
        runtime_filters[0].consumer.channel_id()
    );
    let installed =
        super::runtime_filter_consumer_contract(&consumer).map_err(|source| source.to_string())?;
    let mut filters = runtime_filters.as_slice().to_vec();
    filters.push(FilterConsumerAtExpr {
        expr_id: definition,
        consumer: consumer.clone(),
    });
    let rebuilt = rebuild(
        program,
        with_kind(
            program,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                runtime_filters: filters.into(),
                residuals: residuals.clone(),
                limit: *limit,
            },
        ),
        Additions {
            requirements: vec![requirement(consumer.binding_id())],
            units: vec![unit.unit],
        },
    )?;
    Ok((rebuilt, scan, installed))
}

#[test]
fn b3_each_actual_input_contributes_and_the_empty_input_closes_its_own_rf_partition() {
    use crate::exec::operators::hashjoin::{
        JoinParticipants,
        compiled_hash_join::{
            CompiledHashJoinPlan, CompiledJoinFrame, JoinInputSinkOperatorFactory,
            frame_fixture_chunks,
        },
        rpc_runtime_filter::WorkerRuntimeFilterProducerFactory,
    };
    use crate::exec::pipeline::{step::NextStep, test_driver::TestDriver};
    use std::num::NonZeroUsize;
    for (null_safe, null_semantics, complete_empty) in [
        (false, FilterNullSemantics::NeverMatches, true),
        (true, FilterNullSemantics::NullSafeEqual, true),
        (false, FilterNullSemantics::NeverMatches, false),
    ] {
        let mut packages = packages(&super::join_tests::single_plan_with_dop(
            hash_spec(null_safe),
            &LEFT_ROWS,
            &RIGHT_ROWS,
            3,
        ));
        let base = compile(packages.remove(&SINGLE).unwrap(), 3, true);
        let producer = membership_producer(11, null_semantics);
        let StaticFilterContract::Membership { canonical, .. } = producer.contract().clone() else {
            unreachable!()
        };
        let program = join_with_producers(&base, vec![(0, producer.clone())]).unwrap();
        let recording = Arc::new(RecordingProducer::default());
        let installed = execution::RuntimeFilterProducerContract::membership(
            execution::RuntimeFilterBindingId::new(11),
            execution::RuntimeFilterChannelId::new(11),
            declared_membership_contract(
                FunctionValueType::new(DataType::Int64, true),
                execution::RuntimeFilterNullSemantics::from_canonical(null_semantics),
            ),
        )
        .unwrap();
        let session = Arc::new(FakeSession {
            producers: BTreeMap::from([(
                11,
                Arc::clone(&recording) as execution::SharedRuntimeFilterProducer,
            )]),
            installed_producers: BTreeMap::from([(11, installed)]),
            ..FakeSession::default()
        });
        let capable: execution::RuntimeFilterSessionRef = session.clone();
        let plan = Arc::new(CompiledHashJoinPlan::try_new(&program, join_node(&program)).unwrap());
        let rf = Arc::new(
            WorkerRuntimeFilterProducerFactory::from_compiled(
                &[(0, super::runtime_filter_producer(&producer).unwrap())],
                plan.eq_null_safe(),
                |_| Ok(DataType::Int64),
                capable,
                2,
            )
            .unwrap(),
        );
        let declaration = Arc::new(CompiledJoinFrame::new(
            Arc::clone(&program),
            plan,
            JoinParticipants {
                inputs: 2,
                finalizers: NonZeroUsize::new(3).unwrap(),
                probes: 2,
                tails: 0,
            },
            None,
        ));
        let runtime = RuntimeState::default();
        let error = runtime.error_state();
        let tracker = LayoutProbe::new("B3 exact E runtime-filter partitions");
        let construction = super::aggregate_fixture::runtime_construction_factory(
            Arc::clone(&tracker),
            Arc::clone(&error),
        );
        let factory = JoinInputSinkOperatorFactory::new(
            Arc::clone(&declaration),
            Arc::clone(&error),
            Some(rf),
        );
        let mut inputs: Vec<_> = (0..2).map(|id| factory.create(2, id)).collect();
        for input in &mut inputs {
            input.set_construction_factory(Arc::clone(&construction));
            input.prepare().unwrap();
            input.bind_runtime_state(&runtime).unwrap();
            assert!(
                session.opened.lock().unwrap().is_empty(),
                "prepare leaves RF producer capabilities dormant"
            );
        }
        for input in &mut inputs {
            input.activate(&runtime).unwrap();
        }
        assert_eq!(session.opened.lock().unwrap().len(), 2);
        assert!(
            session
                .opened
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.local_partition_count() == 2)
        );
        let chunks = frame_fixture_chunks(&program, &construction).unwrap();
        let mut data = TestDriver::new(inputs[0].as_mut(), &runtime);
        data.accept_without_output(chunks.into_iter().next().unwrap())
            .unwrap();
        data.signal_eos().unwrap();
        assert!(matches!(
            data.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        drop(data);
        assert!(
            !recording
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, ProducerEvent::Membership { partition: 1, .. })),
            "unstarted E cannot become empty completion"
        );
        if !complete_empty {
            let frame = declaration.prepared().unwrap();
            frame.completion.withdraw(0).unwrap();
            frame.completion.withdraw(1).unwrap();
            for input in &mut inputs {
                exit_now(input.as_mut(), ExitReason::DemandEnded).unwrap();
            }
            let events = recording.events.lock().unwrap();
            assert!(
                !events
                    .iter()
                    .any(|event| matches!(event, ProducerEvent::Membership { partition: 1, .. }))
            );
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        event,
                        ProducerEvent::Fail(
                            execution::RuntimeFilterProducerFailure::UpstreamUnavailable
                        )
                    ))
                    .count(),
                1
            );
            assert!(frame.completion.published().unwrap().is_none());
            assert!(runtime.error().is_none());
            continue;
        }
        let mut empty = TestDriver::new(inputs[1].as_mut(), &runtime);
        empty.signal_eos().unwrap();
        assert!(matches!(
            empty.advance_to_boundary().unwrap().next,
            NextStep::Finished
        ));
        drop(empty);
        let events = recording.events.lock().unwrap();
        let mut partitions = BTreeMap::new();
        for event in events.iter() {
            let ProducerEvent::Membership {
                partition,
                digest,
                domain:
                    novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact(
                        delta,
                    ),
            } = event
            else {
                panic!("expected a complete membership per partition: {events:?}")
            };
            assert_eq!(*digest, canonical.digest());
            let novarocks_execution_types::filter_domain::MembershipValues::Int64(values) =
                delta.values()
            else {
                panic!("expected signed Int64 membership")
            };
            assert!(
                partitions
                    .insert(*partition, (values.clone(), delta.contains_null()))
                    .is_none()
            );
        }
        assert_eq!(
            partitions,
            BTreeMap::from([
                (0, ((0..17).collect(), null_safe)),
                (1, (BTreeSet::new(), false))
            ])
        );
        drop(events);
        assert!(
            declaration
                .prepared()
                .unwrap()
                .completion
                .published()
                .unwrap()
                .is_none(),
            "E/RF completion does not manufacture K Ready"
        );
        for input in &mut inputs {
            exit_now(input.as_mut(), ExitReason::Finished).unwrap();
        }
        assert!(runtime.error().is_none());
    }
}

#[test]
fn b3_input_keeps_required_key_row_failure_and_fails_rf_without_empty_completion() {
    use crate::exec::operators::hashjoin::{
        JoinParticipants,
        compiled_hash_join::{
            CompiledHashJoinPlan, CompiledJoinFrame, JoinInputSinkOperatorFactory,
            frame_fixture_chunks,
        },
        rpc_runtime_filter::WorkerRuntimeFilterProducerFactory,
    };
    use crate::exec::pipeline::test_driver::TestDriver;
    use std::num::NonZeroUsize;
    let mut packages = packages(&overflow_plan(Overflow::BuildKey));
    let base = compile(packages.remove(&SINGLE).unwrap(), 1, true);
    let producer = membership_producer(11, FilterNullSemantics::NeverMatches);
    let program = join_with_producers(&base, vec![(0, producer.clone())]).unwrap();
    let recording = Arc::new(RecordingProducer::default());
    let session = FakeSession::producers(&[(11, &recording)]);
    let capable: execution::RuntimeFilterSessionRef = session.clone();
    let plan = Arc::new(CompiledHashJoinPlan::try_new(&program, join_node(&program)).unwrap());
    let rf = Arc::new(
        WorkerRuntimeFilterProducerFactory::from_compiled(
            &[(0, super::runtime_filter_producer(&producer).unwrap())],
            plan.eq_null_safe(),
            |_| Ok(DataType::Int64),
            capable,
            1,
        )
        .unwrap(),
    );
    let declaration = Arc::new(CompiledJoinFrame::new(
        Arc::clone(&program),
        plan,
        JoinParticipants {
            inputs: 1,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
        None,
    ));
    let runtime = RuntimeState::default().with_test_query_memory();
    let error = runtime.error_state();
    let tracker = LayoutProbe::new("B3 original required key error and RF failure");
    let construction = super::aggregate_fixture::runtime_construction_factory(
        Arc::clone(&tracker),
        Arc::clone(&error),
    );
    let factory =
        JoinInputSinkOperatorFactory::new(Arc::clone(&declaration), Arc::clone(&error), Some(rf));
    let mut input = factory.create(1, 0);

    input.set_construction_factory(Arc::clone(&construction));
    input.prepare().unwrap();
    input.bind_runtime_state(&runtime).unwrap();
    input.activate(&runtime).unwrap();
    let frame = declaration.prepared().unwrap();
    let source = frame_fixture_chunks(&program, &construction)
        .unwrap()
        .remove(0);
    let mut driver = TestDriver::new(input.as_mut(), &runtime);
    let original = driver.input_without_output(source).unwrap_err();
    assert!(
        matches!(
            original.cause(),
            crate::runtime::task::ExecutionFailureCause::RequiredRow(_)
        ),
        "{original:?}"
    );
    assert!(
        original.to_string().contains("Arithmetic overflow"),
        "{original}"
    );
    drop(driver);
    // The failed driver already began this exit.
    assert_eq!(
        ExitProbe::new().poll(input.as_mut()),
        std::task::Poll::Ready(Ok(()))
    );
    assert_eq!(frame.completion.check().unwrap_err(), original);
    assert_eq!(runtime.error().unwrap(), original);
    assert_eq!(
        *recording.events.lock().unwrap(),
        vec![ProducerEvent::Fail(
            execution::RuntimeFilterProducerFailure::ExecutionFailed
        )]
    );
    assert!(frame.completion.published().is_err());
}
