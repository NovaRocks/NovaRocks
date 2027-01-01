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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{ArrayRef, Decimal128Array, Int32Array, StringArray};
use arrow::datatypes::DataType;

use super::{WorkerRuntimeFilterProducerFactory, execution};
use crate::runtime_filter::RuntimeFilterExecutionContract;

#[derive(Debug, Eq, PartialEq)]
enum Event {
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
}

#[derive(Default)]
struct RecordingProducer {
    events: Mutex<Vec<Event>>,
    max_bytes: Option<usize>,
    limits: Option<execution::membership::MembershipLimits>,
    refuse_membership: Option<execution::RuntimeFilterContractViolationKind>,
    failures: AtomicUsize,
}

impl RecordingProducer {
    fn events(&self) -> Vec<Event> {
        self.events.lock().expect("events lock").drain(..).collect()
    }

    fn failures(&self) -> usize {
        self.failures.load(Ordering::Acquire)
    }
}

impl execution::RuntimeFilterProducer for RecordingProducer {
    fn membership_limits(&self) -> Option<execution::membership::MembershipLimits> {
        Some(self.limits.unwrap_or_else(|| {
            feedback_limits(novarocks_execution_types::feedback_domain::MAX_FEEDBACK_DOMAIN_BYTES)
        }))
    }

    fn finish_membership(
        &self,
        partition: execution::PartitionId,
        members: execution::membership::MembershipCollector,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        if let Some(kind) = self.refuse_membership {
            return Err(execution::RuntimeFilterContractViolation::new(
                kind,
                "refused membership",
            ));
        }
        self.events.lock().unwrap().push(Event::Membership {
            partition: partition.get(),
            digest: members.schema().digest(),
            domain: members.into_domain(),
        });
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }
    fn max_contribution_bytes(&self) -> usize {
        self.max_bytes.unwrap_or(1024)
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
            .expect("events lock")
            .push(Event::Submit {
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
        self.events.lock().expect("events lock").push(Event::Close {
            partition: partition.get(),
            sequence: sequence.get(),
        });
        Ok(execution::RuntimeFilterSubmitOutcome::Completed)
    }

    fn fail(
        &self,
        _reason: execution::RuntimeFilterProducerFailure,
    ) -> Result<execution::RuntimeFilterSubmitOutcome, execution::RuntimeFilterContractViolation>
    {
        self.failures.fetch_add(1, Ordering::AcqRel);
        Ok(execution::RuntimeFilterSubmitOutcome::TerminalNoop)
    }
}

fn feedback_limits(bytes: usize) -> execution::membership::MembershipLimits {
    execution::membership::MembershipLimits::new(0, bytes, 0, |_, _, _, _| None)
}

/// No consumer can use any domain, so collection stops before the first row.
fn unusable() -> Arc<RecordingProducer> {
    Arc::new(RecordingProducer {
        limits: Some(feedback_limits(0)),
        ..RecordingProducer::default()
    })
}

/// A small exact set fits, and a larger one has no range to fall back to.
fn exact_only() -> RecordingProducer {
    RecordingProducer {
        limits: Some(feedback_limits(160).with_feedback_bounds(false)),
        ..RecordingProducer::default()
    }
}

struct Session {
    producer: Arc<RecordingProducer>,
    producer_open_count: AtomicUsize,
}

impl Session {
    fn producer_open_count(&self) -> usize {
        self.producer_open_count.load(Ordering::Acquire)
    }
}

impl execution::RuntimeFilterSession for Session {
    fn open_producer(
        &self,
        _request: execution::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterProducer>,
        execution::RuntimeFilterContractViolation,
    > {
        self.producer_open_count.fetch_add(1, Ordering::AcqRel);
        let producer = self.producer.clone() as execution::SharedRuntimeFilterProducer;
        Ok(execution::RuntimeFilterBindOutcome::Bound(producer))
    }

    fn subscribe(
        &self,
        _request: execution::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterSubscription>,
        execution::RuntimeFilterContractViolation,
    > {
        Err(execution::RuntimeFilterContractViolation::new(
            execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
            "producer test session has no subscriptions",
        ))
    }
}

/// Like the Worker, refuses to open a channel that already has its result.
struct ClosedByContribution(Arc<RecordingProducer>);

impl execution::RuntimeFilterSession for ClosedByContribution {
    fn open_producer(
        &self,
        _request: execution::RuntimeFilterProducerOpenRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterProducer>,
        execution::RuntimeFilterContractViolation,
    > {
        if !self.0.events.lock().unwrap().is_empty() {
            return Err(execution::RuntimeFilterContractViolation::new(
                execution::RuntimeFilterContractViolationKind::SessionClosed,
                "producer binding is already terminal",
            ));
        }
        let producer = self.0.clone() as execution::SharedRuntimeFilterProducer;
        Ok(execution::RuntimeFilterBindOutcome::Bound(producer))
    }

    fn subscribe(
        &self,
        _request: execution::RuntimeFilterSubscriptionRequest,
    ) -> Result<
        execution::RuntimeFilterBindOutcome<execution::SharedRuntimeFilterSubscription>,
        execution::RuntimeFilterContractViolation,
    > {
        Err(execution::RuntimeFilterContractViolation::new(
            execution::RuntimeFilterContractViolationKind::UnauthorizedBinding,
            "producer test session has no subscriptions",
        ))
    }
}

fn session(producer: &Arc<RecordingProducer>) -> execution::RuntimeFilterSessionRef {
    Arc::new(Session {
        producer: Arc::clone(producer),
        producer_open_count: AtomicUsize::new(0),
    })
}

fn key_factory(
    data_type: DataType,
    session: execution::RuntimeFilterSessionRef,
    local_partition_count: u32,
) -> WorkerRuntimeFilterProducerFactory {
    WorkerRuntimeFilterProducerFactory {
        bindings: vec![super::RpcMembershipProducerBinding::for_test(
            17, 0, data_type, session,
        )],
        local_partition_count,
    }
}

fn integers(values: impl IntoIterator<Item = i32>) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(values))
}

fn decimals(values: impl IntoIterator<Item = i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from_iter_values(values)
            .with_precision_and_scale(2, 0)
            .unwrap(),
    )
}

fn handed_off_all(events: &[Event], expected_partition: u32) -> bool {
    use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::All;
    matches!(events, [Event::Membership { partition, domain: All, .. }] if *partition == expected_partition)
}

fn producer_binding(
    null_semantics: execution::RuntimeFilterNullSemantics,
) -> (usize, execution::RuntimeFilterProducerContract) {
    let schema = execution::RuntimeFilterMembershipSchema::new(&DataType::Int32, null_semantics)
        .expect("test membership schema");
    let contract = execution::RuntimeFilterProducerContract::membership(
        execution::RuntimeFilterBindingId::new(17),
        execution::RuntimeFilterChannelId::new(23),
        RuntimeFilterExecutionContract::Membership(schema),
    )
    .expect("test membership producer contract");
    (0, contract)
}

fn exact_presence_factory(recording: Arc<RecordingProducer>) -> WorkerRuntimeFilterProducerFactory {
    let session: execution::RuntimeFilterSessionRef = Arc::new(Session {
        producer: recording,
        producer_open_count: AtomicUsize::new(0),
    });
    let schema = execution::RuntimeFilterMembershipSchema::new(
        &DataType::Boolean,
        execution::RuntimeFilterNullSemantics::NullSafeEqual,
    )
    .unwrap();
    let contract = execution::RuntimeFilterProducerContract::membership(
        execution::RuntimeFilterBindingId::new(17),
        execution::RuntimeFilterChannelId::new(23),
        RuntimeFilterExecutionContract::Membership(schema),
    )
    .unwrap();
    WorkerRuntimeFilterProducerFactory::from_compiled(
        &[],
        &[],
        |_| unreachable!("presence has no key"),
        session.clone(),
        2,
    )
    .unwrap()
    .with_exact_true_build_input(contract, session)
    .unwrap()
}

#[test]
fn exact_build_presence_uses_actual_driver_eof_and_at_most_one_true() {
    use execution::contribution::{
        ContributionCodecExpectation, RuntimeFilterContribution, decode_contribution,
    };
    use novarocks_execution_types::{
        filter_domain::MembershipValues, filter_domain::ValueDomainDelta,
    };

    let recording = Arc::new(RecordingProducer::default());
    let factory = exact_presence_factory(recording.clone());
    assert!(factory.create_for_driver(1, 0).is_err());
    assert!(factory.create_for_driver(2, 2).is_err());
    let mut present = factory.create_for_driver(2, 0).unwrap();
    let mut empty = factory.create_for_driver(2, 1).unwrap();
    present.bind(2).unwrap();
    empty.bind(2).unwrap();

    empty.submit_build_input(&[], 0).unwrap();
    present.submit_build_input(&[], 1).unwrap();
    present.submit_build_input(&[], 1_000_000).unwrap();
    assert!(recording.events().is_empty());
    empty.finish().unwrap();
    assert_eq!(
        recording.events(),
        vec![Event::Close {
            partition: 1,
            sequence: 0
        }]
    );
    present.finish().unwrap();
    let events = recording.events();
    let [
        Event::Submit {
            partition: 0,
            sequence: 0,
            contribution,
        },
        Event::Close {
            partition: 0,
            sequence: 1,
        },
    ] = events.as_slice()
    else {
        panic!("expected the single true domain and the exact terminal sequence: {events:?}");
    };
    assert_eq!(
        decode_contribution(
            contribution.canonical_bytes(),
            &contribution.contract_digest(),
            ContributionCodecExpectation::membership(
                &DataType::Boolean,
                contribution.contract_digest(),
            ),
            1024,
        )
        .unwrap(),
        RuntimeFilterContribution::membership(ValueDomainDelta::new(
            MembershipValues::boolean([true]),
            false,
        )),
    );
}

#[test]
fn exact_build_presence_drop_or_size_failure_cannot_report_empty() {
    let recording = Arc::new(RecordingProducer {
        max_bytes: Some(1),
        ..RecordingProducer::default()
    });
    let factory = exact_presence_factory(recording.clone());
    let mut lost = factory.create_for_driver(2, 0).unwrap();
    lost.bind(2).unwrap();
    lost.submit_build_input(&[], 1).unwrap();
    drop(lost);
    assert!(recording.events().is_empty());

    // Rebuild an independent producer after the previous binding failed.
    let factory = exact_presence_factory(recording.clone());
    let mut too_small = factory.create_for_driver(2, 1).unwrap();
    too_small.bind(2).unwrap();
    too_small.submit_build_input(&[], 1).unwrap();
    let error = too_small.finish().unwrap_err();
    assert!(error.to_string().contains("ResourceLimit"));
    assert!(recording.events().is_empty());
}

#[test]
fn membership_producer_requires_exact_null_semantics_for_join_key() {
    for (eq_null_safe, null_semantics, accepted) in [
        (
            false,
            execution::RuntimeFilterNullSemantics::NeverMatches,
            true,
        ),
        (
            true,
            execution::RuntimeFilterNullSemantics::NullSafeEqual,
            true,
        ),
        (
            false,
            execution::RuntimeFilterNullSemantics::NullSafeEqual,
            false,
        ),
        (
            true,
            execution::RuntimeFilterNullSemantics::NeverMatches,
            false,
        ),
    ] {
        let recording = Arc::new(RecordingProducer::default());
        let session = Arc::new(Session {
            producer: Arc::clone(&recording),
            producer_open_count: AtomicUsize::new(0),
        });
        let session_ref: execution::RuntimeFilterSessionRef = session.clone();
        let spec = producer_binding(null_semantics);

        let factory = WorkerRuntimeFilterProducerFactory::from_compiled(
            &[spec],
            &[eq_null_safe],
            |_| Ok(DataType::Int32),
            session_ref,
            1,
        );

        assert_eq!(factory.is_ok(), accepted);
        assert_eq!(session.producer_open_count(), 0);
        assert!(recording.events().is_empty());
    }
}

#[test]
fn membership_producer_rejects_non_membership_kind_before_open() {
    let recording = Arc::new(RecordingProducer::default());
    let session = Arc::new(Session {
        producer: Arc::clone(&recording),
        producer_open_count: AtomicUsize::new(0),
    });
    let session_ref: execution::RuntimeFilterSessionRef = session.clone();
    let order = execution::contribution::RuntimeOrderContract::new(
        [execution::contribution::RuntimeOrderKey::new(
            DataType::Int32,
        )],
        [2; 32],
    );
    let contract = execution::RuntimeFilterProducerContract::ordered_bound(
        execution::RuntimeFilterBindingId::new(17),
        execution::RuntimeFilterChannelId::new(23),
        RuntimeFilterExecutionContract::Ordered(Arc::new(order).into()),
    )
    .expect("ordered-bound producer contract");
    let spec = (0, contract);

    let error = match WorkerRuntimeFilterProducerFactory::from_compiled(
        &[spec],
        &[false],
        |_| Ok(DataType::Int32),
        session_ref,
        1,
    ) {
        Ok(_) => panic!("non-membership producer kind must fail"),
        Err(error) => error,
    };

    assert!(
        error
            .to_string()
            .contains("requires a membership producer contract")
    );
    assert_eq!(session.producer_open_count(), 0);
    assert!(recording.events().is_empty());
}

#[test]
fn membership_is_handed_off_once_at_eof_for_any_batch_shape() {
    use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact;
    use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
    for n in [0, 228, 229, 378, 449] {
        let keys = (1..=n).collect::<Vec<i32>>();
        let expected = Exact(ValueDomainDelta::new(
            MembershipValues::int32(keys.iter().copied()),
            false,
        ));
        for width in [1, 228, 449] {
            let recording = Arc::new(RecordingProducer::default());
            let session: execution::RuntimeFilterSessionRef = Arc::new(Session {
                producer: recording.clone(),
                producer_open_count: AtomicUsize::new(0),
            });
            let factory = WorkerRuntimeFilterProducerFactory::for_test(session, 1).unwrap();
            let mut producers = factory.create_for_driver(1, 0).unwrap();
            producers.bind(1).unwrap();
            producers
                .submit(&[Arc::new(Int32Array::from(Vec::<i32>::new()))])
                .unwrap();
            for batch in keys.chunks(width).chain(keys.chunks(width).rev()) {
                producers
                    .submit(&[Arc::new(Int32Array::from(batch.to_vec()))])
                    .unwrap();
            }
            assert!(recording.events().is_empty());
            producers.finish().unwrap();
            producers.finish().unwrap();
            let events = recording.events();
            assert!(
                matches!(events.as_slice(), [Event::Membership{partition:0, domain, ..}] if domain == &expected),
                "{events:?}"
            );
        }
    }
}

#[test]
fn stopping_one_key_keeps_other_keys_and_required_presence_active() {
    use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact;
    let presence = Arc::new(RecordingProducer::default());
    let mut factory = exact_presence_factory(presence.clone());
    let wide = Arc::new(RecordingProducer::default());
    let narrow = Arc::new(RecordingProducer::default());
    for (ordinal, producer) in [wide.clone(), narrow.clone()].into_iter().enumerate() {
        factory
            .bindings
            .push(super::RpcMembershipProducerBinding::for_test(
                18 + ordinal as u32,
                ordinal,
                DataType::Int32,
                Arc::new(Session {
                    producer,
                    producer_open_count: AtomicUsize::new(0),
                }),
            ));
    }
    let mut driver = factory.create_for_driver(2, 0).unwrap();
    driver.bind(2).unwrap();
    let values = (1..=100_001).collect::<Vec<i32>>();
    driver
        .submit_build_input(
            &[
                Arc::new(Int32Array::from(values)),
                Arc::new(Int32Array::from(vec![1; 100_001])),
            ],
            100_001,
        )
        .unwrap();
    assert!(handed_off_all(&wide.events(), 0));
    assert!(presence.events().is_empty() && narrow.events().is_empty());
    driver
        .submit_build_input(
            &[
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![500])),
            ],
            1,
        )
        .unwrap();
    assert!(presence.events().is_empty() && narrow.events().is_empty());
    driver.finish().unwrap();
    assert!(wide.events().is_empty());
    assert!(
        matches!(narrow.events().as_slice(),[Event::Membership{domain:Exact(values),..}] if values.values()==&novarocks_execution_types::filter_domain::MembershipValues::int32([1,500]))
    );
    assert!(matches!(
        presence.events().as_slice(),
        [Event::Submit { .. }, Event::Close { sequence: 1, .. }]
    ));
}

#[test]
fn null_safe_membership_producer_preserves_null_in_contribution() {
    let recording = Arc::new(RecordingProducer::default());
    let session = Arc::new(Session {
        producer: Arc::clone(&recording),
        producer_open_count: AtomicUsize::new(0),
    });
    let session_ref: execution::RuntimeFilterSessionRef = session;
    let spec = producer_binding(execution::RuntimeFilterNullSemantics::NullSafeEqual);
    let factory = WorkerRuntimeFilterProducerFactory::from_compiled(
        &[spec],
        &[true],
        |_| Ok(DataType::Int32),
        session_ref,
        1,
    )
    .expect("null-safe membership binding is accepted");
    let mut producers = factory
        .create_for_driver(1, 0)
        .expect("test producer stream");
    producers.bind(1).expect("bind producer");
    let arrays = vec![Arc::new(Int32Array::from(vec![Some(2), None])) as ArrayRef];
    producers.submit(&arrays).expect("submit membership");
    producers.finish().expect("close producer");

    let events = recording.events();
    let [
        Event::Membership {
            partition: 0,
            domain,
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected a completed partition: {events:?}");
    };
    assert_eq!(
        domain,
        &novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::Exact(
            novarocks_execution_types::filter_domain::ValueDomainDelta::new(
                novarocks_execution_types::filter_domain::MembershipValues::int32([2]),
                true
            )
        )
    );
}

#[test]
fn a_membership_that_still_constrains_waits_for_eof() {
    use novarocks_execution_types::feedback_domain::RuntimeFilterFeedbackDomain::{
        EnclosingRange, Exact,
    };
    use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
    let delta =
        |keys: std::ops::Range<i32>| ValueDomainDelta::new(MembershipValues::int32(keys), false);
    for (limits, keys, expected) in [
        // An empty prefix says nothing about the rest of the build.
        (feedback_limits(160), 0..0, Exact(delta(0..0))),
        // The artifact alone is too small. The Coordinator can still use the set.
        (
            execution::membership::MembershipLimits::new(32, 512, 1024, |_, size, _, _| Some(size)),
            0..100,
            Exact(delta(0..100)),
        ),
        (
            feedback_limits(160),
            0..100,
            EnclosingRange {
                lower: delta(0..1),
                upper: delta(99..100),
                contains_null: false,
            },
        ),
    ] {
        let recording = Arc::new(RecordingProducer {
            limits: Some(limits),
            ..RecordingProducer::default()
        });
        let factory = key_factory(DataType::Int32, session(&recording), 1);
        let mut driver = factory.create_for_driver(1, 0).unwrap();
        driver.bind(1).unwrap();
        driver.submit(&[integers(keys)]).unwrap();
        assert!(recording.events().is_empty());
        driver.finish().unwrap();
        drop(driver);
        let events = recording.events();
        assert!(
            matches!(events.as_slice(), [Event::Membership { domain, .. }] if domain == &expected),
            "{events:?}"
        );
        assert_eq!(recording.failures(), 0);
    }
}

#[test]
fn an_unconstrained_membership_is_handed_off_once_before_eof() {
    // The input after which each key can no longer constrain anything.
    let rows: [(RecordingProducer, Vec<ArrayRef>); 2] = [
        (exact_only(), vec![integers(0..10), integers(10..100)]),
        // A range stops being worth its scan after the row limit.
        (
            RecordingProducer {
                limits: Some(feedback_limits(160)),
                ..RecordingProducer::default()
            },
            vec![integers(0..100_000), integers([5])],
        ),
    ];
    for (producer, batches) in rows {
        let recording = Arc::new(producer);
        let factory = key_factory(DataType::Int32, session(&recording), 2);
        let mut driver = factory.create_for_driver(2, 1).unwrap();
        driver.bind(2).unwrap();
        let (last, earlier) = batches.split_last().unwrap();
        for batch in earlier {
            driver.submit(std::slice::from_ref(batch)).unwrap();
            assert!(recording.events().is_empty());
        }
        driver.submit(std::slice::from_ref(last)).unwrap();
        assert!(handed_off_all(&recording.events(), 1));

        driver.submit(&[integers([7])]).unwrap();
        driver.finish().unwrap();
        drop(driver);
        assert!(recording.events().is_empty());
        assert_eq!(recording.failures(), 0);
    }
}

#[test]
fn a_membership_without_a_usable_domain_is_handed_off_at_bind() {
    for cancelled in [false, true] {
        let recording = unusable();
        let factory = key_factory(DataType::Int32, session(&recording), 1);
        let mut driver = factory.create_for_driver(1, 0).unwrap();
        assert!(recording.events().is_empty());
        driver.bind(1).unwrap();
        assert!(handed_off_all(&recording.events(), 0));
        driver.bind(1).unwrap();
        driver.submit(&[integers([7])]).unwrap();
        if cancelled {
            driver
                .fail(execution::RuntimeFilterProducerFailure::Cancelled)
                .unwrap();
        }
        drop(driver);
        assert!(recording.events().is_empty());
        assert_eq!(recording.failures(), 0);
    }
}

#[test]
fn a_membership_dropped_before_its_hand_off_reports_one_failure() {
    let recording = Arc::new(exact_only());
    let factory = key_factory(DataType::Int32, session(&recording), 1);
    let mut driver = factory.create_for_driver(1, 0).unwrap();
    driver.bind(1).unwrap();
    driver.submit(&[integers(0..10)]).unwrap();
    drop(driver);
    assert!(recording.events().is_empty());
    assert_eq!(recording.failures(), 1);
}

#[test]
fn invalid_membership_input_fails_the_build_before_and_after_the_hand_off() {
    let foreign: ArrayRef = Arc::new(StringArray::from(vec!["7"]));
    for invalid in [decimals([1, i128::MIN]), foreign] {
        let recording = unusable();
        let factory = key_factory(DataType::Decimal128(2, 0), session(&recording), 1);
        let mut driver = factory.create_for_driver(1, 0).unwrap();
        driver.bind(1).unwrap();
        assert!(handed_off_all(&recording.events(), 0));
        driver.submit(&[decimals([1])]).unwrap();
        assert!(driver.submit(&[invalid]).is_err());
        drop(driver);
        assert!(recording.events().is_empty());
        assert_eq!(recording.failures(), 0);
    }

    // The same batch stops collection and carries an invalid tail, so it was
    // never accepted as a whole.
    let recording = Arc::new(exact_only());
    let factory = key_factory(DataType::Decimal128(2, 0), session(&recording), 1);
    let mut driver = factory.create_for_driver(1, 0).unwrap();
    driver.bind(1).unwrap();
    assert!(
        driver
            .submit(&[decimals((0..99).chain([i128::MIN]))])
            .is_err()
    );
    drop(driver);
    assert!(recording.events().is_empty());
    assert_eq!(recording.failures(), 1);
}

#[test]
fn a_membership_channel_closed_by_a_sibling_keeps_every_driver_validating() {
    let recording = unusable();
    let factory = key_factory(
        DataType::Decimal128(2, 0),
        Arc::new(ClosedByContribution(Arc::clone(&recording))),
        2,
    );
    let mut first = factory.create_for_driver(2, 0).unwrap();
    let mut late = factory.create_for_driver(2, 1).unwrap();
    first.bind(2).unwrap();
    late.bind(2).unwrap();
    for driver in [&mut late, &mut first] {
        driver.submit(&[decimals([1])]).unwrap();
        assert!(driver.submit(&[decimals([i128::MIN])]).is_err());
    }
    drop((first, late));
    assert!(handed_off_all(&recording.events(), 0));
    assert_eq!(recording.failures(), 0);
}

#[test]
fn a_refused_membership_hand_off_keeps_the_original_outcome_rules() {
    use execution::RuntimeFilterContractViolationKind::{ResourceLimit, SessionClosed};
    for (kind, fails) in [(ResourceLimit, true), (SessionClosed, false)] {
        let recording = Arc::new(RecordingProducer {
            refuse_membership: Some(kind),
            ..exact_only()
        });
        let factory = key_factory(DataType::Int32, session(&recording), 1);
        let mut driver = factory.create_for_driver(1, 0).unwrap();
        driver.bind(1).unwrap();
        assert_eq!(driver.submit(&[integers(0..100)]).is_err(), fails);
        driver.finish().unwrap();
        drop(driver);
        assert!(recording.events().is_empty());
        assert_eq!(recording.failures(), usize::from(fails));
    }
}
