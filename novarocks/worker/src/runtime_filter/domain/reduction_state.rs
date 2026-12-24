//! Backend-local reduction state over strict Execution contributions.
//!
//! The state deliberately accepts no Arrow data, scan facts, reader handles,
//! or evaluator results.  It owns only participant stream/replay state and
//! produces immutable Backend publication candidates.

use std::cmp::Ordering;
use std::collections::HashMap;

use novarocks_execution::runtime_filter::{
    LogicalVersion, ProducerSequence, RuntimeFilterContribution as EncodedContribution,
    RuntimeFilterExecutionContract,
    contribution::{
        MembershipValues, OrderedTuple, RuntimeFilterContribution as TypedContribution,
    },
    feedback_domain::RuntimeFilterFeedbackDomain,
};

use super::{
    BackendInstallPolicy, BackendInstallPolicyError, BackendProducerStreamIdentity,
    BackendReducedLogicalSnapshot, ReducerError,
    reducer::{BoundedMembershipReducer, PreparedMembership, expanded_capacity},
};

pub(super) use super::reducer::BoundedMembershipLimits;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendReductionApply {
    Applied { version: LogicalVersion },
    Duplicate,
    Stale,
    SequenceAdvancedEqual,
    StreamAcceptedNoGlobalChange,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendReductionStateError {
    Install(BackendInstallPolicyError),
    ReplayConflict,
    InvalidRequiredScopePresence,
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    SequenceAfterClose,
    Reducer(ReducerError),
    OrderedContract,
    VersionOverflow,
}

#[derive(Clone, Debug, Default)]
struct StreamReplay {
    highest: Option<ProducerSequence>,
    digest: Option<[u8; 32]>,
    /// Batches accepted once each. Replayed and rejected batches do not count.
    accepted: u64,
}

impl StreamReplay {
    fn admit(
        &mut self,
        sequence: ProducerSequence,
        digest: [u8; 32],
    ) -> Result<Option<BackendReductionApply>, BackendReductionStateError> {
        let Some(highest) = self.highest else {
            self.highest = Some(sequence);
            self.digest = Some(digest);
            self.accepted += 1;
            return Ok(None);
        };
        if sequence < highest {
            return Ok(Some(BackendReductionApply::Stale));
        }
        if sequence == highest {
            return if self.digest == Some(digest) {
                Ok(Some(BackendReductionApply::Duplicate))
            } else {
                Err(BackendReductionStateError::ReplayConflict)
            };
        }
        self.highest = Some(sequence);
        self.digest = Some(digest);
        self.accepted += 1;
        Ok(None)
    }
}

/// One Backend channel's mutable participant reduction.  Contribution bodies
/// are copied only from Execution typed values; canonical frame validation
/// happened in [`BackendInstallPolicy`].
pub struct BackendReductionState {
    policy: BackendInstallPolicy,
    streams: HashMap<BackendProducerStreamIdentity, StreamReplay>,
    reducer: ChannelReducer,
    version: Option<LogicalVersion>,
}

/// The filter's domain decides how its contributions combine.
enum ChannelReducer {
    Membership(Box<BoundedMembershipReducer>),
    /// The tightest bound accepted so far.
    Ordered(Option<OrderedTuple>),
}

pub(super) struct PreparedReduction {
    apply: BackendReductionApply,
    replay: Option<(BackendProducerStreamIdentity, StreamReplay)>,
    replay_growth: Option<HashMap<BackendProducerStreamIdentity, StreamReplay>>,
    change: Option<PreparedChange>,
}

enum PreparedChange {
    Membership(PreparedMembership),
    Ordered {
        bound: OrderedTuple,
        snapshot: BackendReducedLogicalSnapshot,
    },
}

/// What a membership filter holds once every producer it needs has closed.
pub(super) struct BoundedMembershipCompletion {
    pub(super) artifact: Option<BackendReducedLogicalSnapshot>,
    pub(super) artifact_over_limit: bool,
    pub(super) coordinator: Option<RuntimeFilterFeedbackDomain>,
}

impl BackendReductionState {
    /// `limits` bound the retained keys of a membership filter. An ordered
    /// filter retains one bound and has no use for them.
    pub(super) fn new(
        policy: BackendInstallPolicy,
        limits: BoundedMembershipLimits,
    ) -> Result<Self, BackendReductionStateError> {
        let reducer = match policy.producer().contract() {
            RuntimeFilterExecutionContract::Membership(schema) => {
                ChannelReducer::Membership(Box::new(
                    BoundedMembershipReducer::new(schema.clone(), limits)
                        .map_err(BackendReductionStateError::Reducer)?,
                ))
            }
            RuntimeFilterExecutionContract::Ordered(_) => ChannelReducer::Ordered(None),
        };
        Ok(Self {
            policy,
            streams: HashMap::new(),
            reducer,
            version: None,
        })
    }

    pub(super) fn accepted_batches(&self, stream: &BackendProducerStreamIdentity) -> u64 {
        self.streams.get(stream).map_or(0, |replay| replay.accepted)
    }

    pub(super) fn bounded_membership_sealed(&self) -> bool {
        matches!(&self.reducer, ChannelReducer::Membership(reducer) if reducer.sealed())
    }

    pub(super) fn prepare_bounded_completion(
        &self,
        exact_empty_membership: bool,
    ) -> Result<Option<BoundedMembershipCompletion>, BackendReductionStateError> {
        let ChannelReducer::Membership(reducer) = &self.reducer else {
            return Err(BackendReductionStateError::Reducer(
                ReducerError::TypeMismatch,
            ));
        };
        Ok(reducer
            .prepare_completion(exact_empty_membership)
            .map(|completion| BoundedMembershipCompletion {
                artifact: completion.artifact.map(|artifact| {
                    BackendReducedLogicalSnapshot::membership(
                        self.policy.channel().channel_id(),
                        LogicalVersion::FIRST,
                        artifact,
                    )
                }),
                artifact_over_limit: completion.artifact_over_limit,
                coordinator: completion.coordinator,
            }))
    }

    pub(super) fn publish_bounded_completion(&mut self) {
        let ChannelReducer::Membership(reducer) = &mut self.reducer else {
            unreachable!("a prepared completion belongs to a membership filter")
        };
        reducer.publish_completion();
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn policy(&self) -> &BackendInstallPolicy {
        &self.policy
    }

    /// The tightest bound of an ordered filter. A membership filter is usable
    /// only as a whole, through its completion.
    pub fn latest_snapshot(&self) -> Option<BackendReducedLogicalSnapshot> {
        let ChannelReducer::Ordered(bound) = &self.reducer else {
            return None;
        };
        Some(BackendReducedLogicalSnapshot::ordered_bound(
            self.policy.channel().channel_id(),
            self.version?,
            bound.clone()?,
        ))
    }

    #[cfg(test)]
    pub fn submit(
        &mut self,
        stream: BackendProducerStreamIdentity,
        sequence: ProducerSequence,
        encoded: EncodedContribution,
    ) -> Result<
        (BackendReductionApply, Option<BackendReducedLogicalSnapshot>),
        BackendReductionStateError,
    > {
        let prepared = self.prepare(stream, sequence, encoded, false)?;
        Ok(self.publish(prepared))
    }

    pub(super) fn prepare(
        &mut self,
        stream: BackendProducerStreamIdentity,
        sequence: ProducerSequence,
        encoded: EncodedContribution,
        required_scope_presence: bool,
    ) -> Result<PreparedReduction, BackendReductionStateError> {
        let decoded = self
            .policy
            .decode_contribution(&encoded)
            .map_err(BackendReductionStateError::Install)?;
        if required_scope_presence
            && (sequence.get() != 0
                || !matches!(&decoded, TypedContribution::Membership(delta)
                    if !delta.contains_null()
                        && matches!(delta.values(), MembershipValues::Boolean(values)
                            if values.len() == 1 && values.contains(&true))))
        {
            return Err(BackendReductionStateError::InvalidRequiredScopePresence);
        }
        let digest = contribution_digest(&decoded);
        let mut next_replay = self.streams.get(&stream).cloned().unwrap_or_default();
        if let Some(outcome) = next_replay.admit(sequence, digest)? {
            return Ok(PreparedReduction {
                apply: outcome,
                replay: None,
                replay_growth: None,
                change: None,
            });
        }
        let (apply, change) = match (&self.reducer, decoded) {
            (ChannelReducer::Membership(reducer), TypedContribution::Membership(delta)) => {
                let change = reducer
                    .prepare(delta)
                    .map_err(BackendReductionStateError::Reducer)?;
                let apply = if change.as_ref().is_some_and(PreparedMembership::changed) {
                    BackendReductionApply::Applied {
                        version: self.next_version()?,
                    }
                } else if reducer.retained_exact_keys() {
                    BackendReductionApply::SequenceAdvancedEqual
                } else {
                    // An accepted new sequence after loss of exact coverage
                    // does not prove equality to the discarded logical set.
                    BackendReductionApply::StreamAcceptedNoGlobalChange
                };
                (apply, change.map(PreparedChange::Membership))
            }
            (ChannelReducer::Ordered(current), TypedContribution::OrderedBound(update)) => {
                if self.is_tighter(update.bound(), current.as_ref())? {
                    let version = self.next_version()?;
                    let bound = update.bound().clone();
                    let snapshot = BackendReducedLogicalSnapshot::ordered_bound(
                        self.policy.channel().channel_id(),
                        version,
                        bound.clone(),
                    );
                    (
                        BackendReductionApply::Applied { version },
                        Some(PreparedChange::Ordered { bound, snapshot }),
                    )
                } else {
                    (BackendReductionApply::SequenceAdvancedEqual, None)
                }
            }
            _ => {
                return Err(BackendReductionStateError::Reducer(
                    ReducerError::TypeMismatch,
                ));
            }
        };
        let replay_growth =
            if !self.streams.contains_key(&stream) && self.streams.len() == self.streams.capacity()
            {
                // Reserve privately. Failed Work cannot leave a new stream or
                // a larger replay table behind in the previously live state.
                let required = self.streams.len().checked_add(1).ok_or(
                    BackendReductionStateError::Reducer(ReducerError::SizeOverflow),
                )?;
                let capacity = expanded_capacity(self.streams.capacity(), required)
                    .map_err(BackendReductionStateError::Reducer)?;
                let mut next = HashMap::new();
                next.try_reserve(capacity)
                    .map_err(|_| BackendReductionStateError::Reducer(ReducerError::SizeOverflow))?;
                Some(next)
            } else {
                None
            };
        Ok(PreparedReduction {
            apply,
            replay: Some((stream, next_replay)),
            replay_growth,
            change,
        })
    }

    pub(super) fn validates_required_presence_close(
        &self,
        stream: BackendProducerStreamIdentity,
        terminal: ProducerSequence,
    ) -> bool {
        let accepted = self.streams.get(&stream).and_then(|replay| replay.highest);
        match terminal.get() {
            0 => accepted.is_none(),
            1 => accepted == Some(ProducerSequence::new(0)),
            _ => false,
        }
    }

    pub(super) fn publish(
        &mut self,
        prepared: PreparedReduction,
    ) -> (BackendReductionApply, Option<BackendReducedLogicalSnapshot>) {
        if let Some(mut replacement) = prepared.replay_growth {
            for (stream, replay) in std::mem::take(&mut self.streams) {
                replacement.insert(stream, replay);
            }
            self.streams = replacement;
        }
        if let Some((stream, replay)) = prepared.replay {
            self.streams.insert(stream, replay);
        }
        if let BackendReductionApply::Applied { version } = prepared.apply {
            self.version = Some(version);
        }
        let snapshot = match (prepared.change, &mut self.reducer) {
            (Some(PreparedChange::Membership(delta)), ChannelReducer::Membership(reducer)) => {
                reducer.apply(delta);
                None
            }
            (
                Some(PreparedChange::Ordered { bound, snapshot }),
                ChannelReducer::Ordered(current),
            ) => {
                *current = Some(bound);
                Some(snapshot)
            }
            (None, _) => None,
            _ => unreachable!("a change is prepared by the reducer it belongs to"),
        };
        (prepared.apply, snapshot)
    }

    fn next_version(&self) -> Result<LogicalVersion, BackendReductionStateError> {
        self.version.map_or(Ok(LogicalVersion::FIRST), |version| {
            version
                .checked_next()
                .ok_or(BackendReductionStateError::VersionOverflow)
        })
    }

    fn is_tighter(
        &self,
        incoming: &OrderedTuple,
        current: Option<&OrderedTuple>,
    ) -> Result<bool, BackendReductionStateError> {
        let RuntimeFilterExecutionContract::Ordered(contract) = self.policy.producer().contract()
        else {
            return Err(BackendReductionStateError::OrderedContract);
        };
        contract
            .validate_tuple(incoming)
            .map_err(|_| BackendReductionStateError::OrderedContract)?;
        Ok(current.is_none_or(|current| {
            contract
                .compare(incoming, current)
                .is_ok_and(|order| order == Ordering::Less)
        }))
    }
}

fn contribution_digest(contribution: &TypedContribution) -> [u8; 32] {
    match contribution {
        TypedContribution::Membership(delta) => delta.fingerprint(),
        TypedContribution::OrderedBound(update) => update.replay_digest(),
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime_filter::{
        LogicalVersion, PartitionId, ProducerSequence, RuntimeFilterBindingId,
        RuntimeFilterChannelId, RuntimeFilterContribution, RuntimeFilterContributionKind,
        RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
        RuntimeFilterProducerContract,
        contribution::{
            ContributionCodecExpectation, MembershipValues, OrderedScalar,
            RuntimeFilterContribution as TypedContribution, ValueDomainDelta, encode_contribution,
        },
    };

    use super::*;
    use crate::runtime_filter::domain::{
        BackendCoverage, BackendCoverageWitnessId, BackendParticipantIdentity,
        BackendReducedLogicalDomain,
    };
    use crate::runtime_filter::fixture::OrderedRuntimeFilterFixture;

    const CONTRIBUTION_BUDGET: usize = 4096;

    fn policy(producer: RuntimeFilterProducerContract) -> BackendInstallPolicy {
        BackendInstallPolicy::new(
            BackendParticipantIdentity::new(UniqueId::new(17, 19), 23),
            producer,
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            CONTRIBUTION_BUDGET,
        )
        .expect("Backend install policy is valid")
    }

    fn ordered(fixture: &OrderedRuntimeFilterFixture) -> BackendReductionState {
        BackendReductionState::new(
            policy(fixture.producer_contract()),
            BoundedMembershipLimits {
                artifact_budget: None,
                accepts_empty_artifact: false,
                coordinator_budget: None,
            },
        )
        .expect("valid ordered state")
    }

    fn stream(policy: &BackendInstallPolicy, fragment: i64) -> BackendProducerStreamIdentity {
        BackendProducerStreamIdentity::new(
            policy.channel(),
            UniqueId::new(fragment, fragment + 1),
            PartitionId::new(0),
        )
    }

    fn ordered_bound(snapshot: Option<BackendReducedLogicalSnapshot>) -> i64 {
        match snapshot.expect("a bound was published").domain() {
            BackendReducedLogicalDomain::OrderedBound(bound) => match bound.values() {
                [Some(OrderedScalar::Int64(value))] => *value,
                actual => panic!("expected one Int64 ordered bound, got {actual:?}"),
            },
            actual => panic!("expected ordered bound snapshot, got {actual:?}"),
        }
    }

    #[test]
    fn ordered_reduction_tracks_duplicate_stale_and_equal_updates_without_publication() {
        let fixture = OrderedRuntimeFilterFixture::ascending_int64();
        let mut state = ordered(&fixture);
        let stream = stream(state.policy(), 31);
        let (zero, one) = (ProducerSequence::new(0), ProducerSequence::new(1));

        let (outcome, snapshot) = state.submit(stream, zero, fixture.update(7)).unwrap();
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::FIRST
            }
        );
        assert_eq!(ordered_bound(snapshot), 7);
        assert_eq!(
            state.submit(stream, zero, fixture.update(7)).unwrap(),
            (BackendReductionApply::Duplicate, None)
        );
        assert_eq!(
            state.submit(stream, one, fixture.update(7)).unwrap(),
            (BackendReductionApply::SequenceAdvancedEqual, None)
        );
        assert_eq!(
            state.submit(stream, zero, fixture.update(3)).unwrap(),
            (BackendReductionApply::Stale, None)
        );
        assert_eq!(ordered_bound(state.latest_snapshot()), 7);
    }

    #[test]
    fn ordered_reduction_rejects_invalid_updates_without_consuming_stream_state() {
        let fixture = OrderedRuntimeFilterFixture::ascending_int64();
        let mut state = ordered(&fixture);
        let stream = stream(state.policy(), 31);
        let zero = ProducerSequence::new(0);

        let valid = fixture.update(5);
        assert_eq!(
            state.submit(
                stream,
                zero,
                RuntimeFilterContribution::from_shared(
                    RuntimeFilterContributionKind::OrderedBound,
                    [0xF1; 32],
                    valid.canonical_bytes().clone(),
                ),
            ),
            Err(BackendReductionStateError::Install(
                BackendInstallPolicyError::ContributionDigestMismatch
            ))
        );
        // The refused update left its sequence free.
        let (outcome, snapshot) = state.submit(stream, zero, valid).unwrap();
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::FIRST
            }
        );
        assert_eq!(ordered_bound(snapshot), 5);

        assert_eq!(
            state.submit(stream, zero, fixture.update(2)),
            Err(BackendReductionStateError::ReplayConflict)
        );
        assert_eq!(ordered_bound(state.latest_snapshot()), 5);
        let (outcome, snapshot) = state
            .submit(stream, ProducerSequence::new(1), fixture.update(2))
            .unwrap();
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::new(2)
            }
        );
        assert_eq!(ordered_bound(snapshot), 2);
    }

    fn bounded_membership(
        data_type: &DataType,
        limits: BoundedMembershipLimits,
    ) -> BackendReductionState {
        let schema = RuntimeFilterMembershipSchema::new(
            data_type,
            RuntimeFilterNullSemantics::NullSafeEqual,
        )
        .unwrap();
        let producer = RuntimeFilterProducerContract::membership(
            RuntimeFilterBindingId::new(7),
            RuntimeFilterChannelId::new(11),
            RuntimeFilterExecutionContract::Membership(schema),
        )
        .unwrap();
        BackendReductionState::new(policy(producer), limits).unwrap()
    }

    fn encode_membership(
        state: &BackendReductionState,
        values: MembershipValues,
        contains_null: bool,
    ) -> RuntimeFilterContribution {
        let RuntimeFilterExecutionContract::Membership(schema) =
            state.policy().producer().contract()
        else {
            panic!("bounded tests use the membership contract");
        };
        let encoded = encode_contribution(
            &TypedContribution::Membership(ValueDomainDelta::new(values, contains_null)),
            ContributionCodecExpectation::membership(schema.data_type(), schema.digest()),
            CONTRIBUTION_BUDGET,
        )
        .unwrap();
        RuntimeFilterContribution::new(
            RuntimeFilterContributionKind::Membership,
            *encoded.schema_digest(),
            encoded.into_parts().1,
        )
    }

    #[test]
    fn bounded_membership_interleaves_streams_and_preserves_empty_str_and_replay() {
        let mut state = bounded_membership(
            &DataType::Utf8,
            BoundedMembershipLimits {
                artifact_budget: Some(4096),
                accepts_empty_artifact: true,
                coordinator_budget: Some(1024),
            },
        );
        let a = stream(state.policy(), 31);
        let b = stream(state.policy(), 41);
        let ordinary = encode_membership(&state, MembershipValues::utf8(["a"]), false);
        let empty_str = encode_membership(&state, MembershipValues::utf8([""]), false);
        let upper = encode_membership(&state, MembershipValues::utf8(["z"]), true);
        let zero = ProducerSequence::new(0);
        let one = ProducerSequence::new(1);
        assert_eq!(
            state.submit(a, zero, ordinary.clone()).unwrap(),
            (
                BackendReductionApply::Applied {
                    version: LogicalVersion::FIRST
                },
                None
            )
        );
        assert_eq!(
            state.submit(a, one, empty_str.clone()).unwrap(),
            (
                BackendReductionApply::Applied {
                    version: LogicalVersion::new(2)
                },
                None
            )
        );
        assert_eq!(
            state.submit(b, zero, upper).unwrap(),
            (
                BackendReductionApply::Applied {
                    version: LogicalVersion::new(3)
                },
                None
            )
        );
        assert_eq!(
            state.submit(a, one, empty_str).unwrap(),
            (BackendReductionApply::Duplicate, None)
        );
        assert_eq!(
            state.submit(a, zero, ordinary.clone()).unwrap(),
            (BackendReductionApply::Stale, None)
        );
        assert_eq!(
            state.submit(a, one, ordinary.clone()),
            Err(BackendReductionStateError::ReplayConflict)
        );
        assert_eq!(
            state.submit(a, ProducerSequence::new(2), ordinary).unwrap(),
            (BackendReductionApply::SequenceAdvancedEqual, None)
        );
        assert!(state.latest_snapshot().is_none());
        let completed = state.prepare_bounded_completion(false).unwrap().unwrap();
        let expected = ValueDomainDelta::new(MembershipValues::utf8(["", "a", "z"]), true);
        let artifact = completed.artifact.unwrap();
        assert_eq!(artifact.logical_version(), LogicalVersion::FIRST);
        assert_eq!(
            artifact.domain(),
            &BackendReducedLogicalDomain::Membership(expected.clone())
        );
        assert_eq!(
            completed.coordinator,
            Some(RuntimeFilterFeedbackDomain::Exact(expected))
        );
        assert!(!state.bounded_membership_sealed());
        state.publish_bounded_completion();
        assert!(state.bounded_membership_sealed());
    }

    #[test]
    fn bounded_membership_discards_rejected_candidates_with_or_without_growth() {
        use crate::runtime_filter::participant::RuntimeFilterMemoryDelivery;
        use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
        use novarocks_memory::{
            AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
        };
        use std::alloc::{GlobalAlloc, Layout, System};

        struct Backing<'a>(&'a AttributingAllocator<System>, *mut u8, Layout);
        impl Drop for Backing<'_> {
            fn drop(&mut self) {
                // SAFETY: the guard owns this allocation with its original layout.
                unsafe { self.0.dealloc(self.1, self.2) }
            }
        }

        // Unit tests use the system allocator. Inject one genuinely attributed
        // allocation alongside the prepared candidate to reject publication.
        let limit = ATTRIBUTION_THRESHOLD_BYTES as u64;
        let manager = LocalMemoryManager::for_worker(limit * 4, 0, limit).unwrap();
        let allocator = AttributingAllocator::new(System);
        let reject =
            |state: &mut BackendReductionState, stream, sequence, encoded, first_stream| {
                let allocation_bytes = ATTRIBUTION_THRESHOLD_BYTES * 2;
                let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
                let scope = query
                    .open_memory_context(
                        &std::sync::Arc::new(AttemptMemoryLimit::new()),
                        MemoryConsumer::Named("RuntimeFilter"),
                    )
                    .unwrap();
                let delivery = RuntimeFilterMemoryDelivery::for_context(scope.clone());
                let failure = delivery.prepare(|| {
                    let candidate = state.prepare(stream, sequence, encoded, false)?;
                    assert_eq!(candidate.replay_growth.is_some(), first_stream);
                    let layout = Layout::from_size_align(allocation_bytes, 8).unwrap();
                    // SAFETY: layout is valid and the guard takes ownership of the allocation.
                    let pointer = unsafe { allocator.alloc(layout) };
                    assert!(!pointer.is_null());
                    Ok::<_, BackendReductionStateError>((
                        candidate,
                        Backing(&allocator, pointer, layout),
                    ))
                });
                assert!(failure.is_err());
                assert!(scope.check_limit().is_err());
                assert_eq!(allocator.snapshot().live_bytes, 0);
            };

        let mut state = bounded_membership(
            &DataType::Int32,
            BoundedMembershipLimits {
                artifact_budget: Some(4096),
                accepts_empty_artifact: true,
                coordinator_budget: None,
            },
        );
        let a = stream(state.policy(), 31);
        let b = stream(state.policy(), 41);
        let zero = ProducerSequence::new(0);
        let one = ProducerSequence::new(1);
        let encoded = encode_membership(&state, MembershipValues::int32([1]), false);
        reject(&mut state, a, zero, encoded.clone(), true);
        assert_eq!(state.version, None);
        assert!(state.streams.is_empty());
        assert!(state.prepare_bounded_completion(false).unwrap().is_none());
        state.submit(a, zero, encoded).unwrap();

        let same_capacity = encode_membership(&state, MembershipValues::int32([2]), false);
        reject(&mut state, a, one, same_capacity, false);
        let grows_membership = encode_membership(&state, MembershipValues::int32(2..70), false);
        reject(&mut state, b, zero, grows_membership, false);
        assert_eq!(state.version, Some(LogicalVersion::FIRST));
        assert_eq!(state.streams.len(), 1);

        let retry = encode_membership(&state, MembershipValues::int32([70]), false);
        state.submit(a, one, retry).unwrap();
        let retry = encode_membership(&state, MembershipValues::int32([71]), false);
        state.submit(b, zero, retry).unwrap();
        let artifact = state
            .prepare_bounded_completion(false)
            .unwrap()
            .unwrap()
            .artifact
            .unwrap();
        assert_eq!(
            artifact.domain(),
            &BackendReducedLogicalDomain::Membership(ValueDomainDelta::new(
                MembershipValues::int32([1, 70, 71]),
                false
            ))
        );
    }

    #[test]
    fn bounded_membership_keeps_complete_coordinator_bounds_after_be_and_exact_overflow() {
        let feedback_budget = 192;
        let mut state = bounded_membership(
            &DataType::Int32,
            BoundedMembershipLimits {
                artifact_budget: Some(512),
                accepts_empty_artifact: true,
                coordinator_budget: Some(feedback_budget),
            },
        );
        let a = stream(state.policy(), 31);
        let b = stream(state.policy(), 41);
        let zero = ProducerSequence::new(0);
        let one = ProducerSequence::new(1);
        let first = encode_membership(&state, MembershipValues::int32([-50]), false);
        state.submit(a, zero, first).unwrap();
        let bulk = encode_membership(&state, MembershipValues::int32(0..200), true);
        state.submit(b, zero, bulk).unwrap();
        let last = encode_membership(&state, MembershipValues::int32([220]), false);
        state.submit(a, one, last).unwrap();
        let completed = state.prepare_bounded_completion(false).unwrap().unwrap();
        assert!(completed.artifact_over_limit);
        assert!(completed.artifact.is_none());
        let oracle = RuntimeFilterFeedbackDomain::project(
            &ValueDomainDelta::new(MembershipValues::int32([-50, 0, 220]), true),
            feedback_budget,
        )
        .unwrap();
        let RuntimeFilterFeedbackDomain::Exact(_) = oracle else {
            panic!("small controls must fit");
        };
        let oracle = RuntimeFilterFeedbackDomain::project(
            &ValueDomainDelta::new(MembershipValues::int32((-50..200).chain([220])), true),
            feedback_budget,
        )
        .unwrap();
        assert!(matches!(
            oracle,
            RuntimeFilterFeedbackDomain::EnclosingRange { .. }
        ));
        assert_eq!(completed.coordinator, Some(oracle));
        let interior = encode_membership(&state, MembershipValues::int32([5]), false);
        assert_eq!(
            state.submit(b, one, interior).unwrap(),
            (BackendReductionApply::StreamAcceptedNoGlobalChange, None)
        );
    }

    #[test]
    fn bounded_membership_empty_demand_obeys_coordinator_artifact_budget() {
        let state = bounded_membership(
            &DataType::Int32,
            BoundedMembershipLimits {
                artifact_budget: None,
                accepts_empty_artifact: false,
                coordinator_budget: Some(6),
            },
        );
        assert!(state.prepare_bounded_completion(false).unwrap().is_none());
        let completed = state.prepare_bounded_completion(true).unwrap().unwrap();
        assert!(completed.artifact.is_none());
        assert!(!completed.artifact_over_limit);
        assert_eq!(
            completed.coordinator,
            Some(RuntimeFilterFeedbackDomain::All)
        );
    }
}
