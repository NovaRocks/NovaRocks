//! Backend-local reduction state over strict Execution contributions.
//!
//! The state deliberately accepts no Arrow data, scan facts, reader handles,
//! or evaluator results.  It owns only participant stream/replay state and
//! produces immutable Backend publication candidates.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use novarocks_execution::runtime_filter::{
    LogicalVersion, ProducerSequence, RuntimeFilterContribution as EncodedContribution,
    RuntimeFilterExecutionContract, RuntimeFilterProducerKind, RuntimeFilterReduction,
    contribution::{
        MembershipValues, OrderedTuple, RuntimeFilterContribution as TypedContribution,
        TopKSummary, ValueDomainDelta,
    },
    feedback_domain::RuntimeFilterFeedbackDomain,
};

use super::{
    BackendInstallPolicy, BackendInstallPolicyError, BackendProducerStreamIdentity,
    BackendReducedLogicalSnapshot, MembershipReducer, ReducerError,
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
    membership: Option<MembershipReducer>,
    bounded_membership: Option<BoundedMembershipReducer>,
    ordered: Option<OrderedTuple>,
    topk: BTreeMap<BackendProducerStreamIdentity, TopKSummary>,
    version: Option<LogicalVersion>,
}

pub(super) struct PreparedReduction {
    apply: BackendReductionApply,
    replay: Option<(BackendProducerStreamIdentity, StreamReplay)>,
    replay_growth: Option<HashMap<BackendProducerStreamIdentity, StreamReplay>>,
    membership: Option<ValueDomainDelta>,
    bounded_membership: Option<PreparedMembership>,
    ordered: Option<OrderedTuple>,
    topk: Option<BTreeMap<BackendProducerStreamIdentity, TopKSummary>>,
    snapshot: Option<BackendReducedLogicalSnapshot>,
}

impl PreparedReduction {
    fn new(apply: BackendReductionApply) -> Self {
        Self {
            apply,
            replay: None,
            replay_growth: None,
            membership: None,
            bounded_membership: None,
            ordered: None,
            topk: None,
            snapshot: None,
        }
    }
}

/// One immutable conclusion at the original CompleteOnce coverage point.
pub(super) struct BoundedMembershipCompletion {
    pub(super) artifact: Option<BackendReducedLogicalSnapshot>,
    pub(super) artifact_over_limit: bool,
    pub(super) coordinator: Option<RuntimeFilterFeedbackDomain>,
}

impl BackendReductionState {
    pub fn new(policy: BackendInstallPolicy) -> Result<Self, BackendReductionStateError> {
        let membership = match policy.producer().contract() {
            RuntimeFilterExecutionContract::Membership(schema) => Some(
                MembershipReducer::try_new(schema.data_type().clone(), schema.null_semantics())
                    .map_err(BackendReductionStateError::Reducer)?,
            ),
            RuntimeFilterExecutionContract::Ordered(_) => None,
        };
        Ok(Self {
            policy,
            streams: HashMap::new(),
            membership,
            bounded_membership: None,
            ordered: None,
            topk: BTreeMap::new(),
            version: None,
        })
    }

    pub(super) fn enable_bounded_membership(
        &mut self,
        limits: BoundedMembershipLimits,
    ) -> Result<(), BackendReductionStateError> {
        let (
            RuntimeFilterProducerKind::Membership,
            RuntimeFilterReduction::SetUnion,
            RuntimeFilterExecutionContract::Membership(schema),
        ) = (
            self.policy.producer().kind(),
            self.policy.producer().reduction(),
            self.policy.producer().contract(),
        )
        else {
            return Err(BackendReductionStateError::Reducer(
                ReducerError::TypeMismatch,
            ));
        };
        let bounded = BoundedMembershipReducer::new(schema.clone(), limits)
            .map_err(BackendReductionStateError::Reducer)?;
        self.membership = None;
        self.bounded_membership = Some(bounded);
        Ok(())
    }

    pub(super) fn accepted_batches(&self, stream: &BackendProducerStreamIdentity) -> u64 {
        self.streams.get(stream).map_or(0, |replay| replay.accepted)
    }

    pub(super) const fn is_bounded_membership(&self) -> bool {
        self.bounded_membership.is_some()
    }

    pub(super) fn bounded_membership_sealed(&self) -> bool {
        self.bounded_membership
            .as_ref()
            .is_some_and(BoundedMembershipReducer::sealed)
    }

    pub(super) fn prepare_bounded_completion(
        &self,
        exact_empty_membership: bool,
    ) -> Result<Option<BoundedMembershipCompletion>, BackendReductionStateError> {
        let reducer =
            self.bounded_membership
                .as_ref()
                .ok_or(BackendReductionStateError::Reducer(
                    ReducerError::TypeMismatch,
                ))?;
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
        self.bounded_membership
            .as_mut()
            .expect("only the bounded reducer seals a bounded completion")
            .publish_completion();
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn policy(&self) -> &BackendInstallPolicy {
        &self.policy
    }

    pub fn latest_snapshot(&self) -> Option<BackendReducedLogicalSnapshot> {
        if self.is_bounded_membership() {
            return None;
        }
        let version = self.version?;
        match self.policy.producer().contract() {
            RuntimeFilterExecutionContract::Membership(_) => {
                Some(BackendReducedLogicalSnapshot::membership(
                    self.policy.channel().channel_id(),
                    version,
                    self.membership
                        .as_ref()
                        .expect("membership contract owns reducer")
                        .domain()
                        .clone(),
                ))
            }
            RuntimeFilterExecutionContract::Ordered(_) => {
                Some(BackendReducedLogicalSnapshot::ordered_bound(
                    self.policy.channel().channel_id(),
                    version,
                    self.ordered.clone()?,
                ))
            }
        }
    }

    /// The initial reducer domain is known only after the authorized demand's
    /// entire producer coverage closes successfully.
    pub(super) fn completed_membership_snapshot(
        &self,
        empty_content_demand: bool,
    ) -> Option<BackendReducedLogicalSnapshot> {
        self.latest_snapshot().or_else(|| {
            if !empty_content_demand {
                return None;
            }
            Some(BackendReducedLogicalSnapshot::membership(
                self.policy.channel().channel_id(),
                LogicalVersion::FIRST,
                self.membership.as_ref()?.domain().clone(),
            ))
        })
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
            return Ok(PreparedReduction::new(outcome));
        }
        let mut prepared = PreparedReduction::new(BackendReductionApply::SequenceAdvancedEqual);
        if let Some(reducer) = &self.bounded_membership {
            let TypedContribution::Membership(delta) = decoded else {
                return Err(BackendReductionStateError::Reducer(
                    ReducerError::TypeMismatch,
                ));
            };
            if !reducer.retained_exact_keys() {
                // An accepted new sequence after loss of exact coverage
                // does not prove equality to the discarded logical set.
                prepared.apply = BackendReductionApply::StreamAcceptedNoGlobalChange;
            }
            prepared.bounded_membership = reducer
                .prepare(delta)
                .map_err(BackendReductionStateError::Reducer)?;
            if prepared
                .bounded_membership
                .as_ref()
                .is_some_and(PreparedMembership::changed)
            {
                prepared.apply = BackendReductionApply::Applied {
                    version: self.next_version()?,
                };
            }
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
                prepared.replay_growth = Some(next);
            }
            prepared.replay = Some((stream, next_replay));
            return Ok(prepared);
        }
        match (&decoded, self.policy.producer().kind()) {
            (TypedContribution::Membership(_), RuntimeFilterProducerKind::Membership)
            | (TypedContribution::FinalDomain(_), RuntimeFilterProducerKind::FinalDomain) => {
                let delta: &ValueDomainDelta = match &decoded {
                    TypedContribution::Membership(delta) => delta,
                    TypedContribution::FinalDomain(shard) => shard.domain(),
                    _ => unreachable!(),
                };
                let reducer = self
                    .membership
                    .as_ref()
                    .expect("membership contract owns reducer");
                let projection = reducer
                    .preflight(delta)
                    .map_err(BackendReductionStateError::Reducer)?;
                if projection.retained_growth() != 0 {
                    prepared.membership = Some(
                        reducer
                            .prepare_delta(delta)
                            .map_err(BackendReductionStateError::Reducer)?,
                    );
                }
            }
            (TypedContribution::OrderedBound(update), RuntimeFilterProducerKind::OrderedBound) => {
                prepared.ordered = self.prepare_tighter_bound(update.bound())?;
            }
            (TypedContribution::TopKSummary(summary), RuntimeFilterProducerKind::TopKSummary) => {
                let (topk, bound) = self.prepare_topk(stream, summary)?;
                prepared.topk = Some(topk);
                prepared.ordered = bound;
            }
            _ => return Err(BackendReductionStateError::OrderedContract),
        }
        if prepared.membership.is_some() || prepared.ordered.is_some() {
            let version = self.next_version()?;
            let channel = self.policy.channel().channel_id();
            prepared.snapshot = if let Some(domain) = &prepared.membership {
                Some(BackendReducedLogicalSnapshot::membership(
                    channel,
                    version,
                    domain.clone(),
                ))
            } else {
                prepared.ordered.as_ref().map(|bound| {
                    BackendReducedLogicalSnapshot::ordered_bound(channel, version, bound.clone())
                })
            };
            prepared.apply = BackendReductionApply::Applied { version };
        }
        // Reserve the collection, without installing a replay identity, so
        // the original Work can settle the backing before publication.
        if !self.streams.contains_key(&stream) {
            self.streams.reserve(1);
        }
        prepared.replay = Some((stream, next_replay));
        Ok(prepared)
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
        if let Some(domain) = prepared.membership {
            self.membership
                .as_mut()
                .expect("membership contract owns reducer")
                .publish_delta(domain);
        }
        if let Some(delta) = prepared.bounded_membership {
            self.bounded_membership
                .as_mut()
                .expect("bounded candidate belongs to bounded membership reducer")
                .apply(delta);
        }
        if let Some(bound) = prepared.ordered {
            self.ordered = Some(bound);
        }
        if let Some(topk) = prepared.topk {
            self.topk = topk;
        }
        if let BackendReductionApply::Applied { version } = prepared.apply {
            self.version = Some(version);
        }
        (prepared.apply, prepared.snapshot)
    }

    fn next_version(&self) -> Result<LogicalVersion, BackendReductionStateError> {
        self.version.map_or(Ok(LogicalVersion::FIRST), |version| {
            version
                .checked_next()
                .ok_or(BackendReductionStateError::VersionOverflow)
        })
    }

    fn prepare_tighter_bound(
        &self,
        incoming: &OrderedTuple,
    ) -> Result<Option<OrderedTuple>, BackendReductionStateError> {
        let RuntimeFilterExecutionContract::Ordered(contract) = self.policy.producer().contract()
        else {
            return Err(BackendReductionStateError::OrderedContract);
        };
        contract
            .validate_tuple(incoming)
            .map_err(|_| BackendReductionStateError::OrderedContract)?;
        let changed = self.ordered.as_ref().is_none_or(|current| {
            contract
                .compare(incoming, current)
                .is_ok_and(|order| order == Ordering::Less)
        });
        Ok(changed.then(|| incoming.clone()))
    }

    fn prepare_topk(
        &self,
        stream: BackendProducerStreamIdentity,
        incoming: &TopKSummary,
    ) -> Result<
        (
            BTreeMap<BackendProducerStreamIdentity, TopKSummary>,
            Option<OrderedTuple>,
        ),
        BackendReductionStateError,
    > {
        let RuntimeFilterExecutionContract::Ordered(order) = self.policy.producer().contract()
        else {
            return Err(BackendReductionStateError::OrderedContract);
        };
        let k = match self.policy.producer().reduction() {
            novarocks_execution::runtime_filter::RuntimeFilterReduction::MergeTopKSummary {
                k,
                ..
            } => k,
            _ => return Err(BackendReductionStateError::OrderedContract),
        };
        if incoming.contract_digest() != order.digest() || incoming.candidates().len() > k as usize
        {
            return Err(BackendReductionStateError::OrderedContract);
        }
        if let Some(previous) = self.topk.get(&stream) {
            validate_topk_transition(order, k, previous.candidates(), incoming.candidates())?;
        }
        // Validate and derive the aggregate from a prospective map first. A
        // rejected contribution must not consume either its stream sequence or
        // the stream's last accepted summary.
        let mut next_topk = self.topk.clone();
        next_topk.insert(stream, incoming.clone());
        let mut candidates = next_topk
            .values()
            .flat_map(|summary| summary.candidates().iter().cloned())
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| order.compare(left, right).unwrap_or(Ordering::Equal));
        let rank = usize::try_from(k)
            .map_err(|_| BackendReductionStateError::OrderedContract)?
            .saturating_sub(1);
        let bound = match candidates.get(rank) {
            Some(bound) => self.prepare_tighter_bound(bound)?,
            None => None,
        };
        Ok((next_topk, bound))
    }
}

fn validate_topk_transition(
    order: &novarocks_execution::runtime_filter::contribution::RuntimeOrderContract,
    k: u32,
    previous: &[OrderedTuple],
    next: &[OrderedTuple],
) -> Result<(), BackendReductionStateError> {
    if next.len() < previous.len() {
        return Err(BackendReductionStateError::OrderedContract);
    }
    if next.len() < k as usize {
        let mut next_index = 0;
        for previous_candidate in previous {
            loop {
                let Some(next_candidate) = next.get(next_index) else {
                    return Err(BackendReductionStateError::OrderedContract);
                };
                match order
                    .compare(next_candidate, previous_candidate)
                    .map_err(|_| BackendReductionStateError::OrderedContract)?
                {
                    Ordering::Less => next_index += 1,
                    Ordering::Equal => {
                        next_index += 1;
                        break;
                    }
                    Ordering::Greater => return Err(BackendReductionStateError::OrderedContract),
                }
            }
        }
    } else if next.iter().zip(previous).any(|(next, previous)| {
        matches!(
            order.compare(next, previous),
            Ok(Ordering::Greater) | Err(_)
        )
    }) {
        return Err(BackendReductionStateError::OrderedContract);
    }
    Ok(())
}

fn contribution_digest(contribution: &TypedContribution) -> [u8; 32] {
    match contribution {
        TypedContribution::Membership(delta) => delta.fingerprint(),
        TypedContribution::OrderedBound(update) => update.replay_digest(),
        TypedContribution::TopKSummary(summary) => summary.replay_digest(),
        TypedContribution::FinalDomain(shard) => shard.replay_digest(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::DataType;
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime_filter::{
        LogicalVersion, PartitionId, ProducerSequence, RuntimeFilterBindingId,
        RuntimeFilterChannelId, RuntimeFilterContribution, RuntimeFilterContributionKind,
        RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
        RuntimeFilterProducerContract,
        contribution::{
            ContributionCodecExpectation, MembershipValues, OrderedScalar, OrderedTuple,
            RuntimeFilterContribution as TypedContribution, RuntimeOrderContract, RuntimeOrderKey,
            RuntimeTopKSummaryContract, TopKSummary, encode_contribution,
        },
    };

    use super::*;
    use crate::runtime_filter::domain::{
        BackendCoverage, BackendCoverageWitnessId, BackendParticipantIdentity,
        BackendReducedLogicalDomain,
    };

    const CONTRIBUTION_BUDGET: usize = 4096;

    fn topk_policy(k: u32) -> (BackendInstallPolicy, Arc<RuntimeOrderContract>) {
        let order = Arc::new(RuntimeOrderContract::new(
            [RuntimeOrderKey::new(DataType::Int64)],
            [0xA1; 32],
        ));
        let producer = RuntimeFilterProducerContract::top_k_summary(
            RuntimeFilterBindingId::new(7),
            RuntimeFilterChannelId::new(11),
            k,
            RuntimeFilterExecutionContract::Ordered(Arc::clone(&order).into()),
        )
        .expect("TopK producer contract is valid");
        let policy = BackendInstallPolicy::new(
            BackendParticipantIdentity::new(UniqueId::new(17, 19), 23),
            producer,
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            CONTRIBUTION_BUDGET,
        )
        .expect("Backend install policy is valid");
        (policy, order)
    }

    fn stream(policy: &BackendInstallPolicy, fragment: i64) -> BackendProducerStreamIdentity {
        BackendProducerStreamIdentity::new(
            policy.channel(),
            UniqueId::new(fragment, fragment + 1),
            PartitionId::new(0),
        )
    }

    fn tuple(value: i64) -> OrderedTuple {
        OrderedTuple::new([Some(OrderedScalar::Int64(value))])
    }

    fn contribution(
        order: &RuntimeOrderContract,
        contract_k: u32,
        values: impl IntoIterator<Item = i64>,
    ) -> RuntimeFilterContribution {
        let contract = RuntimeTopKSummaryContract::new(order.clone(), contract_k, order.digest());
        let summary = TopKSummary::try_new(&contract, values.into_iter().map(tuple))
            .expect("test contribution is canonical");
        let encoded = encode_contribution(
            &TypedContribution::top_k_summary(summary),
            ContributionCodecExpectation::TopKSummary(&contract),
            CONTRIBUTION_BUDGET,
        )
        .expect("test contribution fits its budget");
        RuntimeFilterContribution::new(
            RuntimeFilterContributionKind::TopKSummary,
            *encoded.schema_digest(),
            encoded.into_parts().1,
        )
    }

    fn ordered_bound(snapshot: BackendReducedLogicalSnapshot) -> i64 {
        match snapshot.domain() {
            BackendReducedLogicalDomain::OrderedBound(bound) => match bound.values() {
                [Some(OrderedScalar::Int64(value))] => *value,
                actual => panic!("expected one Int64 ordered bound, got {actual:?}"),
            },
            actual => panic!("expected ordered bound snapshot, got {actual:?}"),
        }
    }

    #[test]
    fn topk_reduction_waits_for_k_then_tightens_the_global_bound() {
        let (policy, order) = topk_policy(2);
        let first = stream(&policy, 31);
        let second = stream(&policy, 41);
        let mut state = BackendReductionState::new(policy).expect("valid TopK state");

        let (outcome, snapshot) = state
            .submit(
                first,
                ProducerSequence::new(0),
                contribution(&order, 2, [3]),
            )
            .expect("first shard is accepted");
        assert_eq!(outcome, BackendReductionApply::SequenceAdvancedEqual);
        assert!(
            snapshot.is_none(),
            "fewer than K candidates must not publish"
        );

        let (outcome, snapshot) = state
            .submit(
                second,
                ProducerSequence::new(0),
                contribution(&order, 2, [7]),
            )
            .expect("second shard reaches K");
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::FIRST
            }
        );
        assert_eq!(ordered_bound(snapshot.expect("K candidates publish")), 7);

        let (outcome, snapshot) = state
            .submit(
                first,
                ProducerSequence::new(1),
                contribution(&order, 2, [2, 3]),
            )
            .expect("monotonic shard replacement is accepted");
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::new(2)
            }
        );
        assert_eq!(
            ordered_bound(snapshot.expect("a tighter global bound publishes")),
            3
        );
    }

    #[test]
    fn topk_reduction_tracks_duplicate_stale_and_equal_replay_without_publication() {
        let (policy, order) = topk_policy(2);
        let stream = stream(&policy, 31);
        let initial = contribution(&order, 2, [3, 7]);
        let mut state = BackendReductionState::new(policy).expect("valid TopK state");

        let (outcome, snapshot) = state
            .submit(stream, ProducerSequence::new(0), initial.clone())
            .expect("initial summary is accepted");
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::FIRST
            }
        );
        assert_eq!(ordered_bound(snapshot.expect("initial bound publishes")), 7);

        assert_eq!(
            state
                .submit(stream, ProducerSequence::new(0), initial.clone())
                .expect("identical replay is accepted"),
            (BackendReductionApply::Duplicate, None)
        );
        assert_eq!(
            state
                .submit(stream, ProducerSequence::new(1), initial)
                .expect("new sequence with equal bound is accepted"),
            (BackendReductionApply::SequenceAdvancedEqual, None)
        );
        assert_eq!(
            state
                .submit(
                    stream,
                    ProducerSequence::new(0),
                    contribution(&order, 2, [2, 3])
                )
                .expect("older sequence is ignored"),
            (BackendReductionApply::Stale, None)
        );
        assert_eq!(
            ordered_bound(
                state
                    .latest_snapshot()
                    .expect("published snapshot is retained")
            ),
            7
        );
    }

    #[test]
    fn topk_reduction_rejects_invalid_contributions_without_consuming_stream_state() {
        let (policy, order) = topk_policy(2);
        let stream = stream(&policy, 31);
        let mut state = BackendReductionState::new(policy.clone()).expect("valid TopK state");

        let overfull = contribution(&order, 3, [1, 2, 3]);
        assert!(matches!(
            state.submit(stream, ProducerSequence::new(0), overfull),
            Err(BackendReductionStateError::Install(
                BackendInstallPolicyError::ContributionDecodeFailed(_)
            ))
        ));

        let first = contribution(&order, 2, [2]);
        assert_eq!(
            state
                .submit(stream, ProducerSequence::new(0), first.clone())
                .expect("rejected contribution did not consume sequence"),
            (BackendReductionApply::SequenceAdvancedEqual, None)
        );

        let digest_mismatch = RuntimeFilterContribution::from_shared(
            RuntimeFilterContributionKind::TopKSummary,
            [0xF1; 32],
            first.canonical_bytes().clone(),
        );
        assert!(matches!(
            state.submit(stream, ProducerSequence::new(1), digest_mismatch),
            Err(BackendReductionStateError::Install(
                BackendInstallPolicyError::ContributionDigestMismatch
            ))
        ));

        let replay_conflict = contribution(&order, 2, [1]);
        assert_eq!(
            state.submit(stream, ProducerSequence::new(0), replay_conflict),
            Err(BackendReductionStateError::ReplayConflict)
        );
        let (outcome, snapshot) = state
            .submit(
                stream,
                ProducerSequence::new(1),
                contribution(&order, 2, [1, 2]),
            )
            .expect("valid next sequence remains admissible");
        assert_eq!(
            outcome,
            BackendReductionApply::Applied {
                version: LogicalVersion::FIRST
            }
        );
        assert_eq!(ordered_bound(snapshot.expect("valid summary publishes")), 2);

        assert_eq!(
            state.submit(
                stream,
                ProducerSequence::new(2),
                contribution(&order, 2, [2, 3])
            ),
            Err(BackendReductionStateError::OrderedContract)
        );
        assert_eq!(
            state
                .submit(
                    stream,
                    ProducerSequence::new(2),
                    contribution(&order, 2, [1, 2])
                )
                .expect("rejected non-monotonic replacement did not consume sequence"),
            (BackendReductionApply::SequenceAdvancedEqual, None)
        );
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
        let policy = BackendInstallPolicy::new(
            BackendParticipantIdentity::new(UniqueId::new(17, 19), 23),
            producer,
            BackendCoverage::witness(BackendCoverageWitnessId::new(29)),
            CONTRIBUTION_BUDGET,
        )
        .unwrap();
        let mut state = BackendReductionState::new(policy).unwrap();
        state.enable_bounded_membership(limits).unwrap();
        state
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
