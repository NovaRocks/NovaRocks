//! FE attempt-local admission state for terminal runtime-filter feedback.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::query_execution::attempt_runtime_filter_facts::feedback_supports_bounds;
use novarocks_cluster_types::UniqueId;
#[cfg(test)]
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::DynamicFilterSnapshot;
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Domain, MAX_CONNECTOR_VALUE_BYTES,
    MAX_VALUE_SET_DISCRETE_VALUES, MAX_VALUE_SET_RANGES, Range, TupleDomain, ValueSet,
};
use novarocks_execution::runtime_filter::contribution::MembershipValues;
use novarocks_execution::runtime_filter::feedback_domain::{
    RuntimeFilterFeedbackDomain, enclosing_bounds, supports_enclosing_bounds,
};

use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use crate::query_execution::attempt_initialization::DeferredScopeBinding;
use crate::query_execution::split_assignment::ScanNodeKey;

use super::install_encoder::{
    CoordinatorRuntimeFilterFeedbackDeclaration, CoordinatorRuntimeFilterFeedbackWaitEligibility,
};

mod required_scope;
use required_scope::{RequiredScopeFeedback, decode_presence};

#[derive(Default)]
struct FeedbackState {
    closed: bool,
    channels: BTreeMap<u32, ChannelState>,
    pending_scope_observers: BTreeMap<(u32, ScanNodeKey), Arc<RequiredScopeFeedback>>,
}

struct ChannelState {
    contract_digest: [u8; 32],
    max_encoded_domain_bytes: usize,
    data_type: arrow::datatypes::DataType,
    publisher: TaskIdentity,
    scan_bindings: BTreeSet<(ScanNodeKey, u32)>,
    wait_eligible: bool,
    content_demand: bool,
    required_scope_scans: BTreeSet<ScanNodeKey>,
    required_scope_observers: Vec<Arc<RequiredScopeFeedback>>,
    required_scope_outcome: Option<bool>,
    scan_type: Option<(ConnectorValueType, bool)>,
    // Preserve the original terminal bytes for replay. Only the bound
    // predicate can release the wait or restrict a subsequent split batch.
    projection: Option<Arc<Domain>>,
    terminal: Option<TaskFeedbackOutcome>,
}

/// Pure channel mapping. Required-scope observers are attached by the
/// activation owner only after the original cancellation check.
pub(crate) struct PreparedFeedback {
    channels: BTreeMap<u32, ChannelState>,
    required: BTreeSet<(u32, ScanNodeKey)>,
}

impl PreparedFeedback {
    pub(crate) fn new(
        declaration: &CoordinatorRuntimeFilterFeedbackDeclaration,
        resolve_task: impl FnMut(UniqueId) -> Option<TaskIdentity>,
    ) -> Result<Self, String> {
        let channels = channel_states(declaration, resolve_task)?;
        let required = channels
            .iter()
            .flat_map(|(id, channel)| {
                channel
                    .required_scope_scans
                    .iter()
                    .map(move |scan| (*id, *scan))
            })
            .collect();
        Ok(Self { channels, required })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }
}

/// A query-owned feedback admission gate without process-global registration.
pub(crate) struct RuntimeFilterFeedbackState {
    execution_id: QueryExecutionId,
    state: Mutex<FeedbackState>,
}

/// Admission dispositions that preserve the distinction between an accepted
/// feedback update and an untrusted nonterminal carrier that was fenced before
/// it could alter any query-local state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeFilterFeedbackAdmission {
    Applied,
    IgnoredForeignQuery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InitialSplitFeedbackWait {
    Pending,
    Ready,
    IneligibleCycle,
}

impl RuntimeFilterFeedbackState {
    pub(crate) fn empty(execution_id: QueryExecutionId) -> Self {
        Self {
            execution_id,
            state: Mutex::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        declaration: CoordinatorRuntimeFilterFeedbackDeclaration,
    ) -> Result<Self, String> {
        let state = Self::empty(execution_id);
        let manifest = declaration
            .channels()
            .map(|c| {
                (
                    c.publisher.task_key,
                    state.test_task(c.publisher.worker_process_id),
                )
            })
            .collect::<BTreeMap<_, _>>();
        state.install(PreparedFeedback::new(&declaration, |key| {
            manifest.get(&key).copied()
        })?)?;
        Ok(state)
    }

    #[cfg(test)]
    fn test_task(&self, process: WorkerProcessId) -> TaskIdentity {
        use novarocks_execution_types::{StageId, TaskId};
        TaskIdentity::new(
            self.execution_id,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        )
    }

    /// Create the original attempt initializer's deferred source endpoint. The
    /// final scheduling declaration must confirm the same channel and scan.
    pub(crate) const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub(crate) fn bind_required_scope(
        &self,
        channel_id: u32,
        scan: ScanNodeKey,
    ) -> Result<DeferredScopeBinding, String> {
        let mut state = self.state.lock().expect("runtime filter feedback state");
        let key = (channel_id, scan);
        if state.closed || state.channels.contains_key(&channel_id) {
            return Err("cannot bind an aggregate group scope after feedback setup".into());
        }
        let std::collections::btree_map::Entry::Vacant(entry) =
            state.pending_scope_observers.entry(key)
        else {
            return Err("required aggregate group scope scan is already bound".into());
        };
        let observer = Arc::new(RequiredScopeFeedback::new());
        entry.insert(Arc::clone(&observer));
        Ok(DeferredScopeBinding::new(self.execution_id, scan, observer))
    }

    /// Close and installation compete for the same original observers.
    pub(crate) fn install(&self, prepared: PreparedFeedback) -> Result<(), String> {
        let mut state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return Err("cannot configure closed runtime filter feedback state".into());
        }
        if state
            .channels
            .values()
            .any(|channel| !channel.required_scope_scans.is_empty())
        {
            return Err("cannot replace an installed required aggregate group scope".into());
        }
        let PreparedFeedback {
            mut channels,
            required: expected,
        } = prepared;
        if !expected.iter().eq(state.pending_scope_observers.keys()) {
            return Err(
                "required aggregate group scope declaration differs from prepared scans".into(),
            );
        }
        for ((id, _), observer) in std::mem::take(&mut state.pending_scope_observers) {
            channels
                .get_mut(&id)
                .expect("checked channel")
                .required_scope_observers
                .push(observer);
        }
        state.channels = channels;
        Ok(())
    }

    pub(crate) fn close(&self) {
        let mut state = self.state.lock().expect("runtime filter feedback state");
        state.closed = true;
        let mut observers = std::mem::take(&mut state.pending_scope_observers)
            .into_values()
            .collect::<Vec<_>>();
        for channel in state.channels.values_mut() {
            observers.append(&mut channel.required_scope_observers);
        }
        drop(state);
        for observer in observers {
            observer.close();
        }
    }

    /// Snapshot the currently admitted domains for one connector scan.  A
    /// channel that is still pending (or that reported unavailable) widens to
    /// `all`; therefore this method is an optimization boundary and can never
    /// make a source omit a file merely because feedback was delayed.
    pub(crate) fn snapshot_for_scan<C: Clone + Ord + std::fmt::Debug>(
        &self,
        scan: ScanNodeKey,
        bindings: &[(u32, C)],
    ) -> DynamicFilterSnapshot<C> {
        let state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return DynamicFilterSnapshot::all_complete();
        }

        let mut selected = Vec::new();
        let mut complete = true;
        for (binding_id, column) in bindings {
            let Some(channel) = state
                .channels
                .values()
                .find(|channel| channel.scan_bindings.contains(&(scan, *binding_id)))
            else {
                continue;
            };
            complete &= channel.is_terminal();
            let Some(domain) = channel.projection.as_ref() else {
                continue;
            };
            if channel.content_demand && domain.is_none() {
                return DynamicFilterSnapshot::empty_content_demand();
            }
            selected.push((column, Arc::clone(domain)));
        }
        drop(state);
        // Copy and intersect potentially large connector value sets only
        // after taking an immutable view of the eligible channels.
        let mut domains: BTreeMap<C, Domain> = BTreeMap::new();
        for (column, projection) in selected {
            let domain = projection.as_ref();
            match domains.remove(column) {
                Some(existing) => match existing.intersect(domain) {
                    Ok(intersection) => {
                        domains.insert(column.clone(), intersection);
                    }
                    Err(_) => {
                        // A type mismatch cannot be a pruning authority.
                    }
                },
                None => {
                    domains.insert(column.clone(), domain.clone());
                }
            }
        }
        let predicate = TupleDomain::with_column_domains(domains)
            .expect("feedback declarations bind at most the connector tuple-domain limit");
        DynamicFilterSnapshot::new(predicate, complete)
    }

    /// Whether an initial source wait can still improve pruning. One usable
    /// exact/range domain is enough to start enumeration immediately, even if
    /// another channel remains pending; a terminal unavailable/`All` channel
    /// never becomes a pruning authority.
    pub(crate) fn initial_split_feedback_wait(
        &self,
        scan: ScanNodeKey,
        bindings: impl IntoIterator<Item = u32>,
    ) -> InitialSplitFeedbackWait {
        let state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return InitialSplitFeedbackWait::Ready;
        }
        let bindings = bindings.into_iter().collect::<BTreeSet<_>>();
        let relevant = state.channels.values().filter(|channel| {
            bindings
                .iter()
                .any(|binding_id| channel.scan_bindings.contains(&(scan, *binding_id)))
        });
        let mut pending = false;
        let mut cyclic = false;
        for channel in relevant {
            if !channel.wait_eligible {
                cyclic = true;
                continue;
            }
            pending |= !channel.is_terminal();
            if channel.projection.is_some() {
                return InitialSplitFeedbackWait::Ready;
            }
        }
        if pending {
            InitialSplitFeedbackWait::Pending
        } else if cyclic {
            InitialSplitFeedbackWait::IneligibleCycle
        } else {
            InitialSplitFeedbackWait::Ready
        }
    }

    #[cfg(test)]
    fn is_initial_wait_blocked(
        &self,
        scan: ScanNodeKey,
        bindings: impl IntoIterator<Item = u32>,
    ) -> bool {
        self.initial_split_feedback_wait(scan, bindings) == InitialSplitFeedbackWait::Pending
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observed_predicate(&self, id: u32) -> &'static str {
        let state = self.state.lock().expect("runtime filter feedback state");
        let Some(channel) = state.channels.get(&id) else {
            return "closed";
        };
        if !channel.required_scope_scans.is_empty() {
            return "presence";
        }
        match &channel.projection {
            None if matches!(channel.terminal, Some(TaskFeedbackOutcome::Unavailable)) => {
                "unavailable"
            }
            None => "unconstrained",
            Some(domain) if domain.values().is_none() => "empty",
            Some(domain)
                if domain
                    .values()
                    .ranges()
                    .iter()
                    .all(|range| range.single_value().is_some()) =>
            {
                "discrete"
            }
            Some(_) => "range",
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observe_publishers(&self) {
        let state = self.state.lock().expect("runtime filter feedback state");
        let query = self.execution_id.query_id();
        for (&channel, value) in &state.channels {
            let task = value.publisher;
            tracing::info!(
                execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), self.execution_id.attempt_id().get()),
                worker = %task.worker_process_id(),stage=task.stage_id().get(),task=task.task_id().get(),channel,
                "{}",novarocks_observation_markers::RF_FEEDBACK_SELECTED,
            );
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observe_initial_split_feedback_wait(
        &self,
        scan: ScanNodeKey,
        outcome: &'static str,
    ) {
        let query = self.execution_id.query_id();
        let attempt = self.execution_id.attempt_id();
        tracing::info!(
            execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), attempt.get()),
            scan = %scan,
            outcome,
            "{}",
            novarocks_observation_markers::RF_SPLIT_INITIAL_WAIT_RESOLVED,
        );
    }

    #[cfg(test)]
    pub(crate) fn admit_task_feedback(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher_process: WorkerProcessId,
    ) -> Result<RuntimeFilterFeedbackAdmission, String> {
        self.admit_task_feedback_from(feedback, self.test_task(publisher_process))
            .map_err(|error| error.to_string())
    }

    pub(crate) fn admit_task_feedback_from(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher: TaskIdentity,
    ) -> Result<RuntimeFilterFeedbackAdmission, FeedbackAdmissionError> {
        if feedback.query_id() != self.execution_id.query_id() {
            return Ok(RuntimeFilterFeedbackAdmission::IgnoredForeignQuery);
        }
        if feedback.deployment_epoch() != self.execution_id.attempt_id().get() {
            return Err(FeedbackAdmissionError::ForeignAttempt);
        }
        let mut state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return Ok(RuntimeFilterFeedbackAdmission::Applied);
        }
        let channel = state
            .channels
            .get_mut(&feedback.channel_id())
            .ok_or("runtime filter feedback channel is not declared for this attempt")?;
        if *feedback.contract_digest() != channel.contract_digest {
            return Err(FeedbackAdmissionError::ContractDigest);
        }
        if channel.publisher != publisher {
            return Err("runtime filter feedback publisher is not authorized for this task".into());
        }
        let outcome = feedback.outcome();
        if !channel.required_scope_scans.is_empty() {
            let present = decode_presence(outcome, channel.max_encoded_domain_bytes)?;
            if let Some(previous) = channel.required_scope_outcome {
                return if previous == present {
                    Ok(RuntimeFilterFeedbackAdmission::Applied)
                } else {
                    Err("required aggregate group scope changed its terminal outcome".into())
                };
            }
            channel.required_scope_outcome = Some(present);
            let query = self.execution_id.query_id();
            let attempt = self.execution_id.attempt_id();
            tracing::info!(
                execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), attempt.get()),
                task = %publisher,
                channel = feedback.channel_id(),
                present,
                "{}",
                novarocks_observation_markers::MV_AGGREGATE_SCOPE_RESOLVED,
            );
            let observers = channel.required_scope_observers.clone();
            drop(state);
            for observer in observers {
                observer.observe(present);
            }
            return Ok(RuntimeFilterFeedbackAdmission::Applied);
        }
        if let Some(previous) = &channel.terminal {
            return if previous == outcome {
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            } else {
                Err("runtime filter feedback conflicts with the terminal outcome".into())
            };
        }
        let data_type = channel.data_type.clone();
        let limit = channel.max_encoded_domain_bytes;
        let (ty, null_safe) = channel
            .scan_type
            .ok_or("runtime filter feedback has no scan type")?;
        drop(state);
        let projection = match outcome {
            TaskFeedbackOutcome::CanonicalDomain(encoded) => {
                let domain = RuntimeFilterFeedbackDomain::decode(encoded, &data_type, limit)
                    .map_err(|error| error.to_string())?;
                connector_domain(&domain, ty, null_safe)?
            }
            _ => None,
        };
        let mut state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return Ok(RuntimeFilterFeedbackAdmission::Applied);
        }
        let channel = state
            .channels
            .get_mut(&feedback.channel_id())
            .expect("feedback installation remains fixed until close");
        if let Some(previous) = &channel.terminal {
            return if previous == outcome {
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            } else {
                Err("runtime filter feedback conflicts with the terminal outcome".into())
            };
        }
        channel.projection = projection.map(Arc::new);
        channel.terminal = Some(outcome.clone());
        Ok(RuntimeFilterFeedbackAdmission::Applied)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FeedbackAdmissionError {
    ForeignAttempt,
    ContractDigest,
    Other(String),
}

impl From<String> for FeedbackAdmissionError {
    fn from(detail: String) -> Self {
        Self::Other(detail)
    }
}
impl From<&str> for FeedbackAdmissionError {
    fn from(detail: &str) -> Self {
        Self::Other(detail.into())
    }
}
impl std::fmt::Display for FeedbackAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ForeignAttempt => {
                "runtime filter feedback deployment epoch differs from active attempt"
            }
            Self::ContractDigest => {
                "runtime filter feedback contract digest differs from declaration"
            }
            Self::Other(detail) => detail,
        })
    }
}

use novarocks_coordinator_rpc::reads::TaskFeedbackOutcome;
pub use novarocks_coordinator_rpc::reads::TaskRuntimeFilterFeedback;

fn channel_states(
    declaration: &CoordinatorRuntimeFilterFeedbackDeclaration,
    mut resolve_task: impl FnMut(UniqueId) -> Option<TaskIdentity>,
) -> Result<BTreeMap<u32, ChannelState>, String> {
    let mut channels = BTreeMap::new();
    for channel in declaration.channels() {
        let publisher = resolve_task(channel.publisher.task_key)
            .ok_or("runtime filter feedback lacks its original producer task")?;
        if publisher.worker_process_id() != channel.publisher.worker_process_id {
            return Err("runtime filter feedback task belongs to a different process".into());
        }
        let data_type = if channel.required_scope_scans.is_empty() {
            let Some(binding) = channel.scan_bindings().first() else {
                return Err("runtime filter feedback declaration has no scan binding".into());
            };
            if channel.scan_bindings().iter().any(|candidate| {
                candidate.data_type != binding.data_type
                    || candidate.connector_type != binding.connector_type
                    || candidate.null_safe != binding.null_safe
            }) {
                return Err(
                    "runtime filter feedback channel binds incompatible scan value types".into(),
                );
            }
            binding.data_type.clone()
        } else {
            if !channel.scan_bindings().is_empty()
                || channel.content_demand
                || !matches!(
                    channel.wait_eligibility(),
                    CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible
                )
            {
                return Err(
                    "required aggregate group scope feedback lacks exclusive producer coverage"
                        .into(),
                );
            }
            arrow::datatypes::DataType::Boolean
        };
        channels.insert(
            channel.channel_id(),
            ChannelState {
                contract_digest: channel.contract_digest(),
                max_encoded_domain_bytes: usize::try_from(channel.max_encoded_domain_bytes())
                    .map_err(|_| "runtime filter feedback domain budget exceeds usize")?,
                data_type,
                publisher,
                scan_bindings: channel
                    .scan_bindings()
                    .iter()
                    .map(|binding| {
                        (
                            ScanNodeKey::new(binding.fragment_id, binding.plan_node_id),
                            binding.binding_id,
                        )
                    })
                    .collect(),
                wait_eligible: matches!(
                    channel.wait_eligibility(),
                    CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible
                ),
                content_demand: channel.content_demand,
                required_scope_scans: channel.required_scope_scans.clone(),
                required_scope_observers: Vec::new(),
                required_scope_outcome: None,
                scan_type: channel
                    .scan_bindings()
                    .first()
                    .map(|b| (b.connector_type, b.null_safe)),
                projection: None,
                terminal: None,
            },
        );
    }
    Ok(channels)
}

impl ChannelState {
    fn is_terminal(&self) -> bool {
        self.terminal.is_some() || self.required_scope_outcome.is_some()
    }
    #[cfg(test)]
    fn domain(&self) -> Option<&[u8]> {
        match &self.terminal {
            Some(TaskFeedbackOutcome::CanonicalDomain(bytes)) => Some(bytes),
            _ => None,
        }
    }
}

/// Build a conservative predicate once, widening only at known representation
/// boundaries. A malformed value or a mismatched binding is an admission error.
// Design: ADR-0417 (docs/adr/ADR-0417-collect-join-membership-by-task.md)
fn connector_domain(
    feedback: &RuntimeFilterFeedbackDomain,
    ty: ConnectorValueType,
    null_safe: bool,
) -> Result<Option<Domain>, String> {
    use RuntimeFilterFeedbackDomain::*;
    let null_allowed = match feedback {
        All => return Ok(None),
        Exact(values) => values.contains_null(),
        EnclosingRange { contains_null, .. } => *contains_null,
    };
    if null_allowed && !null_safe {
        return Err("non-null-safe runtime filter admitted a NULL key".into());
    }
    let bounds;
    let (low, high) = match feedback {
        All => unreachable!(),
        Exact(values) => {
            if values.values().is_empty() {
                return Ok(Some(if null_allowed {
                    Domain::only_null(ty)
                } else {
                    Domain::none(ty)
                }));
            }
            let Some(converted) = connector_values(values) else {
                return Ok(None);
            };
            if converted.iter().any(|value| value.value_type() != ty) {
                return Err("runtime filter values differ from the scan binding".into());
            }
            if converted.len() <= MAX_VALUE_SET_DISCRETE_VALUES.min(MAX_VALUE_SET_RANGES)
                && converted
                    .iter()
                    .all(|value| value.payload_bytes() <= MAX_CONNECTOR_VALUE_BYTES)
            {
                let set = ValueSet::of_values(ty, converted).map_err(|error| error.to_string())?;
                return Ok(Some(Domain::new(set, null_allowed)));
            }
            if !feedback_supports_bounds(ty) || !supports_enclosing_bounds(values.values()) {
                return Ok(None);
            }
            bounds =
                enclosing_bounds(values).ok_or("nonempty ordered membership has no extrema")?;
            (&bounds.0, &bounds.1)
        }
        EnclosingRange { lower, upper, .. } => (lower, upper),
    };
    if !feedback_supports_bounds(ty) {
        return Ok(None);
    }
    let (Some(mut low), Some(mut high)) = (connector_values(low), connector_values(high)) else {
        return Ok(None);
    };
    let lower = low.pop().ok_or("missing lower bound")?;
    let upper = high.pop().ok_or("missing upper bound")?;
    if lower.payload_bytes().max(upper.payload_bytes()) > MAX_CONNECTOR_VALUE_BYTES {
        return Ok(None);
    }
    let range = Range::try_new(ty, Bound::Inclusive(lower), Bound::Inclusive(upper))
        .map_err(|e| e.to_string())?;
    let set = ValueSet::of_ranges(ty, vec![range]).map_err(|e| e.to_string())?;
    Ok(Some(Domain::new(set, null_allowed)))
}

fn connector_values(
    values: &novarocks_execution::runtime_filter::contribution::ValueDomainDelta,
) -> Option<Vec<ConnectorValue>> {
    let values = match values.values() {
        MembershipValues::Boolean(values) => values
            .iter()
            .copied()
            .map(ConnectorValue::Boolean)
            .collect(),
        MembershipValues::Int8(values) => values
            .iter()
            .copied()
            .map(ConnectorValue::TinyInt)
            .collect(),
        MembershipValues::Int16(values) => values
            .iter()
            .copied()
            .map(ConnectorValue::SmallInt)
            .collect(),
        MembershipValues::Int32(values) => values
            .iter()
            .copied()
            .map(ConnectorValue::Integer)
            .collect(),
        MembershipValues::Int64(values) => {
            values.iter().copied().map(ConnectorValue::BigInt).collect()
        }
        MembershipValues::Float32(values) => values
            .iter()
            .map(|value| f32::from_bits(value.bits()))
            .map(ConnectorValue::Real)
            .collect(),
        MembershipValues::Float64(values) => values
            .iter()
            .map(|value| f64::from_bits(value.bits()))
            .map(ConnectorValue::Double)
            .collect(),
        MembershipValues::Utf8(values) => values
            .iter()
            .cloned()
            .map(Into::into)
            .map(ConnectorValue::Varchar)
            .collect(),
        MembershipValues::Date32(values) => {
            values.iter().copied().map(ConnectorValue::Date).collect()
        }
        MembershipValues::Timestamp {
            unit,
            timezone,
            values,
        } => match (unit, timezone.as_deref()) {
            (arrow::datatypes::TimeUnit::Millisecond, None) => values
                .iter()
                .copied()
                .map(ConnectorValue::TimestampMillis)
                .collect(),
            (arrow::datatypes::TimeUnit::Microsecond, None) => values
                .iter()
                .copied()
                .map(ConnectorValue::TimestampMicros)
                .collect(),
            (arrow::datatypes::TimeUnit::Nanosecond, None) => values
                .iter()
                .copied()
                .map(ConnectorValue::TimestampNanos)
                .collect(),
            (arrow::datatypes::TimeUnit::Microsecond, Some(zone))
                if zone.eq_ignore_ascii_case("UTC") =>
            {
                values
                    .iter()
                    .copied()
                    .map(ConnectorValue::TimestampTzMicros)
                    .collect()
            }
            (arrow::datatypes::TimeUnit::Nanosecond, Some(zone))
                if zone.eq_ignore_ascii_case("UTC") =>
            {
                values
                    .iter()
                    .copied()
                    .map(ConnectorValue::TimestampTzNanos)
                    .collect()
            }
            _ => return None,
        },
        MembershipValues::Decimal128 {
            precision,
            scale,
            values,
        } => values
            .iter()
            .map(|value| ConnectorValue::try_decimal(*value, *precision, *scale).ok())
            .collect::<Option<Vec<_>>>()?,
        // The feedback codec carries the relation key bytes but no temporal
        // declaration. Its row application retains the original typed scope.
        MembershipValues::Temporal { .. } => return None,
        MembershipValues::LargeInt(values) => values
            .iter()
            .map(|value| ConnectorValue::Fixed(value.to_be_bytes().into()))
            .collect(),
    };
    if values.iter().any(|value| {
        matches!(value, ConnectorValue::Real(value) if value.is_nan())
            || matches!(value, ConnectorValue::Double(value) if value.is_nan())
    }) {
        return None;
    }
    Some(values)
}

#[cfg(test)]
mod tests {
    mod original_feedback;
    use arrow::datatypes::DataType;
    use novarocks_cluster_types::{UniqueId, WorkerProcessId};
    use novarocks_execution::runtime_filter::contribution::ValueDomainDelta;
    use novarocks_execution_types::QueryId;
    use novarocks_rpc_codec::lifecycle::AttemptId;

    use super::super::install_encoder::{
        CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackPublisherOwner,
        CoordinatorRuntimeFilterFeedbackPublisherSlot, CoordinatorRuntimeFilterFeedbackScanBinding,
    };
    use super::*;

    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(11, 12),
            AttemptId::new(3).expect("valid attempt"),
        )
        .expect("valid execution id")
    }

    fn declaration(process: WorkerProcessId) -> CoordinatorRuntimeFilterFeedbackDeclaration {
        CoordinatorRuntimeFilterFeedbackDeclaration::new([
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 7,
                contract_digest: [9; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    task_key: novarocks_cluster_types::UniqueId::new(5, 7),
                    participant_id: 5,
                    worker_process_id: process,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                },
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type: DataType::Int64,
                    connector_type: novarocks_connector_types::ConnectorValueType::BigInt,
                    null_safe: false,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
        ])
        .expect("valid declaration")
    }

    #[test]
    fn required_scope_accepts_only_the_frozen_producer_and_never_changes_outcome() {
        use novarocks_execution_types::{StageId, TaskId};

        let execution = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let stage = StageId::new(1).unwrap();
        let original = TaskIdentity::new(execution, stage, TaskId::new(1).unwrap(), process);
        let other = TaskIdentity::new(execution, stage, TaskId::new(2).unwrap(), process);
        let scan = ScanNodeKey::new(2, 17);
        let key = UniqueId::new(12, 34);
        let mut channel = declaration(process).channels().next().unwrap().clone();
        channel.scan_bindings.clear();
        channel.required_scope_scans.insert(scan);
        channel.publisher.task_key = key;
        channel.publisher.owner = CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource;

        let state = RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap();
        let _original_binding = state.bind_required_scope(7, scan).unwrap();
        let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new([channel]).unwrap();
        let prepare = || {
            PreparedFeedback::new(&declaration, |candidate| {
                (candidate == key).then_some(original)
            })
            .unwrap()
        };
        // Computing a late mapping never claims the source observer. Close
        // still resolves that exact endpoint even if installation loses.
        {
            use crate::query_execution::attempt_initialization::AttemptScopePresence;
            let closed = RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap();
            let _binding = closed.bind_required_scope(7, scan).unwrap();
            let observer = closed.state.lock().unwrap().pending_scope_observers[&(7, scan)].clone();
            let late = prepare();
            assert!(observer.presence().is_none());
            closed.close();
            assert!(observer.presence().unwrap().is_err());
            assert!(closed.install(late).is_err());
            assert!(closed.state.lock().unwrap().channels.is_empty());
        }
        state.install(prepare()).unwrap();
        let empty = boolean_presence(execution, []);
        assert!(state.admit_task_feedback_from(&empty, other).is_err());
        assert!(
            state.state.lock().unwrap().channels[&7]
                .required_scope_outcome
                .is_none()
        );

        assert_eq!(
            state.admit_task_feedback_from(&empty, original),
            Ok(RuntimeFilterFeedbackAdmission::Applied)
        );
        assert_eq!(
            state.admit_task_feedback_from(&empty, original),
            Ok(RuntimeFilterFeedbackAdmission::Applied)
        );
        assert!(
            state
                .admit_task_feedback_from(&boolean_presence(execution, [true]), original)
                .is_err()
        );
        assert_eq!(
            state.state.lock().unwrap().channels[&7].required_scope_outcome,
            Some(false)
        );
    }

    #[test]
    fn optional_unavailability_never_resolves_required_scope_on_the_same_worker() {
        use novarocks_execution_types::{StageId, TaskId};
        let execution = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let scan = ScanNodeKey::new(2, 17);
        for task in [1, 2] {
            let state = RuntimeFilterFeedbackState::empty(execution);
            let _binding = state.bind_required_scope(7, scan).unwrap();
            let mut required = declaration(process).channels().next().unwrap().clone();
            let mut optional = required.clone();
            required.publisher.owner = CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource;
            required.scan_bindings.clear();
            required.required_scope_scans.insert(scan);
            optional.channel_id = 8;
            let original = state.test_task(process);
            let carrier = TaskIdentity::new(
                execution,
                StageId::new(1).unwrap(),
                TaskId::new(task).unwrap(),
                process,
            );
            optional.publisher.task_key = UniqueId::new(5, 6 + task as i64);
            let key = required.publisher.task_key;
            let prepared = PreparedFeedback::new(
                &CoordinatorRuntimeFilterFeedbackDeclaration::new([required, optional]).unwrap(),
                |id| Some(if id == key { original } else { carrier }),
            )
            .unwrap();
            state.install(prepared).unwrap();
            let mut envelope = task_envelope(execution, 8, [9; 32], Vec::new());
            envelope.kind = novarocks_proto::filter::RuntimeFilterEnvelopeKind::Unavailable as i32;
            state
                .admit_task_feedback_from(
                    &TaskRuntimeFilterFeedback::parse(&envelope).unwrap(),
                    carrier,
                )
                .unwrap();
            assert!(
                state.state.lock().unwrap().channels[&7]
                    .required_scope_outcome
                    .is_none()
            );
            state
                .admit_task_feedback_from(&boolean_presence(execution, [true]), original)
                .unwrap();
            assert_eq!(
                state.state.lock().unwrap().channels[&7].required_scope_outcome,
                Some(true)
            );
        }
    }

    fn boolean_presence(
        execution: QueryExecutionId,
        values: impl IntoIterator<Item = bool>,
    ) -> TaskRuntimeFilterFeedback {
        let encoded = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
            MembershipValues::boolean(values),
            false,
        ))
        .encode(64 * 1024)
        .unwrap();
        TaskRuntimeFilterFeedback::parse(&task_envelope(execution, 7, [9; 32], encoded)).unwrap()
    }

    fn exact(value: i64) -> Vec<u8> {
        RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
            MembershipValues::int64([value]),
            false,
        ))
        .encode(64 * 1024)
        .expect("canonical domain")
    }

    #[test]
    fn connector_feedback_preserves_smallint_and_timestamp_milliseconds() {
        assert_eq!(
            connector_values(&ValueDomainDelta::new(
                MembershipValues::int16([i16::MIN, i16::MAX]),
                false,
            )),
            Some(vec![
                ConnectorValue::SmallInt(i16::MIN),
                ConnectorValue::SmallInt(i16::MAX),
            ])
        );
        assert_eq!(
            connector_values(&ValueDomainDelta::new(
                MembershipValues::timestamp(
                    arrow::datatypes::TimeUnit::Millisecond,
                    None::<String>,
                    [-1_704_067_200_123, 1_704_067_200_123],
                ),
                false,
            )),
            Some(vec![
                ConnectorValue::TimestampMillis(-1_704_067_200_123),
                ConnectorValue::TimestampMillis(1_704_067_200_123),
            ])
        );
        assert_eq!(
            connector_values(&ValueDomainDelta::new(
                MembershipValues::timestamp(
                    arrow::datatypes::TimeUnit::Millisecond,
                    Some("UTC"),
                    [1],
                ),
                false,
            )),
            None
        );
    }

    #[test]
    fn admits_only_the_first_authorized_terminal_domain_for_the_active_attempt() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let first = exact(41);
        let feedback = TaskRuntimeFilterFeedback::parse(&task_envelope(
            execution_id,
            7,
            [9; 32],
            first.clone(),
        ))
        .expect("a legal envelope");

        state
            .admit_task_feedback(&feedback, process)
            .expect("first terminal domain is admitted");
        state
            .admit_task_feedback(&feedback, process)
            .expect("identical duplicate is idempotent");
        let conflicting =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id, 7, [9; 32], exact(42)))
                .expect("a legal envelope");
        let conflict = state
            .admit_task_feedback(&conflicting, process)
            .expect_err("a distinct terminal domain cannot replace the winner");
        assert!(conflict.contains("conflicts with the terminal outcome"));

        let state = state.state.lock().expect("feedback state");
        assert_eq!(state.channels[&7].domain(), Some(first.as_slice()));
        assert!(state.channels[&7].is_terminal());
    }

    #[test]
    fn only_the_selected_task_can_end_a_channel_as_unavailable() {
        use novarocks_execution_types::{StageId, TaskId};
        let execution = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution, declaration(process)).unwrap();
        let scan = ScanNodeKey::new(2, 17);
        let mut envelope = task_envelope(execution, 7, [9; 32], Vec::new());
        envelope.kind = novarocks_proto::filter::RuntimeFilterEnvelopeKind::Unavailable as i32;
        let report = TaskRuntimeFilterFeedback::parse(&envelope).unwrap();
        let other = TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(2).unwrap(),
            process,
        );
        assert!(state.admit_task_feedback_from(&report, other).is_err());
        assert!(state.is_initial_wait_blocked(scan, [7]));
        state.admit_task_feedback(&report, process).unwrap();
        state.admit_task_feedback(&report, process).unwrap();
        assert!(!state.is_initial_wait_blocked(scan, [7]));
        let changed =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution, 7, [9; 32], exact(41)))
                .unwrap();
        assert!(state.admit_task_feedback(&changed, process).is_err());
    }

    #[test]
    fn close_suppresses_late_active_feedback_without_reopening_the_channel() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let feedback =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id, 7, [9; 32], exact(41)))
                .expect("a legal envelope");
        state.close();
        state
            .admit_task_feedback(&feedback, process)
            .expect("closed state drops late feedback");
        let state = state.state.lock().expect("feedback state");
        assert!(state.closed);
        assert!(state.channels[&7].domain().is_none());
    }

    fn task_envelope(
        execution_id: QueryExecutionId,
        channel_id: u32,
        digest: [u8; 32],
        payload: Vec<u8>,
    ) -> novarocks_proto::filter::RuntimeFilterEnvelope {
        use novarocks_proto::filter;

        filter::RuntimeFilterEnvelope {
            kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
            query_id: Some(novarocks_proto::common::UniqueId {
                hi: execution_id.query_id().high(),
                lo: execution_id.query_id().low(),
            }),
            channel_id,
            deployment_epoch: execution_id.attempt_id().get(),
            route_identity: None,
            schema_digest: digest.to_vec(),
            payload,
            producer_open: None,
        }
    }

    #[test]
    fn wrong_attempt_and_digest_leave_the_channel_open_for_the_first_valid_winner() {
        let execution = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let valid = task_envelope(execution, 7, [9; 32], exact(41));
        let mut foreign = valid.clone();
        foreign.deployment_epoch += 1;
        for (invalid, expected) in [
            (foreign, FeedbackAdmissionError::ForeignAttempt),
            (
                task_envelope(execution, 7, [1; 32], exact(41)),
                FeedbackAdmissionError::ContractDigest,
            ),
        ] {
            let state = RuntimeFilterFeedbackState::new(execution, declaration(process)).unwrap();
            let feedback = TaskRuntimeFilterFeedback::parse(&invalid).unwrap();
            assert_eq!(
                state.admit_task_feedback_from(&feedback, state.test_task(process)),
                Err(expected)
            );
            {
                let locked = state.state.lock().unwrap();
                let channel = &locked.channels[&7];
                assert!(channel.domain().is_none() && !channel.is_terminal());
            }
            let good = TaskRuntimeFilterFeedback::parse(&valid).unwrap();
            assert_eq!(
                state.admit_task_feedback(&good, process),
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            );
            assert_eq!(
                state.state.lock().unwrap().channels[&7].domain(),
                Some(exact(41).as_slice())
            );
        }
    }

    #[test]
    fn the_task_carrier_is_authorized_by_the_process_that_ran_the_producing_task() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let domain = exact(41);
        let feedback = TaskRuntimeFilterFeedback::parse(&task_envelope(
            execution_id,
            7,
            [9; 32],
            domain.clone(),
        ))
        .expect("a legal envelope");

        let stranger = state
            .admit_task_feedback(
                &feedback,
                novarocks_cluster_types::testkit::worker_process_id(),
            )
            .expect_err("an undeclared process is not a publisher of this channel");
        assert!(
            stranger.contains("publisher is not authorized"),
            "{stranger}"
        );
        assert!(
            state.state.lock().expect("state").channels[&7]
                .domain()
                .is_none()
        );

        assert_eq!(
            state
                .admit_task_feedback(&feedback, process)
                .expect("the declared publisher is admitted"),
            RuntimeFilterFeedbackAdmission::Applied
        );
        assert_eq!(
            state.state.lock().expect("state").channels[&7].domain(),
            Some(domain.as_slice())
        );

        // The same fences the control-stream carrier applies still apply: a
        // digest that is not the declared contract's, and an attempt that is
        // not the active one.
        let wrong_digest =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id, 7, [1; 32], exact(41)))
                .expect("a legal envelope");
        let refused = state
            .admit_task_feedback(&wrong_digest, process)
            .expect_err("a foreign contract digest is refused");
        assert!(refused.contains("contract digest differs"), "{refused}");

        let foreign = QueryExecutionId::new(
            QueryId::new(99, 99),
            AttemptId::new(3).expect("valid attempt"),
        )
        .expect("valid execution id");
        let foreign_query =
            TaskRuntimeFilterFeedback::parse(&task_envelope(foreign, 7, [9; 32], exact(41)))
                .expect("a legal envelope");
        assert_eq!(
            state
                .admit_task_feedback(&foreign_query, process)
                .expect("ignore feedback for a different query"),
            RuntimeFilterFeedbackAdmission::IgnoredForeignQuery
        );
    }

    #[test]
    fn an_unavailable_task_envelope_closes_the_channel_without_a_domain() {
        use novarocks_proto::filter;

        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let mut envelope = task_envelope(execution_id, 7, [9; 32], Vec::new());
        envelope.kind = filter::RuntimeFilterEnvelopeKind::Unavailable as i32;
        let feedback = TaskRuntimeFilterFeedback::parse(&envelope).expect("a legal envelope");

        assert!(!state.state.lock().expect("state").channels[&7].is_terminal());
        state
            .admit_task_feedback(&feedback, process)
            .expect("an unavailable channel is admitted");
        let locked = state.state.lock().expect("state");
        assert!(locked.channels[&7].domain().is_none());
        assert!(locked.channels[&7].is_terminal());
    }

    #[test]
    fn a_task_envelope_this_carrier_cannot_mean_is_refused_rather_than_read_as_empty() {
        use novarocks_proto::filter;

        // Every field is required. An artifact envelope, a canonical domain
        // with no payload, or a digest of the wrong width is a disagreement
        // about the carrier, not a channel that reported nothing.
        let execution_id = execution_id();
        let mut artifact = task_envelope(execution_id, 7, [9; 32], vec![1]);
        artifact.kind = filter::RuntimeFilterEnvelopeKind::Artifact as i32;
        assert!(TaskRuntimeFilterFeedback::parse(&artifact).is_err());

        let empty_domain = task_envelope(execution_id, 7, [9; 32], Vec::new());
        let error = TaskRuntimeFilterFeedback::parse(&empty_domain)
            .expect_err("a canonical domain with no payload says nothing");
        assert!(error.contains("carries no payload"), "{error}");

        let mut short_digest = task_envelope(execution_id, 7, [9; 32], vec![1]);
        short_digest.schema_digest = vec![9; 16];
        assert!(TaskRuntimeFilterFeedback::parse(&short_digest).is_err());

        let mut no_query = task_envelope(execution_id, 7, [9; 32], vec![1]);
        no_query.query_id = None;
        assert!(TaskRuntimeFilterFeedback::parse(&no_query).is_err());
    }

    fn two_channels(
        data_type: DataType,
        connector_type: ConnectorValueType,
        null_safe: bool,
    ) -> (RuntimeFilterFeedbackState, WorkerProcessId, WorkerProcessId) {
        let execution_id = execution_id();
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let second = novarocks_cluster_types::testkit::worker_process_id();
        let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new([
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 7,
                contract_digest: [9; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    task_key: novarocks_cluster_types::UniqueId::new(5, 7),
                    participant_id: 5,
                    worker_process_id: first,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                },
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type,
                    connector_type,
                    null_safe,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 8,
                contract_digest: [8; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    task_key: novarocks_cluster_types::UniqueId::new(6, 8),
                    participant_id: 6,
                    worker_process_id: second,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                },
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 8,
                    data_type: DataType::Int64,
                    connector_type: novarocks_connector_types::ConnectorValueType::BigInt,
                    null_safe: false,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
        ])
        .expect("valid declaration");
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration).expect("state");
        (state, first, second)
    }

    #[test]
    fn initial_wait_stops_at_the_first_usable_domain() {
        let execution_id = execution_id();
        let (state, first, _) = two_channels(DataType::Int64, ConnectorValueType::BigInt, false);
        assert!(state.is_initial_wait_blocked(ScanNodeKey::new(2, 17), [7, 8]));
        let feedback =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id, 7, [9; 32], exact(41)))
                .expect("a legal envelope");
        state
            .admit_task_feedback(&feedback, first)
            .expect("usable domain");
        assert!(
            !state.is_initial_wait_blocked(ScanNodeKey::new(2, 17), [7, 8]),
            "a later pending channel must not delay the first usable domain"
        );
    }

    #[test]
    fn scan_and_wait_share_a_bound_predicate_while_the_other_channel_is_open() {
        let scan = ScanNodeKey::new(2, 17);
        let bind = &[(7, 10_u32), (8, 11)];
        let limit = MAX_VALUE_SET_DISCRETE_VALUES.min(MAX_VALUE_SET_RANGES);
        let message = |values: MembershipValues, nulls| {
            let domain = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(values, nulls));
            let encoded = domain.encode(64 * 1024).unwrap();
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id(), 7, [9; 32], encoded))
                .unwrap()
        };
        for nullable in [false, true] {
            for n in [0, limit, limit + 1] {
                let (state, first, _) =
                    two_channels(DataType::Int32, ConnectorValueType::Integer, nullable);
                let msg = message(
                    MembershipValues::int32((0..n).map(|v| 2 * v as i32 + 1)),
                    nullable,
                );
                state.admit_task_feedback(&msg, first).unwrap();
                assert!(!state.is_initial_wait_blocked(scan, [7, 8]));
                let read = state.snapshot_for_scan(scan, bind);
                assert_eq!(read, state.snapshot_for_scan(scan, bind));
                assert!(!read.is_complete() && !read.is_empty_content_demand());
                if n == 0 && !nullable {
                    assert!(read.current_predicate().is_none());
                    continue;
                }
                let domain = &read.current_predicate().domains().unwrap()[&10];
                assert_eq!(domain.null_allowed(), nullable);
                let contains = |x| {
                    domain
                        .values()
                        .contains_value(&ConnectorValue::Integer(x))
                        .unwrap()
                };
                assert_eq!(contains(2), n > limit);
                assert!(!contains(2 * n as i32));
                if n > 0 {
                    assert!(contains(1) && contains(2 * n as i32 - 1));
                } else {
                    assert!(domain.values().is_none());
                }
            }
        }
        let (state, first, second) =
            two_channels(DataType::Float32, ConnectorValueType::Real, false);
        let make = |offset| {
            message(
                MembershipValues::float32((0..=limit).map(|v| v as f32 + offset)),
                false,
            )
        };
        state.admit_task_feedback(&make(0.0), first).unwrap();
        assert!(state.is_initial_wait_blocked(scan, [7, 8]));
        assert!(
            state
                .snapshot_for_scan(scan, bind)
                .current_predicate()
                .is_all()
        );
        assert!(state.admit_task_feedback(&make(1.0), first).is_err());
        let second_msg =
            TaskRuntimeFilterFeedback::parse(&task_envelope(execution_id(), 8, [8; 32], exact(41)))
                .unwrap();
        state.admit_task_feedback(&second_msg, second).unwrap();
        assert!(!state.is_initial_wait_blocked(scan, [7, 8]));
        let read = state.snapshot_for_scan(scan, bind);
        assert!(read.is_complete());
        assert_eq!(read.current_predicate().domains().unwrap().len(), 1);
    }
}
