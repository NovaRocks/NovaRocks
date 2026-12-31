//! FE attempt-local admission state for terminal runtime-filter feedback.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use novarocks_cluster_types::UniqueId;
#[cfg(any(test, feature = "test-support"))]
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::DynamicFilterSnapshot;
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Domain, MAX_CONNECTOR_VALUE_BYTES,
    MAX_VALUE_SET_DISCRETE_VALUES, MAX_VALUE_SET_RANGES, Range, TupleDomain, ValueSet,
};
use novarocks_coordination::runtime_filter::facts::feedback_supports_bounds;

use novarocks_execution_types::feedback_domain::{
    RuntimeFilterFeedbackDomain, enclosing_bounds, supports_enclosing_bounds,
};

use novarocks_execution_types::filter_domain::{MembershipValues, ValueDomainDelta};
use novarocks_scalar_types::{TemporalType, TemporalValue};

use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::identity::TaskIdentity;

pub trait AttemptScopePresence: Send + Sync {
    fn presence(&self) -> Option<Result<ScopePresence, DistributedQueryError>>;
}

use crate::preparation::contract::DistributedQueryError;
use novarocks_coordination::split::supply::ScopePresence;
/// The required-scope observer is bound once for this scan and execution.
pub struct DeferredScopeBinding {
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    presence: Arc<dyn AttemptScopePresence>,
}

impl DeferredScopeBinding {
    pub const fn execution(&self) -> QueryExecutionId {
        self.execution
    }

    pub const fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub fn observer(&self) -> Arc<dyn AttemptScopePresence> {
        Arc::clone(&self.presence)
    }

    fn new(
        execution: QueryExecutionId,
        scan: ScanNodeKey,
        presence: Arc<dyn AttemptScopePresence>,
    ) -> Self {
        Self {
            execution,
            scan,
            presence,
        }
    }
}

use novarocks_coordination::split::ScanNodeKey;
use novarocks_coordination_types::MonotonicInstant;

use novarocks_coordination::runtime_filter::declaration::CoordinatorRuntimeFilterFeedbackDeclaration;

use novarocks_coordination::runtime_filter::facts::CoordinatorRuntimeFilterFeedbackWaitEligibility;
mod required_scope;
use required_scope::{RequiredScopeFeedback, decode_presence};

#[derive(Default)]
struct FeedbackState {
    closed: bool,
    channels: BTreeMap<u32, ChannelState>,
    /// Keeps the outcomes for diagnostics without the keys behind them.
    observation: Option<Arc<ScanObservation>>,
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
    terminal: Option<Terminal>,
}

/// The first accepted outcome. A replay keeps the original time.
struct Terminal {
    outcome: TaskFeedbackOutcome,
    accepted_at: MonotonicInstant,
}

/// Pure channel mapping. Required-scope observers are attached by the
/// activation owner only after the original cancellation check.
pub struct PreparedFeedback {
    channels: BTreeMap<u32, ChannelState>,
    required: BTreeSet<(u32, ScanNodeKey)>,
}

impl PreparedFeedback {
    pub fn new(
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

    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }
}

/// A query-owned feedback admission gate without process-global registration.
pub struct RuntimeFilterFeedbackState {
    execution_id: QueryExecutionId,
    state: Mutex<FeedbackState>,
}

/// Admission dispositions that preserve the distinction between an accepted
/// feedback update and an untrusted nonterminal carrier that was fenced before
/// it could alter any query-local state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterFeedbackAdmission {
    Applied,
    IgnoredForeignQuery,
}

use novarocks_coordination::split::observation::{FilterChannel, FilterOutcome, ScanObservation};
use novarocks_coordination::split::supply::InitialSplitFeedbackWait;
impl RuntimeFilterFeedbackState {
    pub fn empty(execution_id: QueryExecutionId) -> Self {
        Self {
            execution_id,
            state: Mutex::default(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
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

    #[cfg(any(test, feature = "test-support"))]
    fn test_task(&self, process: WorkerProcessId) -> TaskIdentity {
        use novarocks_execution_types::{StageId, TaskId};
        TaskIdentity::new(
            self.execution_id,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            process,
        )
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    /// Scheduling must confirm the same channel and scan before opening it.
    pub fn bind_required_scope(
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
    pub fn install(&self, prepared: PreparedFeedback) -> Result<(), String> {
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

    /// Shows the installed filters and their outcomes to diagnostics.
    pub fn observe(&self, observation: &Arc<ScanObservation>) {
        let mut state = self.state.lock().expect("runtime filter feedback state");
        observation.declare_filters(
            state
                .channels
                .iter()
                .filter(|(_, channel)| channel.required_scope_scans.is_empty())
                .map(|(id, channel)| FilterChannel {
                    channel: *id,
                    waitable: channel.wait_eligible,
                    scans: channel.scan_bindings.iter().copied().collect(),
                }),
        );
        for (id, channel) in &state.channels {
            if let Some(terminal) = &channel.terminal {
                let outcome = observed_outcome(&terminal.outcome, channel.projection.as_deref());
                observation.filter_ended(*id, terminal.accepted_at, outcome);
            }
        }
        state.observation = Some(Arc::clone(observation));
    }

    pub fn close(&self) {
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
    ///
    /// Only the `targets` constrain the source. An empty content demand ends
    /// the scan whichever column reports it.
    pub fn snapshot_for_scan<C: Clone + Ord + std::fmt::Debug>(
        &self,
        scan: ScanNodeKey,
        bindings: &[(u32, C)],
        targets: &BTreeSet<u32>,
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
            let target = targets.contains(binding_id);
            if !target && !channel.content_demand {
                continue;
            }
            complete &= channel.is_terminal();
            let Some(domain) = channel.projection.as_ref() else {
                continue;
            };
            if channel.content_demand && domain.is_none() {
                return DynamicFilterSnapshot::empty_content_demand();
            }
            if target {
                selected.push((column, Arc::clone(domain)));
            }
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

    /// Whether every filter this source may wait for has ended. An outcome
    /// that cannot prune ends its wait just like one that can.
    pub fn initial_split_feedback_wait(
        &self,
        scan: ScanNodeKey,
        targets: &BTreeSet<u32>,
    ) -> InitialSplitFeedbackWait {
        let state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return InitialSplitFeedbackWait::NoFilter;
        }
        let mut last = None;
        let mut cyclic = false;
        for channel in state.channels.values().filter(|channel| {
            targets
                .iter()
                .any(|binding_id| channel.scan_bindings.contains(&(scan, *binding_id)))
        }) {
            if !channel.wait_eligible {
                cyclic = true;
                continue;
            }
            let Some(terminal) = &channel.terminal else {
                return InitialSplitFeedbackWait::Pending;
            };
            last = last.max(Some(terminal.accepted_at));
        }
        match last {
            Some(at) => InitialSplitFeedbackWait::Ready { at },
            None if cyclic => InitialSplitFeedbackWait::IneligibleCycle,
            None => InitialSplitFeedbackWait::NoFilter,
        }
    }

    #[cfg(test)]
    fn is_initial_wait_blocked(
        &self,
        scan: ScanNodeKey,
        bindings: impl IntoIterator<Item = u32>,
    ) -> bool {
        self.initial_split_feedback_wait(scan, &bindings.into_iter().collect())
            == InitialSplitFeedbackWait::Pending
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observed_predicate(&self, id: u32) -> &'static str {
        let state = self.state.lock().expect("runtime filter feedback state");
        let Some(channel) = state.channels.get(&id) else {
            return "closed";
        };
        if !channel.required_scope_scans.is_empty() {
            return "presence";
        }
        let Some(outcome) = channel.outcome() else {
            return "unconstrained";
        };
        match observed_outcome(outcome, channel.projection.as_deref()) {
            FilterOutcome::Unavailable => "unavailable",
            FilterOutcome::Unconstrained => "unconstrained",
            FilterOutcome::Empty => "empty",
            FilterOutcome::Exact => "discrete",
            FilterOutcome::Range => "range",
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe_publishers(&self) {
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
    pub fn observe_initial_split_feedback_wait(&self, scan: ScanNodeKey, outcome: &'static str) {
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

    #[cfg(any(test, feature = "test-support"))]
    pub fn admit_task_feedback(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher_process: WorkerProcessId,
    ) -> Result<RuntimeFilterFeedbackAdmission, String> {
        self.admit_task_feedback_from(feedback, self.test_task(publisher_process), || {
            MonotonicInstant::ORIGIN
        })
        .map_err(|error| error.to_string())
    }

    pub fn admit_task_feedback_from(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher: TaskIdentity,
        now: impl FnOnce() -> MonotonicInstant,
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
        if let Some(previous) = channel.outcome() {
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
        let observed = observed_outcome(outcome, projection.as_ref());
        let mut state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return Ok(RuntimeFilterFeedbackAdmission::Applied);
        }
        let channel = state
            .channels
            .get_mut(&feedback.channel_id())
            .expect("feedback installation remains fixed until close");
        if let Some(previous) = channel.outcome() {
            return if previous == outcome {
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            } else {
                Err("runtime filter feedback conflicts with the terminal outcome".into())
            };
        }
        let accepted_at = now();
        channel.projection = projection.map(Arc::new);
        channel.terminal = Some(Terminal {
            outcome: outcome.clone(),
            accepted_at,
        });
        if let Some(observation) = &state.observation {
            observation.filter_ended(feedback.channel_id(), accepted_at, observed);
        }
        Ok(RuntimeFilterFeedbackAdmission::Applied)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FeedbackAdmissionError {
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

use novarocks_execution_types::filter_feedback::{TaskFeedbackOutcome, TaskRuntimeFilterFeedback};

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

/// What a filter came to for the column it reaches.
fn observed_outcome(outcome: &TaskFeedbackOutcome, projection: Option<&Domain>) -> FilterOutcome {
    match projection {
        None if *outcome == TaskFeedbackOutcome::Unavailable => FilterOutcome::Unavailable,
        None => FilterOutcome::Unconstrained,
        Some(domain) if domain.values().is_none() => FilterOutcome::Empty,
        Some(domain) => {
            let ranges = domain.values().ranges();
            if ranges.iter().all(|range| range.single_value().is_some()) {
                FilterOutcome::Exact
            } else {
                FilterOutcome::Range
            }
        }
    }
}

impl ChannelState {
    fn is_terminal(&self) -> bool {
        self.terminal.is_some() || self.required_scope_outcome.is_some()
    }

    fn outcome(&self) -> Option<&TaskFeedbackOutcome> {
        self.terminal.as_ref().map(|terminal| &terminal.outcome)
    }
    #[cfg(test)]
    fn domain(&self) -> Option<&[u8]> {
        match self.outcome() {
            Some(TaskFeedbackOutcome::CanonicalDomain(bytes)) => Some(bytes),
            _ => None,
        }
    }
}

/// Build a conservative predicate once, widening only at known representation
/// boundaries. A malformed value or a mismatched binding is an admission error.
// Design: ADR-0426 (docs/adr/ADR-0426-collect-join-membership-by-task.md)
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
            let Some(converted) = connector_values(values, ty)? else {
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
    let (Some(mut low), Some(mut high)) = (connector_values(low, ty)?, connector_values(high, ty)?)
    else {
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

/// Read the keys as values of the column this scan declared. The carrier alone
/// cannot tell a TIME from a BIGINT, or a UUID from a wide integer.
fn connector_values(
    values: &ValueDomainDelta,
    ty: ConnectorValueType,
) -> Result<Option<Vec<ConnectorValue>>, String> {
    if let ConnectorValueType::Temporal(data_type) = ty {
        return temporal_values(values.values(), data_type).map(Some);
    }
    if ty == ConnectorValueType::Uuid {
        let MembershipValues::LargeInt(keys) = values.values() else {
            return Err("runtime filter values differ from the scan binding".into());
        };
        return Ok(Some(
            keys.iter()
                .map(|key| ConnectorValue::Uuid(key.to_be_bytes()))
                .collect(),
        ));
    }
    Ok(carrier_values(values.values()))
}

/// A key outside the declared range or precision is an admission error.
fn temporal_values(
    values: &MembershipValues,
    data_type: TemporalType,
) -> Result<Vec<ConnectorValue>, String> {
    let keys: Vec<Result<TemporalValue, _>> = match values {
        MembershipValues::Int32(keys) => keys
            .iter()
            .map(|key| TemporalValue::from_i32_carrier(data_type, *key))
            .collect(),
        MembershipValues::Int64(keys)
        | MembershipValues::Timestamp {
            unit: arrow::datatypes::TimeUnit::Microsecond,
            timezone: None,
            values: keys,
        } => keys
            .iter()
            .map(|key| TemporalValue::from_i64_carrier(data_type, *key))
            .collect(),
        MembershipValues::Temporal { values: keys, .. } => keys
            .iter()
            .map(|key| TemporalValue::from_order_bytes(data_type, *key))
            .collect(),
        _ => return Err("runtime filter values differ from the scan binding".into()),
    };
    keys.into_iter()
        .map(|key| {
            key.map(|value| ConnectorValue::Temporal { data_type, value })
                .map_err(|error| format!("invalid temporal runtime filter key: {error}"))
        })
        .collect()
}

/// Carriers whose Arrow type already names the connector value.
fn carrier_values(values: &MembershipValues) -> Option<Vec<ConnectorValue>> {
    let values = match values {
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

    use novarocks_execution_types::AttemptId;
    use novarocks_execution_types::QueryId;

    use super::*;
    use novarocks_coordination::runtime_filter::declaration::{
        CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackPublisherOwner,
        CoordinatorRuntimeFilterFeedbackPublisherSlot, CoordinatorRuntimeFilterFeedbackScanBinding,
    };
    use std::time::Duration;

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
        assert!(state.admit_task_feedback_from(&empty, other, at).is_err());
        assert!(
            state.state.lock().unwrap().channels[&7]
                .required_scope_outcome
                .is_none()
        );

        assert_eq!(
            state.admit_task_feedback_from(&empty, original, at),
            Ok(RuntimeFilterFeedbackAdmission::Applied)
        );
        assert_eq!(
            state.admit_task_feedback_from(&empty, original, at),
            Ok(RuntimeFilterFeedbackAdmission::Applied)
        );
        assert!(
            state
                .admit_task_feedback_from(&boolean_presence(execution, [true]), original, at)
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
            envelope.outcome = TaskFeedbackOutcome::Unavailable;
            state
                .admit_task_feedback_from(&envelope, carrier, at)
                .unwrap();
            assert!(
                state.state.lock().unwrap().channels[&7]
                    .required_scope_outcome
                    .is_none()
            );
            state
                .admit_task_feedback_from(&boolean_presence(execution, [true]), original, at)
                .unwrap();
            assert_eq!(
                state.state.lock().unwrap().channels[&7].required_scope_outcome,
                Some(true)
            );
        }
    }

    fn at() -> MonotonicInstant {
        MonotonicInstant::ORIGIN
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
        task_envelope(execution, 7, [9; 32], encoded)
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
            carrier_values(&MembershipValues::int16([i16::MIN, i16::MAX])),
            Some(vec![
                ConnectorValue::SmallInt(i16::MIN),
                ConnectorValue::SmallInt(i16::MAX),
            ])
        );
        assert_eq!(
            carrier_values(&MembershipValues::timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                None::<String>,
                [-1_704_067_200_123, 1_704_067_200_123],
            )),
            Some(vec![
                ConnectorValue::TimestampMillis(-1_704_067_200_123),
                ConnectorValue::TimestampMillis(1_704_067_200_123),
            ])
        );
        assert_eq!(
            carrier_values(&MembershipValues::timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                Some("UTC"),
                [1],
            )),
            None
        );
    }

    /// Each carrier becomes a value of the column the scan declared.
    #[test]
    fn a_domain_is_read_in_the_declared_type_of_its_column() {
        use arrow::datatypes::TimeUnit;
        use novarocks_scalar_types::TemporalMicros;

        let precision = |digits| novarocks_scalar_types::TemporalPrecision::new(digits).unwrap();
        let ty = |name: &str| {
            let data_type = match name {
                "time(0)" => TemporalType::Time(precision(0)),
                "time(12)" => TemporalType::Time(precision(12)),
                "timestamp(3)" => TemporalType::Timestamp(precision(3)),
                "timestamp(6)" => TemporalType::Timestamp(precision(6)),
                "timestamp(9)" => TemporalType::Timestamp(precision(9)),
                "timestamptz(6)" => TemporalType::TimestampWithTimeZone(precision(6)),
                _ => unreachable!("{name}"),
            };
            ConnectorValueType::Temporal(data_type)
        };
        let temporal = |ty, value| {
            let ConnectorValueType::Temporal(data_type) = ty else {
                unreachable!()
            };
            ConnectorValue::Temporal { data_type, value }
        };
        let compact = |values: &[i64]| {
            MembershipValues::timestamp(
                TimeUnit::Microsecond,
                None::<String>,
                values.iter().copied(),
            )
        };
        let wide = |values: &[(i64, u32)]| MembershipValues::Temporal {
            carrier_width: 12,
            values: values
                .iter()
                .map(|&(micros, picos)| {
                    let mut key = [0; 12];
                    key[..8].copy_from_slice(&((micros as u64) ^ (1 << 63)).to_be_bytes());
                    key[8..].copy_from_slice(&picos.to_be_bytes());
                    key
                })
                .collect(),
        };
        let stamp = |micros, picos| TemporalMicros::new(micros, picos).unwrap();
        let second = 1_000_000_000_000;
        let uuid = u128::from_be_bytes([0xf0; 16]) as i128;

        for (label, ty, values, expected) in [
            (
                "time",
                ty("time(12)"),
                MembershipValues::int64([0, 7]),
                [0, 7]
                    .map(|v| temporal(ty("time(12)"), TemporalValue::Time(v)))
                    .to_vec(),
            ),
            (
                "compact timestamp",
                ty("timestamp(6)"),
                compact(&[-5, 5]),
                [-5, 5]
                    .map(|v| temporal(ty("timestamp(6)"), TemporalValue::Timestamp(stamp(v, 0))))
                    .to_vec(),
            ),
            (
                "wide timestamp",
                ty("timestamp(9)"),
                wide(&[(-5, 1_000), (5, 999_000)]),
                [(-5, 1_000), (5, 999_000)]
                    .map(|(m, p)| {
                        temporal(ty("timestamp(9)"), TemporalValue::Timestamp(stamp(m, p)))
                    })
                    .to_vec(),
            ),
            (
                // The zone of a key is not part of its instant.
                "zoned timestamp",
                ty("timestamptz(6)"),
                wide(&[(-5, 0), (5, 0)]),
                [-5, 5]
                    .map(|v| {
                        temporal(
                            ty("timestamptz(6)"),
                            TemporalValue::TimestampWithTimeZone {
                                instant: stamp(v, 0),
                                zone: novarocks_scalar_types::TimeZoneKey::UTC,
                            },
                        )
                    })
                    .to_vec(),
            ),
            (
                "uuid",
                ConnectorValueType::Uuid,
                MembershipValues::large_int([uuid]),
                vec![ConnectorValue::Uuid([0xf0; 16])],
            ),
        ] {
            let exact = ValueDomainDelta::new(values, false);
            let read = connector_domain(
                &RuntimeFilterFeedbackDomain::Exact(exact.clone()),
                ty,
                false,
            );
            let set = ValueSet::of_values(ty, expected.clone()).unwrap();
            assert_eq!(read, Ok(Some(Domain::new(set, false))), "{label}");

            let (lower, upper) = enclosing_bounds(&exact).unwrap();
            let range = RuntimeFilterFeedbackDomain::EnclosingRange {
                lower,
                upper,
                contains_null: false,
            };
            let read = connector_domain(&range, ty, false).unwrap();
            if !feedback_supports_bounds(ty) {
                assert_eq!(read, None, "{label}");
                continue;
            }
            let bound = |value: Option<&ConnectorValue>| Bound::Inclusive(value.unwrap().clone());
            let range = Range::try_new(ty, bound(expected.first()), bound(expected.last()));
            let set = ValueSet::of_ranges(ty, vec![range.unwrap()]).unwrap();
            assert_eq!(read, Some(Domain::new(set, false)), "{label}");
        }

        for (label, ty, values) in [
            (
                "a day is the end of TIME",
                ty("time(12)"),
                MembershipValues::int64([86_400 * second]),
            ),
            (
                "half a second",
                ty("time(0)"),
                MembershipValues::int64([second / 2]),
            ),
            ("a microsecond", ty("timestamp(3)"), compact(&[1])),
            ("a picosecond", ty("timestamp(9)"), wide(&[(0, 1)])),
            (
                "a TIME as days",
                ty("time(12)"),
                MembershipValues::date32([1]),
            ),
            (
                "a UUID as BIGINT",
                ConnectorValueType::Uuid,
                MembershipValues::int64([1]),
            ),
        ] {
            let exact = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(values, false));
            assert!(connector_domain(&exact, ty, false).is_err(), "{label}");
        }
        let end = |value| ValueDomainDelta::new(compact(&[value]), false);
        let inverted = RuntimeFilterFeedbackDomain::EnclosingRange {
            lower: end(2),
            upper: end(1),
            contains_null: false,
        };
        assert!(connector_domain(&inverted, ty("timestamp(6)"), false).is_err());
    }

    #[test]
    fn admits_only_the_first_authorized_terminal_domain_for_the_active_attempt() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let first = exact(41);
        let feedback = task_envelope(execution_id, 7, [9; 32], first.clone());

        state
            .admit_task_feedback(&feedback, process)
            .expect("first terminal domain is admitted");
        state
            .admit_task_feedback(&feedback, process)
            .expect("identical duplicate is idempotent");
        let conflicting = task_envelope(execution_id, 7, [9; 32], exact(42));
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
        envelope.outcome = TaskFeedbackOutcome::Unavailable;
        let report = envelope;
        let other = TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(2).unwrap(),
            process,
        );
        assert!(state.admit_task_feedback_from(&report, other, at).is_err());
        assert!(state.is_initial_wait_blocked(scan, [7]));
        state.admit_task_feedback(&report, process).unwrap();
        state.admit_task_feedback(&report, process).unwrap();
        assert!(!state.is_initial_wait_blocked(scan, [7]));
        let changed = task_envelope(execution, 7, [9; 32], exact(41));
        assert!(state.admit_task_feedback(&changed, process).is_err());
    }

    #[test]
    fn close_suppresses_late_active_feedback_without_reopening_the_channel() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let feedback = task_envelope(execution_id, 7, [9; 32], exact(41));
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
    ) -> TaskRuntimeFilterFeedback {
        TaskRuntimeFilterFeedback {
            query_id: execution_id.query_id(),
            channel_id,
            deployment_epoch: execution_id.attempt_id().get(),
            contract_digest: digest,
            outcome: TaskFeedbackOutcome::CanonicalDomain(payload),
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
            let feedback = invalid;
            assert_eq!(
                state.admit_task_feedback_from(&feedback, state.test_task(process), at),
                Err(expected)
            );
            {
                let locked = state.state.lock().unwrap();
                let channel = &locked.channels[&7];
                assert!(channel.domain().is_none() && !channel.is_terminal());
            }
            let good = valid.clone();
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
        let feedback = task_envelope(execution_id, 7, [9; 32], domain.clone());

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
        let wrong_digest = task_envelope(execution_id, 7, [1; 32], exact(41));
        let refused = state
            .admit_task_feedback(&wrong_digest, process)
            .expect_err("a foreign contract digest is refused");
        assert!(refused.contains("contract digest differs"), "{refused}");

        let foreign = QueryExecutionId::new(
            QueryId::new(99, 99),
            AttemptId::new(3).expect("valid attempt"),
        )
        .expect("valid execution id");
        let foreign_query = task_envelope(foreign, 7, [9; 32], exact(41));
        assert_eq!(
            state
                .admit_task_feedback(&foreign_query, process)
                .expect("ignore feedback for a different query"),
            RuntimeFilterFeedbackAdmission::IgnoredForeignQuery
        );
    }

    #[test]
    fn an_unavailable_task_envelope_closes_the_channel_without_a_domain() {
        let execution_id = execution_id();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration(process))
            .expect("feedback state");
        let mut envelope = task_envelope(execution_id, 7, [9; 32], Vec::new());
        envelope.outcome = TaskFeedbackOutcome::Unavailable;
        let feedback = envelope;

        assert!(!state.state.lock().expect("state").channels[&7].is_terminal());
        state
            .admit_task_feedback(&feedback, process)
            .expect("an unavailable channel is admitted");
        let locked = state.state.lock().expect("state");
        assert!(locked.channels[&7].domain().is_none());
        assert!(locked.channels[&7].is_terminal());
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
    fn initial_wait_ends_with_the_last_target_and_keeps_its_first_time() {
        let scan = ScanNodeKey::new(2, 17);
        let time = |seconds| MonotonicInstant::from_origin(Duration::from_secs(seconds));
        let ready = |seconds| InitialSplitFeedbackWait::Ready { at: time(seconds) };
        let (state, first, second) =
            two_channels(DataType::Int64, ConnectorValueType::BigInt, false);
        let wait = |targets: &[u32]| {
            state.initial_split_feedback_wait(scan, &targets.iter().copied().collect())
        };
        assert_eq!(wait(&[]), InitialSplitFeedbackWait::NoFilter);
        assert_eq!(wait(&[7, 8]), InitialSplitFeedbackWait::Pending);

        let domain = task_envelope(execution_id(), 7, [9; 32], exact(41));
        for seconds in [3, 9] {
            // The replay is the same report, not a later one.
            state
                .admit_task_feedback_from(&domain, state.test_task(first), || time(seconds))
                .unwrap();
        }
        assert_eq!(wait(&[7, 8]), InitialSplitFeedbackWait::Pending);
        // A source that cannot prune by the other column does not wait for it.
        assert_eq!(wait(&[7]), ready(3));

        let mut unavailable = task_envelope(execution_id(), 8, [8; 32], Vec::new());
        unavailable.outcome = TaskFeedbackOutcome::Unavailable;
        state
            .admit_task_feedback_from(&unavailable, state.test_task(second), || time(5))
            .unwrap();
        assert_eq!(wait(&[7, 8]), ready(5));
        state.close();
        assert_eq!(wait(&[7, 8]), InitialSplitFeedbackWait::NoFilter);
    }

    #[test]
    fn a_source_reads_only_the_filters_of_its_targets() {
        let scan = ScanNodeKey::new(2, 17);
        let bind = &[(7, 10_u32), (8, 11)];
        let (state, first, second) =
            two_channels(DataType::Int64, ConnectorValueType::BigInt, false);
        let domain = task_envelope(execution_id(), 7, [9; 32], exact(41));
        state.admit_task_feedback(&domain, first).unwrap();
        let read = |targets: &[u32]| {
            state.snapshot_for_scan(scan, bind, &targets.iter().copied().collect())
        };
        assert!(read(&[7]).is_complete());
        // The missing column stays unconstrained and says so.
        let other = read(&[8]);
        assert!(other.current_predicate().is_all() && !other.is_complete());

        let domain = task_envelope(execution_id(), 8, [8; 32], exact(5));
        state.admit_task_feedback(&domain, second).unwrap();
        for (targets, columns) in [(&[7][..], &[10][..]), (&[8], &[11]), (&[7, 8], &[10, 11])] {
            let read = read(targets);
            assert!(read.is_complete());
            let domains = read.current_predicate().domains().unwrap();
            assert!(domains.keys().eq(columns));
        }
        assert_eq!(read(&[]), DynamicFilterSnapshot::all_complete());
    }

    #[test]
    fn a_scan_reads_a_bound_predicate_while_the_other_channel_is_open() {
        let scan = ScanNodeKey::new(2, 17);
        let bind = &[(7, 10_u32), (8, 11)];
        let targets = &BTreeSet::from([7, 8]);
        let limit = MAX_VALUE_SET_DISCRETE_VALUES.min(MAX_VALUE_SET_RANGES);
        let message = |values: MembershipValues, nulls| {
            let domain = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(values, nulls));
            let encoded = domain.encode(64 * 1024).unwrap();
            task_envelope(execution_id(), 7, [9; 32], encoded)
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
                let read = state.snapshot_for_scan(scan, bind, targets);
                assert_eq!(read, state.snapshot_for_scan(scan, bind, targets));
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
                .snapshot_for_scan(scan, bind, targets)
                .current_predicate()
                .is_all()
        );
        assert!(state.admit_task_feedback(&make(1.0), first).is_err());
        let second_msg = task_envelope(execution_id(), 8, [8; 32], exact(41));
        state.admit_task_feedback(&second_msg, second).unwrap();
        assert!(!state.is_initial_wait_blocked(scan, [7, 8]));
        let read = state.snapshot_for_scan(scan, bind, targets);
        assert!(read.is_complete());
        assert_eq!(read.current_predicate().domains().unwrap().len(), 1);
    }
}
