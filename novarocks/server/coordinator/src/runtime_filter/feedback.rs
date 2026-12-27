//! FE attempt-local admission state for terminal runtime-filter feedback.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use novarocks_cluster_types::{UniqueId, WorkerProcessId};
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnHandle, ConnectorReadDynamicFilterSnapshot,
};
use novarocks_connector_types::{Bound, ConnectorValue, Domain, Range, TupleDomain, ValueSet};
use novarocks_execution::runtime_filter::contribution::MembershipValues;
use novarocks_execution::runtime_filter::feedback_domain::RuntimeFilterFeedbackDomain;

use novarocks_execution_types::task_execution::identity::TaskIdentity;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use crate::query_execution::attempt_initialization::DeferredScopeBinding;
use crate::query_execution::split_assignment::ScanNodeKey;

use super::install_encoder::{
    CoordinatorRuntimeFilterFeedbackDeclaration, CoordinatorRuntimeFilterFeedbackPublisherSlot,
    CoordinatorRuntimeFilterFeedbackWaitEligibility,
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
    publishers: BTreeMap<u32, CoordinatorRuntimeFilterFeedbackPublisherSlot>,
    scan_bindings: BTreeSet<(ScanNodeKey, u32)>,
    wait_eligible: bool,
    content_demand: bool,
    required_scope_scans: BTreeSet<ScanNodeKey>,
    required_scope_observers: Vec<Arc<RequiredScopeFeedback>>,
    required_scope_outcome: Option<bool>,
    required_scope_task: Option<TaskIdentity>,
    /// Which authorized publishers reported that they will never produce a
    /// usable domain for this channel.
    ///
    /// The set, not the reasons. Only its size is ever read -- a channel is
    /// terminal once every any-of publisher has closed -- and the two carriers
    /// cannot say the same thing about *why*: the task carrier's envelope has
    /// one unavailable kind where the control stream had four reasons. Keeping
    /// a reason here would mean one carrier storing a value it invented, so
    /// the reason stays where it is produced, in the backend's own log.
    unavailable: BTreeSet<u32>,
    winner: Option<Vec<u8>>,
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
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        declaration: CoordinatorRuntimeFilterFeedbackDeclaration,
    ) -> Result<Self, String> {
        Ok(Self {
            execution_id,
            state: Mutex::new(FeedbackState {
                closed: false,
                channels: channel_states(&declaration, |_| None)?,
                pending_scope_observers: BTreeMap::new(),
            }),
        })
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
    pub(crate) fn snapshot_for_scan(
        &self,
        scan: ScanNodeKey,
        bindings: &[(u32, ConnectorReadColumnHandle)],
    ) -> ConnectorReadDynamicFilterSnapshot {
        let state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return ConnectorReadDynamicFilterSnapshot::all_complete();
        }

        let mut domains: BTreeMap<ConnectorReadColumnHandle, Domain> = BTreeMap::new();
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
            let Some(encoded) = channel.winner.as_deref() else {
                continue;
            };
            let Ok(domain) = RuntimeFilterFeedbackDomain::decode(
                encoded,
                &channel.data_type,
                channel.max_encoded_domain_bytes,
            ) else {
                // Admission already rejects malformed feedback.  Retaining a
                // fail-open guard here keeps a future codec extension from
                // turning a split-planning optimization into a correctness
                // risk.
                continue;
            };
            if channel.content_demand
                && matches!(&domain,
                RuntimeFilterFeedbackDomain::Exact(values)
                    if values.values().is_empty() && !values.contains_null())
            {
                return ConnectorReadDynamicFilterSnapshot::empty_content_demand();
            }
            let Some(domain) = connector_domain(&domain) else {
                continue;
            };
            match domains.remove(column) {
                Some(existing) => match existing.intersect(&domain) {
                    Ok(intersection) => {
                        domains.insert(column.clone(), intersection);
                    }
                    Err(_) => {
                        // A type mismatch cannot be a pruning authority.
                    }
                },
                None => {
                    domains.insert(column.clone(), domain);
                }
            }
        }
        let predicate = TupleDomain::with_column_domains(domains)
            .expect("feedback declarations bind at most the connector tuple-domain limit");
        ConnectorReadDynamicFilterSnapshot::new(predicate, complete)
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
            let Some(encoded) = channel.winner.as_deref() else {
                continue;
            };
            if matches!(
                RuntimeFilterFeedbackDomain::decode(
                    encoded,
                    &channel.data_type,
                    channel.max_encoded_domain_bytes,
                ),
                Ok(RuntimeFilterFeedbackDomain::Exact(_)
                    | RuntimeFilterFeedbackDomain::EnclosingRange { .. })
            ) {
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

    /// Admits one publisher's terminal feedback as the task carrier delivers it.
    ///
    /// It presents the same authorization facts as the control-stream carrier,
    /// with one difference that is a property of the carrier rather than a
    /// relaxation: the task path is keyed by the backend process that actually
    /// ran the producing task. A `TaskIdentity` names that process, so the
    /// declared publisher slot is found *by* it instead of being named on the
    /// wire and then checked against it. There is no way to claim another
    /// process's slot, because the claim never travels.
    #[cfg(test)]
    pub(crate) fn admit_task_feedback(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher_process: WorkerProcessId,
    ) -> Result<RuntimeFilterFeedbackAdmission, String> {
        self.admit_feedback_from(feedback, publisher_process, None)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn admit_task_feedback_from(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher: TaskIdentity,
    ) -> Result<RuntimeFilterFeedbackAdmission, FeedbackAdmissionError> {
        self.admit_feedback_from(feedback, publisher.worker_process_id(), Some(publisher))
    }

    fn admit_feedback_from(
        &self,
        feedback: &TaskRuntimeFilterFeedback,
        publisher_process: WorkerProcessId,
        publisher: Option<TaskIdentity>,
    ) -> Result<RuntimeFilterFeedbackAdmission, FeedbackAdmissionError> {
        if feedback.query_id() != self.execution_id.query_id() {
            return Ok(RuntimeFilterFeedbackAdmission::IgnoredForeignQuery);
        }
        self.admit_terminal(
            &TerminalFeedbackFacts {
                channel_id: feedback.channel_id(),
                deployment_epoch: feedback.deployment_epoch(),
                contract_digest: feedback.contract_digest(),
                publisher_process,
                publisher,
            },
            match feedback.outcome() {
                TaskFeedbackOutcome::CanonicalDomain(encoded) => {
                    TerminalFeedback::CanonicalDomain(encoded.as_slice())
                }
                TaskFeedbackOutcome::Unavailable => TerminalFeedback::Unavailable,
            },
        )
    }

    /// The one admission core both carriers reach.
    fn admit_terminal(
        &self,
        facts: &TerminalFeedbackFacts<'_>,
        outcome: TerminalFeedback<'_>,
    ) -> Result<RuntimeFilterFeedbackAdmission, FeedbackAdmissionError> {
        if facts.deployment_epoch != self.execution_id.attempt_id().get() {
            return Err(FeedbackAdmissionError::ForeignAttempt);
        }
        let mut state = self.state.lock().expect("runtime filter feedback state");
        if state.closed {
            return Ok(RuntimeFilterFeedbackAdmission::Applied);
        }
        let channel = state
            .channels
            .get_mut(&facts.channel_id)
            .ok_or("runtime filter feedback channel is not declared for this attempt")?;
        if facts.contract_digest != channel.contract_digest {
            return Err(FeedbackAdmissionError::ContractDigest);
        }
        let participant_id = channel
            .publishers
            .values()
            .find(|slot| slot.worker_process_id == facts.publisher_process)
            .ok_or("runtime filter feedback publisher is not authorized")?
            .participant_id;
        if let Some(expected) = channel.required_scope_task {
            if facts.publisher != Some(expected) {
                return Err(
                    "required aggregate group scope publisher is not the original producer task"
                        .into(),
                );
            }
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
                task = %expected,
                channel = facts.channel_id,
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
        match outcome {
            TerminalFeedback::CanonicalDomain(encoded) => {
                RuntimeFilterFeedbackDomain::decode(
                    encoded,
                    &channel.data_type,
                    channel.max_encoded_domain_bytes,
                )
                .map_err(|error| error.to_string())?;
                match &channel.winner {
                    Some(existing) if existing.as_slice() == encoded => {
                        Ok(RuntimeFilterFeedbackAdmission::Applied)
                    }
                    Some(_) => Err(
                        "runtime filter feedback terminal domain conflicts with first winner"
                            .into(),
                    ),
                    None => {
                        channel.winner = Some(encoded.to_vec());
                        Ok(RuntimeFilterFeedbackAdmission::Applied)
                    }
                }
            }
            TerminalFeedback::Unavailable => {
                if channel.winner.is_none() {
                    channel.unavailable.insert(participant_id);
                }
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            }
        }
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

/// The fences one terminal feedback must clear.
///
/// There is no publisher name here. The retired control stream let a carrier
/// declare a participant slot, which then had to be checked against the
/// process it had authenticated; the task carrier names no slot at all, so the
/// authenticated process is the only way a slot is ever selected.
struct TerminalFeedbackFacts<'a> {
    channel_id: u32,
    deployment_epoch: u64,
    contract_digest: &'a [u8],
    publisher_process: WorkerProcessId,
    publisher: Option<TaskIdentity>,
}

/// What one publisher says is final for one channel.
enum TerminalFeedback<'a> {
    CanonicalDomain(&'a [u8]),
    Unavailable,
}

use novarocks_coordinator_rpc::reads::TaskFeedbackOutcome;
pub use novarocks_coordinator_rpc::reads::TaskRuntimeFilterFeedback;

fn channel_states(
    declaration: &CoordinatorRuntimeFilterFeedbackDeclaration,
    mut resolve_task: impl FnMut(UniqueId) -> Option<TaskIdentity>,
) -> Result<BTreeMap<u32, ChannelState>, String> {
    let mut channels = BTreeMap::new();
    for channel in declaration.channels() {
        let required_scope_task = channel
            .required_scope_task_key
            .map(|key| {
                resolve_task(key)
                    .ok_or("required aggregate group scope lacks its exact original producer task")
            })
            .transpose()?;
        if required_scope_task.is_none() != channel.required_scope_scans.is_empty() {
            return Err("required aggregate group scope publisher and scans disagree".into());
        }
        let data_type = if channel.required_scope_scans.is_empty() {
            let Some(binding) = channel.scan_bindings().first() else {
                return Err("runtime filter feedback declaration has no scan binding".into());
            };
            if channel
                .scan_bindings()
                .iter()
                .any(|candidate| candidate.data_type != binding.data_type)
            {
                return Err(
                    "runtime filter feedback channel binds incompatible scan value types".into(),
                );
            }
            binding.data_type.clone()
        } else {
            if !matches!(channel.publishers(), [slot] if required_scope_task
                .is_some_and(|task| task.worker_process_id() == slot.worker_process_id))
                || !channel.scan_bindings().is_empty()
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
                publishers: channel
                    .publishers()
                    .iter()
                    .copied()
                    .map(|slot| (slot.participant_id, slot))
                    .collect(),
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
                required_scope_task,
                unavailable: BTreeSet::new(),
                winner: None,
            },
        );
    }
    Ok(channels)
}

impl ChannelState {
    fn is_terminal(&self) -> bool {
        self.winner.is_some() || self.unavailable.len() == self.publishers.len()
    }
}

/// Convert only exact, lossless representations into the Trino-style SPI
/// domain.  Any unsupported value, range, or resource shape becomes `None`,
/// which the caller treats as unconstrained.
fn connector_domain(feedback: &RuntimeFilterFeedbackDomain) -> Option<Domain> {
    match feedback {
        RuntimeFilterFeedbackDomain::All => None,
        RuntimeFilterFeedbackDomain::Exact(values) => {
            let values = connector_values(values)?;
            let value_type = values.first()?.value_type();
            let values = ValueSet::of_values(value_type, values).ok()?;
            Some(Domain::new(values, values_contains_null(feedback)))
        }
        RuntimeFilterFeedbackDomain::EnclosingRange {
            lower,
            upper,
            contains_null,
        } => {
            let mut lower = connector_values(lower)?;
            let mut upper = connector_values(upper)?;
            let [lower] = lower.as_mut_slice() else {
                return None;
            };
            let [upper] = upper.as_mut_slice() else {
                return None;
            };
            if lower.value_type() != upper.value_type() {
                return None;
            }
            let value_type = lower.value_type();
            let range = Range::try_new(
                value_type,
                Bound::Inclusive(lower.clone()),
                Bound::Inclusive(upper.clone()),
            )
            .ok()?;
            let values = ValueSet::of_ranges(value_type, vec![range]).ok()?;
            Some(Domain::new(values, *contains_null))
        }
    }
}

fn values_contains_null(feedback: &RuntimeFilterFeedbackDomain) -> bool {
    match feedback {
        RuntimeFilterFeedbackDomain::Exact(values) => values.contains_null(),
        RuntimeFilterFeedbackDomain::EnclosingRange { contains_null, .. } => *contains_null,
        RuntimeFilterFeedbackDomain::All => true,
    }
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
        CoordinatorRuntimeFilterFeedbackScanBinding,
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
                publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    participant_id: 5,
                    worker_process_id: process,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                }],
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type: DataType::Int64,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                required_scope_task_key: None,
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
        channel.required_scope_task_key = Some(key);
        channel.publishers[0].owner = CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource;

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
        assert!(conflict.contains("conflicts with first winner"));

        let state = state.state.lock().expect("feedback state");
        assert_eq!(state.channels[&7].winner.as_deref(), Some(first.as_slice()));
        assert!(state.channels[&7].is_terminal());
    }

    #[test]
    fn unavailable_is_fail_open_only_after_all_anyof_publishers_close() {
        use novarocks_proto::filter;

        let execution_id = execution_id();
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let second = novarocks_cluster_types::testkit::worker_process_id();
        let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new([
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 7,
                contract_digest: [9; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publishers: vec![
                    CoordinatorRuntimeFilterFeedbackPublisherSlot {
                        participant_id: 5,
                        worker_process_id: first,
                        owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
                    },
                    CoordinatorRuntimeFilterFeedbackPublisherSlot {
                        participant_id: 6,
                        worker_process_id: second,
                        owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
                    },
                ],
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type: DataType::Int64,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                required_scope_task_key: None,
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
        ])
        .expect("valid declaration");
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration).expect("state");
        let mut envelope = task_envelope(execution_id, 7, [9; 32], Vec::new());
        envelope.kind = filter::RuntimeFilterEnvelopeKind::Unavailable as i32;
        let feedback = TaskRuntimeFilterFeedback::parse(&envelope).expect("a legal envelope");

        state
            .admit_task_feedback(&feedback, first)
            .expect("first unavailable is admitted");
        assert!(!state.state.lock().expect("state").channels[&7].is_terminal());
        state
            .admit_task_feedback(&feedback, second)
            .expect("second unavailable is admitted");
        let state = state.state.lock().expect("state");
        assert!(state.channels[&7].winner.is_none());
        assert!(state.channels[&7].is_terminal());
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
        assert!(state.channels[&7].winner.is_none());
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
                state.admit_feedback_from(&feedback, process, None),
                Err(expected)
            );
            {
                let locked = state.state.lock().unwrap();
                let channel = &locked.channels[&7];
                assert!(
                    channel.winner.is_none()
                        && channel.unavailable.is_empty()
                        && !channel.is_terminal()
                );
            }
            let good = TaskRuntimeFilterFeedback::parse(&valid).unwrap();
            assert_eq!(
                state.admit_task_feedback(&good, process),
                Ok(RuntimeFilterFeedbackAdmission::Applied)
            );
            assert_eq!(
                state.state.lock().unwrap().channels[&7].winner,
                Some(exact(41))
            );
        }
    }

    #[test]
    fn the_task_carrier_is_authorized_by_the_process_that_ran_the_producing_task() {
        // The task carrier names no participant slot on the wire, so the slot
        // is found *by* the backend process the task identity already fences.
        // That is the same authorization fact the control stream presented; it
        // just cannot be claimed, because the claim never travels. A process
        // that declares no publisher for the channel is refused.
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
                .winner
                .is_none()
        );

        assert_eq!(
            state
                .admit_task_feedback(&feedback, process)
                .expect("the declared publisher is admitted"),
            RuntimeFilterFeedbackAdmission::Applied
        );
        assert_eq!(
            state.state.lock().expect("state").channels[&7]
                .winner
                .as_deref(),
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

        // The carrier has one unavailable kind where the control stream had
        // four reasons. Nothing reads the reason, so the fact that survives is
        // the one that matters: this publisher will never produce a usable
        // domain, which makes an any-of channel terminal.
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
        assert!(locked.channels[&7].winner.is_none());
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

    #[test]
    fn initial_wait_stops_at_the_first_usable_domain() {
        let execution_id = execution_id();
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let second = novarocks_cluster_types::testkit::worker_process_id();
        let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new([
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 7,
                contract_digest: [9; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    participant_id: 5,
                    worker_process_id: first,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                }],
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 7,
                    data_type: DataType::Int64,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                required_scope_task_key: None,
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
            CoordinatorRuntimeFilterFeedbackChannel {
                channel_id: 8,
                contract_digest: [8; 32],
                max_encoded_domain_bytes: 64 * 1024,
                publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                    participant_id: 6,
                    worker_process_id: second,
                    owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                }],
                scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: 2,
                    plan_node_id: 17,
                    binding_id: 8,
                    data_type: DataType::Int64,
                }],
                content_demand: false,
                required_scope_scans: BTreeSet::new(),
                required_scope_task_key: None,
                wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
            },
        ])
        .expect("valid declaration");
        let state = RuntimeFilterFeedbackState::new(execution_id, declaration).expect("state");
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
}
