//! Host-owned asynchronous transport boundary for exact Exchange units.

use crate::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeStreamFacts;

/// A read-only copy of receiver close facts accepted by the original sender's
/// complete merge. This grants no delivery, capacity, custody or exit authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeNormalCloseAccepted {
    pub stream: ExchangeStreamIdentity,
    pub sender_count: u32,
    pub facts: ExchangeStreamFacts,
}

/// Development-only hold of an original stream before the first offer.
#[cfg(novarocks_dev_controls)]
pub trait ExchangeDispatchTestHold: Send {
    fn run(
        self: Box<Self>,
        stop: tokio_util::sync::CancellationToken,
        activity: super::exchange_unit::ExchangeCallActivity,
        release: Box<dyn FnOnce(Result<(), novarocks_failure_types::FailureFact>) + Send>,
    );
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExchangeDispatchTestPhase {
    BeforeDemand,
    AfterCredit,
}

/// All implementations explicitly install the Unit/End, demand and observation
/// contract. Data call activity remains with its actual request owner through
/// exit, independently of receipt, timeout or cancellation observations.
pub trait ExchangeFrameTransmitter: Send + Sync + 'static {
    /// Pure sizing against the effective data message bound for this endpoint.
    fn exchange_delivery_fits(
        &self,
        request: super::exchange_unit::ExchangeDeliverySizing<'_>,
    ) -> bool;
    /// Pure sizing against the effective short control message bound.
    fn exchange_backlog_fits(
        &self,
        stream: ExchangeStreamIdentity,
        backlog: &super::exchange_unit::ExchangeBacklog,
    ) -> bool;
    #[cfg(novarocks_dev_controls)]
    fn test_dispatch_backlog_sealed(
        &self,
        _stream: ExchangeStreamIdentity,
        _retained_units: usize,
        _retained_wire_bytes: usize,
    ) {
    }
    #[cfg(novarocks_dev_controls)]
    fn test_dispatch_hold(
        &self,
        _stream: ExchangeStreamIdentity,
        _phase: ExchangeDispatchTestPhase,
    ) -> Result<Option<Box<dyn ExchangeDispatchTestHold>>, novarocks_failure_types::FailureFact>
    {
        Ok(None)
    }
    /// Observe only a successfully merged typed receiver close, regardless of
    /// whether it arrived through delivery, demand or a grant subscription.
    /// The caller has released the original sender's state lock.
    fn normal_close_accepted(&self, _notice: ExchangeNormalCloseAccepted) {}
    fn deliver_unit(
        &self,
        frame: super::exchange_unit::ExchangeUnitFrame,
        stop: tokio_util::sync::CancellationToken,
        activity: super::exchange_unit::ExchangeCallActivity,
        done: super::exchange_unit::ExchangeDeliveryCallback,
    );
    /// Move the same activity with the control request captures through their
    /// real exit. Its callback is a result notification, not a Drop receipt;
    /// control activity reserves no DATA permit or byte capacity.
    fn register_unit_demands(
        &self,
        destination: RuntimeEndpoint,
        entries: Vec<super::exchange_unit::ExchangeDemandEntry>,
        stop: tokio_util::sync::CancellationToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: super::exchange_unit::ExchangeDemandCallback,
    );
    fn watch_unit_facts(
        &self,
        destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: super::exchange_unit::ExchangeGrantWake,
    ) -> Result<(), novarocks_failure_types::FailureFact>;
    fn forget_unit_facts(&self, stream: ExchangeStreamIdentity);
    /// Keep the retry activity through the timer, callback and their captures.
    /// A refused submission must destroy the callback before its activity.
    fn schedule_unit_retry(
        &self,
        delay: std::time::Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), novarocks_failure_types::FailureFact>;
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::runtime::execution_runtime::ExecutionRuntime;
    use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
    use crate::runtime::task::io::exchange_unit::*;
    use crate::runtime::task::io::{
        ExchangeReceiverKey, ExchangeReceiverPort, ExecutionRuntimeExchangeReceiverPort,
    };
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::{ExchangeSource, FragmentNodeId, TaskIdentity};
    use novarocks_execution_types::{StageId, TaskId};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    pub(crate) struct Fixture {
        pub(crate) runtime: Arc<ExecutionRuntime>,
        pub(crate) port: Arc<dyn ExchangeReceiverPort>,
        pub(crate) transport: Arc<UnitLoopback>,
        base: TaskIdentity,
        states: Mutex<HashMap<UniqueId, Arc<RuntimeState>>>,
    }
    impl Fixture {
        pub(crate) fn new() -> Arc<Self> {
            Self::with_runtime(crate::runtime::execution_runtime::test_execution_runtime())
        }
        pub(crate) fn with_runtime(runtime: Arc<ExecutionRuntime>) -> Arc<Self> {
            let port: Arc<dyn ExchangeReceiverPort> =
                Arc::new(ExecutionRuntimeExchangeReceiverPort::new(runtime.clone()));
            let transport = UnitLoopback::new(port.clone());
            let base = crate::runtime::task_control::test_support::Owner::new()
                .view(novarocks_execution_types::TaskFailurePhase::Execution)
                .identity();
            Arc::new(Self {
                runtime,
                port,
                transport,
                base,
                states: Mutex::new(HashMap::new()),
            })
        }
        pub(crate) fn state(&self, instance: UniqueId) -> Arc<RuntimeState> {
            let mut states = self.states.lock().unwrap();
            if let Some(state) = states.get(&instance) {
                return state.clone();
            }
            let identity = TaskIdentity::new(
                self.base.query_execution_id(),
                StageId::new(1).unwrap(),
                TaskId::new(u32::try_from(states.len() + 1).unwrap()).unwrap(),
                self.base.worker_process_id(),
            );
            let owner = crate::runtime::task_control::test_support::owner_for(identity);
            let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
                owner.view(novarocks_execution_types::TaskFailurePhase::Execution),
            )));
            let tracker =
                crate::runtime::mem_tracker::MemTracker::new_root("compiled Unit fixture Task");
            tracker.install_limit_once(64 * 1024 * 1024).unwrap();
            let state = Arc::new(RuntimeState::new(
                None,
                None,
                None,
                Some(instance),
                Some(1),
                Some(tracker),
                Some(self.runtime.clone()),
                control,
            ));
            states.insert(instance, state.clone());
            state
        }
        pub(crate) fn task(&self, instance: UniqueId) -> TaskIdentity {
            self.state(instance).error_state().task_identity().unwrap()
        }
        pub(crate) fn creation(
            &self,
            instance: UniqueId,
        ) -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
            let state = self.state(instance);
            crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                state.mem_tracker().unwrap().clone(), state.error_state().clone(),
            ).unwrap()
        }
        pub(crate) fn stream(
            &self,
            source: UniqueId,
            destination: UniqueId,
            node: i32,
            ordinal: u32,
        ) -> ExchangeStreamIdentity {
            ExchangeStreamIdentity::try_new(
                ExchangeSource::new(self.task(source), source, ordinal),
                self.task(destination),
                destination,
                FragmentNodeId::new(node),
            )
            .unwrap()
        }
        pub(crate) fn bind(&self, key: ExchangeReceiverKey, sources: &[UniqueId]) {
            let streams = sources
                .iter()
                .enumerate()
                .map(|(ordinal, source)| {
                    self.stream(
                        *source,
                        key.task_key,
                        key.node_id,
                        u32::try_from(ordinal).unwrap(),
                    )
                })
                .collect();
            self.port
                .bind_unit_receiver(
                    key,
                    streams,
                    self.state(key.task_key).error_state().clone(),
                    novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                        as u64,
                    None,
                )
                .unwrap();
        }
        pub(crate) fn destination(
            &self,
            destination: UniqueId,
            source: UniqueId,
            ordinal: u32,
            count: u32,
        ) -> crate::runtime::endpoint::TaskDestination {
            crate::runtime::endpoint::TaskDestination::new(
                destination,
                RuntimeEndpoint::new("127.0.0.1", 9030).unwrap(),
                source,
                ordinal,
                count,
            )
            .unwrap()
            .with_task_identity(self.task(destination))
        }
        pub(crate) fn assignment(
            &self,
            assignment: &crate::runtime::task::instance::TaskSinkAssignment,
        ) -> crate::runtime::task::instance::TaskSinkAssignment {
            use crate::runtime::task::instance::TaskSinkAssignment;
            let bind = |dest: crate::runtime::endpoint::TaskDestination| {
                let task = self.task(*dest.task_key());
                dest.with_task_identity(task)
            };
            match assignment {
                TaskSinkAssignment::StreamDestinations {
                    destinations,
                    sender_id,
                } => TaskSinkAssignment::StreamDestinations {
                    destinations: destinations.iter().cloned().map(bind).collect(),
                    sender_id: *sender_id,
                },
                TaskSinkAssignment::DestinationGroups { groups, sender_id } => {
                    TaskSinkAssignment::DestinationGroups {
                        groups: groups
                            .iter()
                            .map(|group| group.iter().cloned().map(bind).collect())
                            .collect(),
                        sender_id: *sender_id,
                    }
                }
                other => other.clone(),
            }
        }
        pub(crate) fn gates(
            &self,
            program: &novarocks_local_program::LocalProgram,
            assignment: &crate::runtime::task::instance::TaskSinkAssignment,
        ) -> Option<Arc<super::super::exchange_edge::ExchangeEdgeGates>> {
            use super::super::exchange_edge::{ExchangeDestinationKey, ExchangeEdgeGates};
            use crate::runtime::task::instance::TaskSinkAssignment;
            use crate::task_execution::domain::{EdgeOpenVersion, ExchangeEdgeId};
            let branches: Vec<_> = match assignment {
                TaskSinkAssignment::StreamDestinations { destinations, .. } => {
                    let mut branches = program.graph().stream_branches();
                    let branch = branches.next().expect("one exact stream branch");
                    assert!(
                        branches.next().is_none(),
                        "one assignment cannot cover multiple streams"
                    );
                    vec![(branch.dest_node_id(), destinations)]
                }
                TaskSinkAssignment::DestinationGroups { groups, .. } => {
                    assert_eq!(
                        program.graph().stream_branches().count(),
                        groups.len(),
                        "fixture groups cover every program output"
                    );
                    program
                        .graph()
                        .stream_branches()
                        .zip(groups)
                        .map(|(branch, group)| (branch.dest_node_id(), group))
                        .collect()
                }
                TaskSinkAssignment::None => return None,
            };
            let edges: Vec<_> = branches
                .into_iter()
                .enumerate()
                .map(|(index, (node, destinations))| {
                    (
                        ExchangeEdgeId::new(u32::try_from(index + 1).unwrap()).unwrap(),
                        destinations
                            .iter()
                            .map(|dest| ExchangeDestinationKey::new(*dest.task_key(), node))
                            .collect(),
                    )
                })
                .collect();
            let ids = edges.iter().map(|(id, _)| *id).collect::<Vec<_>>();
            let gates = ExchangeEdgeGates::try_new(edges).unwrap();
            gates.open(EdgeOpenVersion::new(1).unwrap(), &ids).unwrap();
            Some(gates)
        }
        pub(crate) fn sink(
            &self,
            program: &Arc<novarocks_local_program::LocalProgram>,
            assignment: &crate::runtime::task::instance::TaskSinkAssignment,
            instance: UniqueId,
            transmitter: Arc<dyn ExchangeFrameTransmitter>,
            result: Option<Box<dyn crate::exec::pipeline::operator_factory::OperatorFactory>>,
            gates: Option<Arc<super::super::exchange_edge::ExchangeEdgeGates>>,
        ) -> Result<
            Box<dyn crate::exec::pipeline::operator_factory::OperatorFactory>,
            crate::runtime::task::error::LocalTaskLaunchError,
        > {
            let assignment = self.assignment(assignment);
            let gates = gates.or_else(|| self.gates(program, &assignment));
            crate::runtime::task::sink::materialize_compiled_sink(
                program,
                &assignment,
                instance,
                transmitter,
                result,
                gates,
                &self.runtime,
                crate::exec::pipeline::driver_step::WorkPages::ENGINE,
            )
        }
    }

    pub(crate) struct UnitLoopback {
        port: Arc<dyn ExchangeReceiverPort>,
        watches: Arc<Mutex<HashMap<ExchangeStreamIdentity, ExchangeGrantWake>>>,
    }
    struct Listener(Arc<Mutex<HashMap<ExchangeStreamIdentity, ExchangeGrantWake>>>);
    impl ExchangeUnitStateListener for Listener {
        fn changed(&self, observation: ExchangeStreamObservation) {
            let wake = self.0.lock().unwrap().get(&observation.stream).cloned();
            if let Some(wake) = wake {
                wake(ExchangeGrantNotice::Facts(observation.facts));
            }
        }
    }
    impl UnitLoopback {
        pub(crate) fn new(port: Arc<dyn ExchangeReceiverPort>) -> Arc<Self> {
            let watches = Arc::new(Mutex::new(HashMap::new()));
            port.set_unit_state_listener(Arc::new(Listener(watches.clone())))
                .unwrap();
            Arc::new(Self { port, watches })
        }
        fn key(stream: ExchangeStreamIdentity) -> ExchangeReceiverKey {
            ExchangeReceiverKey {
                task_key: stream.destination_task_key(),
                node_id: stream.destination_node().get(),
            }
        }
    }
    impl ExchangeFrameTransmitter for UnitLoopback {
        fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
            true
        }
        fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
            true
        }
        fn deliver_unit(
            &self,
            frame: ExchangeUnitFrame,
            _stop: tokio_util::sync::CancellationToken,
            activity: ExchangeCallActivity,
            done: ExchangeDeliveryCallback,
        ) {
            let result = self
                .port
                .receive_unit(Self::key(frame.receiver.stream), frame.receiver);
            done(match result {
                Ok(receipt) => ExchangeCallOutcome::Observed(receipt),
                Err(failure) => ExchangeCallOutcome::Refused(failure),
            });
            drop(activity);
        }
        fn register_unit_demands(
            &self,
            _destination: RuntimeEndpoint,
            entries: Vec<ExchangeDemandEntry>,
            _stop: tokio_util::sync::CancellationToken,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            done: ExchangeDemandCallback,
        ) {
            let results = entries
                .into_iter()
                .map(|entry| {
                    (
                        entry.stream,
                        self.port
                            .register_unit_demand(Self::key(entry.stream), entry)
                            .map(|observation| observation.facts),
                    )
                })
                .collect();
            done(ExchangeDemandCallOutcome::Observed(results));
            drop(activity);
        }
        fn watch_unit_facts(
            &self,
            _destination: RuntimeEndpoint,
            stream: ExchangeStreamIdentity,
            wake: ExchangeGrantWake,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            self.watches.lock().unwrap().insert(stream, wake.clone());
            let observations = self.port.unit_sender_states(
                stream.source().task().worker_process_id(),
                None,
                usize::MAX,
            )?;
            if let Some(observation) = observations
                .into_iter()
                .find(|observation| observation.stream == stream)
            {
                wake(ExchangeGrantNotice::Facts(observation.facts));
            }
            Ok(())
        }
        fn forget_unit_facts(&self, stream: ExchangeStreamIdentity) {
            self.watches.lock().unwrap().remove(&stream);
        }
        fn schedule_unit_retry(
            &self,
            delay: std::time::Duration,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            task: Box<dyn FnOnce() + Send + 'static>,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                task();
                drop(activity);
            });
            Ok(())
        }
    }

    // Result-only programs have no outbound route; an accidental use fails the
    // fixture immediately instead of manufacturing receiver custody.
    pub(crate) struct UnusedTransport;
    impl ExchangeFrameTransmitter for UnusedTransport {
        fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
            true
        }
        fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
            true
        }
        fn deliver_unit(
            &self,
            _: ExchangeUnitFrame,
            _: tokio_util::sync::CancellationToken,
            _: ExchangeCallActivity,
            _: ExchangeDeliveryCallback,
        ) {
            panic!("result-only fixture attempted Unit delivery")
        }
        fn register_unit_demands(
            &self,
            _: RuntimeEndpoint,
            _: Vec<ExchangeDemandEntry>,
            _: tokio_util::sync::CancellationToken,
            _: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            _: ExchangeDemandCallback,
        ) {
            panic!("result-only fixture attempted demand registration")
        }
        fn watch_unit_facts(
            &self,
            _: RuntimeEndpoint,
            _: ExchangeStreamIdentity,
            _: ExchangeGrantWake,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            panic!("result-only fixture attempted subscription")
        }
        fn forget_unit_facts(&self, _: ExchangeStreamIdentity) {}
        fn schedule_unit_retry(
            &self,
            _: std::time::Duration,
            _: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            _: Box<dyn FnOnce() + Send + 'static>,
        ) -> Result<(), novarocks_failure_types::FailureFact> {
            panic!("result-only fixture attempted retry")
        }
    }
}

#[cfg(test)]
pub(crate) fn discard_exchange_transmitter() -> std::sync::Arc<dyn ExchangeFrameTransmitter> {
    std::sync::Arc::new(test_support::UnusedTransport)
}

#[cfg(test)]
pub(crate) fn in_process_test_exchange_receiver_port()
-> std::sync::Arc<dyn super::ExchangeReceiverPort> {
    std::sync::Arc::new(super::ExecutionRuntimeExchangeReceiverPort::new(
        crate::runtime::execution_runtime::test_execution_runtime(),
    ))
}

#[cfg(test)]
mod tests {
    use super::test_support::Fixture;
    use crate::runtime::task::io::exchange_unit::ExchangeDemandEntry;
    use crate::runtime::task::io::{ExchangeReceiverKey, ExchangeReceiverRegistration};
    use novarocks_cluster_types::UniqueId;

    #[test]
    fn eos_uses_exact_source_identity_when_legacy_sender_fields_collide() {
        let fixture = Fixture::new();
        let port = &fixture.port;
        let key = ExchangeReceiverKey {
            task_key: UniqueId::new(50, 60),
            node_id: 70,
        };
        let sources = [UniqueId::new(1, 1), UniqueId::new(2, 2)];
        let factory = fixture.creation(key.task_key);
        let layout = crate::exec::chunk::typed_fixture::layout(
            std::sync::Arc::new(arrow::datatypes::Schema::empty()),
            &[],
            &[],
        );
        port.register({
            let expected_chunk_schema = factory.create_compiled_chunk_schema(&layout).unwrap();
            ExchangeReceiverRegistration {
                key,
                expected_senders: 2,
                wire_chunk_schema: expected_chunk_schema.clone(),
                expected_chunk_schema,
                column_binding: crate::runtime::exchange::ExchangeColumnBinding::Positional,
                creation_factory: factory.clone(),
            }
        })
        .unwrap();
        fixture.bind(key, &sources);
        for (ordinal, source) in sources.into_iter().enumerate() {
            port.register_unit_demand(
                key,
                ExchangeDemandEntry::test_end(
                    fixture.stream(
                        source,
                        key.task_key,
                        key.node_id,
                        u32::try_from(ordinal).unwrap(),
                    ),
                    1,
                    0,
                ),
            )
            .unwrap();
        }
        let snapshot = port.snapshot(key).unwrap();
        assert_eq!(snapshot.finished_senders, 2);
        port.remove(key);
        assert!(port.snapshot(key).is_none());
        drop(factory);
        // The same Task owns schema construction and runtime execution.
        assert_eq!(
            fixture.state(key.task_key).mem_tracker().unwrap().current(),
            0
        );
    }
}
