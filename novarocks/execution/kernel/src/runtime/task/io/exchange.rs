//! Host-owned asynchronous transport boundary for exact Exchange units.

use crate::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::exchange_stream::ExchangeStreamFacts;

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
pub trait ExchangeSendTestHold: Send {
    /// Captured under the original sender lock before any demand can be offered.
    fn before_demand(&self, _head: novarocks_execution_types::exchange_stream::ExchangeUnitRange) {}

    fn run(
        self: Box<Self>,
        stop: novarocks_resource_api::stop::StopToken,
        activity: super::exchange_unit::ExchangeCallActivity,
        release: Box<dyn FnOnce(Result<(), novarocks_failure_types::FailureFact>) + Send>,
    );
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExchangeSendTestPhase {
    BeforeDemand,
    AfterCredit,
}

/// All implementations explicitly install the Unit/End, demand and observation
/// contract. Data call activity remains with its actual request owner through
/// exit, independently of receipt, timeout or cancellation observations.
pub trait ExchangeFrameTransmitter: Send + Sync + 'static {
    /// Pure sizing against the target returned by the receiving Worker.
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
    fn test_send_rows(
        &self,
        _frame: &super::exchange_unit::ExchangeUnitReceiverFrame,
        _previous: u64,
        _first_rows: u64,
    ) {
    }
    #[cfg(novarocks_dev_controls)]
    fn test_send_backlog_sealed(
        &self,
        _stream: ExchangeStreamIdentity,
        _retained_units: usize,
        _retained_wire_bytes: usize,
    ) {
    }
    #[cfg(novarocks_dev_controls)]
    fn test_send_hold(
        &self,
        _stream: ExchangeStreamIdentity,
        _phase: ExchangeSendTestPhase,
    ) -> Result<Option<Box<dyn ExchangeSendTestHold>>, novarocks_failure_types::FailureFact> {
        Ok(None)
    }
    /// Observe only a successfully merged typed receiver close, regardless of
    /// whether it arrived through delivery, demand or a grant subscription.
    /// The caller has released the original sender's state lock.
    fn normal_close_accepted(&self, _notice: ExchangeNormalCloseAccepted) {}
    fn deliver_unit(
        &self,
        frame: super::exchange_unit::ExchangeUnitFrame,
        stop: novarocks_resource_api::stop::StopToken,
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
        stop: novarocks_resource_api::stop::StopToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: super::exchange_unit::ExchangeDemandCallback,
    );
    fn watch_unit_facts(
        &self,
        destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: super::exchange_unit::ExchangeGrantWake,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration,
        novarocks_failure_types::FailureFact,
    >;
    /// Keep the retry activity through the timer, callback and their captures.
    /// Report a refused submission through the original callback before exit.
    fn schedule_unit_retry(
        &self,
        delay: std::time::Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
    );
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) mod test_support {
    use super::*;
    use crate::exec::pipeline::binding::ExchangeBindings;
    #[cfg(test)]
    use crate::runtime::exchange::ExchangeEndpointInput;
    use crate::runtime::exchange::{EXCHANGE_ROUTE_NOT_HELD, ExchangeKey, ExchangeReceiveEndpoint};
    use crate::runtime::execution_runtime::ExecutionRuntime;
    use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
    use crate::runtime::task::instance::ExchangeInputAssignments;
    use crate::runtime::task::io::exchange_unit::*;
    use novarocks_cluster_types::UniqueId;
    #[cfg(test)]
    use novarocks_execution_types::ExchangeInputOrder;
    use novarocks_execution_types::{
        ExchangeDeliveryRequirement, ExchangeInbound, ExchangeSource, ExchangeTopology,
        FragmentNodeId, StageId, TaskId, TaskIdentity, failure::FailureProjection,
    };
    use novarocks_failure_types::FailureFact;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// Stands in for the node executions that hold a Worker's inputs.
    #[derive(Default)]
    struct Inputs(Mutex<HashMap<ExchangeKey, Arc<ExchangeReceiveEndpoint>>>);
    impl Inputs {
        fn hold(&self, endpoint: &Arc<ExchangeReceiveEndpoint>) {
            let mut inputs = self.0.lock().unwrap();
            let previous = inputs.insert(endpoint.key(), Arc::clone(endpoint));
            assert!(previous.is_none(), "one endpoint per Task input");
        }
        fn find(
            &self,
            stream: ExchangeStreamIdentity,
        ) -> Result<Arc<ExchangeReceiveEndpoint>, FailureFact> {
            let key = ExchangeKey {
                task: stream.destination(),
                node_id: stream.destination_node().get(),
            };
            let inputs = self.0.lock().unwrap();
            inputs.get(&key).cloned().ok_or(EXCHANGE_ROUTE_NOT_HELD)
        }
    }

    pub(crate) struct Fixture {
        pub(crate) runtime: Arc<ExecutionRuntime>,
        inputs: Arc<Inputs>,
        pub(crate) transport: Arc<UnitLoopback>,
        base: TaskIdentity,
        states: Mutex<HashMap<UniqueId, Arc<RuntimeState>>>,
    }
    impl Fixture {
        #[cfg(test)]
        pub(crate) fn new() -> Arc<Self> {
            Self::with_runtime(crate::runtime::execution_runtime::test_execution_runtime())
        }
        pub(crate) fn with_runtime(runtime: Arc<ExecutionRuntime>) -> Arc<Self> {
            let inputs = Arc::new(Inputs::default());
            let transport = UnitLoopback::new(&runtime, inputs.clone());
            let base = crate::runtime::task_control::test_support::Owner::new()
                .view(novarocks_execution_types::TaskFailurePhase::Execution)
                .identity();
            Arc::new(Self {
                runtime,
                inputs,
                transport,
                base,
                states: Mutex::new(HashMap::new()),
            })
        }
        pub(crate) fn state(&self, instance: UniqueId) -> Arc<RuntimeState> {
            self.state_with(
                instance,
                crate::runtime::task_control::test_support::owner_for,
            )
        }

        #[cfg(test)]
        pub(crate) fn measured_state(&self, instance: UniqueId) -> Arc<RuntimeState> {
            self.state_with(
                instance,
                crate::runtime::task_control::test_support::Owner::measured_for,
            )
        }

        fn state_with(
            &self,
            instance: UniqueId,
            owner: fn(TaskIdentity) -> Arc<crate::runtime::task_control::test_support::Owner>,
        ) -> Arc<RuntimeState> {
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
            let owner = owner(identity);
            let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
                owner.view(novarocks_execution_types::TaskFailurePhase::Execution),
            )));
            let state = Arc::new(RuntimeState::new(
                None,
                None,
                None,
                Some(instance),
                Some(self.runtime.clone()),
                control,
            ));
            states.insert(instance, state.clone());
            state
        }
        pub(crate) fn task(&self, instance: UniqueId) -> TaskIdentity {
            self.state(instance).error_state().task_identity().unwrap()
        }
        #[cfg(test)]
        pub(crate) fn instance(&self, task: TaskIdentity) -> UniqueId {
            *self
                .states
                .lock()
                .unwrap()
                .iter()
                .find(|(_, state)| state.error_state().task_identity() == Some(task))
                .expect("fixture owns this task")
                .0
        }
        pub(crate) fn creation(
            &self,
            instance: UniqueId,
        ) -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
            let state = self.state(instance);
            crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                crate::runtime::layout_probe::LayoutProbe::new("unit construction"), state.error_state().clone(),
            ).unwrap()
        }
        #[cfg(test)]
        pub(crate) fn stream(
            &self,
            source: UniqueId,
            destination: UniqueId,
            node: i32,
            ordinal: u32,
        ) -> ExchangeStreamIdentity {
            ExchangeStreamIdentity::try_new(
                ExchangeSource::new(self.task(source), ordinal),
                self.task(destination),
                FragmentNodeId::new(node),
            )
            .unwrap()
        }
        /// One input's frozen roster, with its senders in ordinal order.
        fn inbound(
            &self,
            node: i32,
            delivery: ExchangeDeliveryRequirement,
            sources: &[UniqueId],
        ) -> ExchangeInbound {
            let sources = (0..)
                .zip(sources)
                .map(|(ordinal, source)| ExchangeSource::new(self.task(*source), ordinal))
                .collect();
            ExchangeInbound::try_new(FragmentNodeId::new(node), sources, delivery).unwrap()
        }
        /// The assignments of a Task that has exactly these inputs.
        pub(crate) fn assignments(
            &self,
            inputs: &[(i32, ExchangeDeliveryRequirement, &[UniqueId])],
        ) -> ExchangeInputAssignments {
            let inbound = inputs
                .iter()
                .map(|(node, delivery, sources)| self.inbound(*node, *delivery, sources))
                .collect();
            let topology = ExchangeTopology::try_new(Vec::new(), inbound).unwrap();
            ExchangeInputAssignments::new(topology.inbound_index().clone())
        }
        pub(crate) fn try_receivers(
            &self,
            program: &novarocks_local_program::LocalProgram,
            instance: UniqueId,
            assignments: &ExchangeInputAssignments,
            creation: &Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
        ) -> Result<
            Vec<Arc<ExchangeReceiveEndpoint>>,
            crate::exec::pipeline::operator::ConstructionFailure,
        > {
            crate::runtime::task::exchange::build_compiled_exchange_endpoints(
                program,
                Some(self.task(instance)),
                assignments,
                Some(&self.runtime),
                creation,
                self.state(instance).error_state().clone(),
                None,
                #[cfg(novarocks_dev_controls)]
                None,
            )
        }
        /// Build the program's receivers and let the loopback reach them.
        /// `sources` names the senders of one source fragment.
        pub(crate) fn receivers(
            &self,
            program: &novarocks_local_program::LocalProgram,
            instance: UniqueId,
            sources: impl Fn(&novarocks_local_program::CompiledExchangeInput) -> Vec<UniqueId>,
        ) -> ExchangeBindings {
            let inputs = program
                .exchange_inputs()
                .values()
                .map(|input| {
                    let node = i32::try_from(input.receiver_node).unwrap();
                    (node, input.delivery, sources(input))
                })
                .collect::<Vec<_>>();
            let inputs = inputs
                .iter()
                .map(|(node, delivery, sources)| (*node, *delivery, sources.as_slice()))
                .collect::<Vec<_>>();
            let endpoints = self
                .try_receivers(
                    program,
                    instance,
                    &self.assignments(&inputs),
                    &self.creation(instance),
                )
                .expect("compiled receivers");
            let mut bindings = ExchangeBindings::default();
            for endpoint in endpoints {
                self.inputs.hold(&endpoint);
                bindings.insert(endpoint.key().node_id, endpoint);
            }
            bindings
        }
        /// One receiver whose wire and local columns are both `layout`.
        #[cfg(test)]
        pub(crate) fn receiver(
            &self,
            key: ExchangeKey,
            sources: &[UniqueId],
            order: ExchangeInputOrder,
            layout: &novarocks_local_program::StaticLayout,
        ) -> Arc<ExchangeReceiveEndpoint> {
            self.receiver_with(key, sources, layout, |input| input.order = order)
        }
        #[cfg(test)]
        pub(crate) fn receiver_with(
            &self,
            key: ExchangeKey,
            sources: &[UniqueId],
            layout: &novarocks_local_program::StaticLayout,
            configure: impl FnOnce(&mut ExchangeEndpointInput),
        ) -> Arc<ExchangeReceiveEndpoint> {
            let instance = self.instance(key.task);
            let creation = self.creation(instance);
            let schema = creation.create_compiled_chunk_schema(layout).unwrap();
            let roster = [(
                key.node_id,
                ExchangeDeliveryRequirement::DemandDriven,
                sources,
            )];
            let mut input = ExchangeEndpointInput {
                key,
                inbound: self.assignments(&roster).inbound().clone(),
                order: ExchangeInputOrder::Unordered,
                wire_schema: schema.clone(),
                local_schema: schema,
                creation_factory: creation,
                control: self.state(instance).error_state().clone(),
                memory: None,
                #[cfg(novarocks_dev_controls)]
                observer: None,
            };
            configure(&mut input);
            let factory = self.runtime.exchange_endpoint_factory();
            let endpoint = factory.create(input).unwrap();
            self.inputs.hold(&endpoint);
            endpoint
        }
        pub(crate) fn destination(
            &self,
            destination: UniqueId,
            ordinal: u32,
            count: u32,
        ) -> crate::runtime::endpoint::TaskDestination {
            crate::runtime::endpoint::TaskDestination::new(
                self.task(destination),
                RuntimeEndpoint::new("127.0.0.1", 9030).unwrap(),
                ordinal,
                count,
            )
            .unwrap()
        }
        pub(crate) fn gates(
            &self,
            program: &novarocks_local_program::LocalProgram,
            assignment: &crate::runtime::task::instance::TaskSinkAssignment,
        ) -> Option<Arc<super::super::exchange_edge::ExchangeEdgeGates>> {
            use super::super::exchange_edge::{ExchangeDestinationKey, ExchangeEdgeGates};
            use crate::runtime::task::instance::TaskSinkAssignment;
            use crate::task_execution::domain::ExchangeEdgeId;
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
                            .map(|dest| ExchangeDestinationKey::new(dest.task_identity(), node))
                            .collect(),
                    )
                })
                .collect();
            let ids = edges.iter().map(|(id, _)| *id).collect::<Vec<_>>();
            let gates = ExchangeEdgeGates::try_new(edges).unwrap();
            gates.open(&ids).unwrap();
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
            let gates = gates.or_else(|| self.gates(program, assignment));
            crate::runtime::task::sink::materialize_compiled_sink(
                program,
                assignment,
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
        inputs: Arc<Inputs>,
        watches: Arc<Mutex<HashMap<ExchangeStreamIdentity, ExchangeGrantWake>>>,
    }
    struct Listener(Arc<Mutex<HashMap<ExchangeStreamIdentity, ExchangeGrantWake>>>);
    impl ExchangeUnitStateListener for Listener {
        fn changed(&self, observation: ExchangeStreamObservation) {
            let wake = self.0.lock().unwrap().get(&observation.stream).cloned();
            if let Some(wake) = wake {
                wake.deliver(ExchangeGrantNotice::Facts(observation.facts));
            }
        }
    }
    impl UnitLoopback {
        fn new(runtime: &ExecutionRuntime, inputs: Arc<Inputs>) -> Arc<Self> {
            let watches = Arc::new(Mutex::new(HashMap::new()));
            runtime
                .exchange_endpoint_factory()
                .set_listener(Arc::new(Listener(watches.clone())))
                .unwrap();
            Arc::new(Self { inputs, watches })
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
            _stop: novarocks_resource_api::stop::StopToken,
            activity: ExchangeCallActivity,
            done: ExchangeDeliveryCallback,
        ) {
            let result = self
                .inputs
                .find(frame.receiver.stream)
                .and_then(|endpoint| {
                    endpoint
                        .deliver(frame.receiver)
                        .map_err(|refusal| refusal.failure_fact())
                });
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
            _stop: novarocks_resource_api::stop::StopToken,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            done: ExchangeDemandCallback,
        ) {
            let results = entries
                .into_iter()
                .map(|entry| {
                    let stream = entry.stream;
                    let facts = self.inputs.find(stream).and_then(|endpoint| {
                        endpoint
                            .register(entry)
                            .map(|observation| observation.facts)
                            .map_err(|refusal| refusal.failure_fact())
                    });
                    (stream, facts)
                })
                .collect();
            done(ExchangeDemandCallOutcome::Observed(
                std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap(),
                results,
            ));
            drop(activity);
        }
        fn watch_unit_facts(
            &self,
            _destination: RuntimeEndpoint,
            stream: ExchangeStreamIdentity,
            wake: ExchangeGrantWake,
        ) -> Result<
            crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration,
            novarocks_failure_types::FailureFact,
        > {
            self.watches.lock().unwrap().insert(stream, wake.clone());
            let mut current = None;
            if let Ok(endpoint) = self.inputs.find(stream) {
                let source = stream.source().task().worker_process_id();
                endpoint.visit_open_streams(source, None, |observation| {
                    if observation.stream == stream {
                        current = Some(observation.facts);
                    }
                });
            }
            if let Some(facts) = current {
                wake.deliver(ExchangeGrantNotice::Facts(facts));
            }
            let watches = self.watches.clone();
            Ok(ExchangeGrantRegistration::new(move || {
                let mut table = watches.lock().unwrap();
                if table
                    .get(&stream)
                    .is_some_and(|entry| entry.same_watch(&wake))
                {
                    table.remove(&stream);
                }
            }))
        }
        #[cfg_attr(
            not(test),
            expect(
                clippy::disallowed_methods,
                reason = "The development-only loopback holds the sender's ExchangeCallActivity through the retry callback and reports exit on drop."
            )
        )]
        fn schedule_unit_retry(
            &self,
            delay: std::time::Duration,
            activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            task: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
        ) {
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                task(Ok(()));
                drop(activity);
            });
        }
    }

    // Result-only programs have no outbound route; an accidental use fails the
    // fixture immediately instead of manufacturing receiver custody.
    #[cfg(test)]
    pub(crate) struct UnusedTransport;
    #[cfg(test)]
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
            _: novarocks_resource_api::stop::StopToken,
            _: ExchangeCallActivity,
            _: ExchangeDeliveryCallback,
        ) {
            panic!("result-only fixture attempted Unit delivery")
        }
        fn register_unit_demands(
            &self,
            _: RuntimeEndpoint,
            _: Vec<ExchangeDemandEntry>,
            _: novarocks_resource_api::stop::StopToken,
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
        ) -> Result<
            crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration,
            novarocks_failure_types::FailureFact,
        > {
            panic!("result-only fixture attempted subscription")
        }
        fn schedule_unit_retry(
            &self,
            _: std::time::Duration,
            _: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
            _: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
        ) {
            panic!("result-only fixture attempted retry")
        }
    }
}

#[cfg(test)]
pub(crate) fn discard_exchange_transmitter() -> std::sync::Arc<dyn ExchangeFrameTransmitter> {
    std::sync::Arc::new(test_support::UnusedTransport)
}

#[cfg(test)]
mod tests {
    use super::test_support::Fixture;
    use crate::runtime::exchange::ExchangeKey;
    use crate::runtime::task::io::exchange_unit::ExchangeDemandEntry;
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution_types::ExchangeInputOrder;

    #[test]
    fn eos_uses_exact_source_identity_when_legacy_sender_fields_collide() {
        let fixture = Fixture::new();
        let key = ExchangeKey {
            task: fixture.task(UniqueId::new(50, 60)),
            node_id: 70,
        };
        let sources = [UniqueId::new(1, 1), UniqueId::new(2, 2)];
        let layout = crate::exec::chunk::typed_fixture::layout(
            std::sync::Arc::new(arrow::datatypes::Schema::empty()),
            &[],
            &[],
        );
        let endpoint = fixture.receiver(key, &sources, ExchangeInputOrder::Unordered, &layout);
        for (ordinal, source) in sources.into_iter().enumerate() {
            endpoint
                .register(ExchangeDemandEntry::test_end(
                    fixture.stream(
                        source,
                        UniqueId::new(50, 60),
                        key.node_id,
                        u32::try_from(ordinal).unwrap(),
                    ),
                    1,
                    0,
                ))
                .unwrap();
        }
        assert_eq!(endpoint.snapshot().finished_senders, 2);
    }
}
