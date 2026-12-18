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

//! Exercise the private source author rows and their actual retirement.

use super::*;
use crate::control_runtime::actor::{CoordinatorEffect, TestActor};
use novarocks_control_runtime::{actor::ActorStep, transaction::RuntimeLedger};
use novarocks_control_runtime_core::{
    capacity::ResourceVector,
    identity::{ActorId, Tick},
    mailbox::InputEnvelope,
};
use novarocks_coordination_types::{ExecutionEffect, IdSeed, MonotonicInstant};
use novarocks_execution_types::{AttemptId, QueryExecutionId};
use novarocks_logical_execution::start::{
    InitialAttempt, LogicalBudgets, LogicalFinishBoundary, LogicalOutputMode, LogicalPolicy,
    ObservationBudgets,
};
use novarocks_query::api::{InstalledLogicalExecution, LogicalHostFact};
use std::{sync::atomic::AtomicUsize, task::Wake, time::Duration};

#[derive(Default)]
struct Probe(AtomicUsize);
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
struct Receiver(Arc<Mutex<Vec<LogicalInput>>>);
impl TestActor for Receiver {
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        input: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        assert!(step.charge(1));
        let CoordinatorInput::Logical(input) = input else {
            panic!("only original logical inputs expected")
        };
        self.0.lock().unwrap().push(*input);
    }
}
fn activation(n: u64, generation: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        71,
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(n).unwrap()).unwrap(),
        generation,
    )
}
fn start() -> LogicalStart {
    let first = activation(1, 12);
    LogicalStart {
        identity: first.execution().query_id(),
        actor_instance: first.actor(),
        policy: LogicalPolicy {
            effect: ExecutionEffect::None,
            output: LogicalOutputMode::CompletionOnly,
            finish: LogicalFinishBoundary::TaskCompletion,
            retain_diagnostics: false,
            root_carrier: None,
            internal_plan: None,
        },
        budgets: LogicalBudgets {
            remote_cleanup_timeout: Duration::from_millis(100),
            operation_wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
            observation: ObservationBudgets {
                diagnostics: Duration::from_millis(20),
                convergence: Duration::from_millis(90),
            },
        },
        first_attempt: InitialAttempt {
            activation: first,
            node_executions: Box::new([]),
        },
        statement_deadline: None,
        id_seed: IdSeed::new(7, 100),
        started_at: MonotonicInstant::ORIGIN,
    }
}
struct Fixture {
    ledger: RuntimeLedger,
    funding: LogicalFundingObligation,
    marker_author: Option<SourceFundingObligation>,
    runtime: ActorRuntime<CoordinatorActor>,
    inputs: LogicalInputs,
    installed: Arc<LogicalInstalledState>,
    seen: Arc<Mutex<Vec<LogicalInput>>>,
    probe: Arc<Probe>,
}
impl Fixture {
    fn new() -> Self {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let funding = LogicalFundingObligation::reserve(&ledger).unwrap();
        let start = start();
        let geometry = LogicalGeometry::derive(funding.scope().id(), &start).unwrap();
        let runtime = ActorRuntime::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let registration = runtime
            .register_bound(
                geometry.actor,
                funding.scope().clone(),
                CoordinatorActor::Test(Box::new(Receiver(Arc::clone(&seen)))),
                geometry.config,
            )
            .unwrap_or_else(|_| panic!("original logical input test actor"));
        let marker_author = reserve_author(&funding, 1);
        let marker = runtime
            .reserve_admitted_input_for(
                &registration,
                geometry.source(geometry.purposes + 20).unwrap(),
                InputClass::Lifecycle,
                marker_author.work(),
            )
            .unwrap()
            .into_standing_input()
            .unwrap_or_else(|_| panic!("original prepaid failure marker"));
        let probe = Arc::new(Probe::default());
        let wake = Waker::from(Arc::clone(&probe));
        let failure = LogicalInfrastructureFailure::new(marker, wake.clone());
        let installed = LogicalInstalledState::new(wake.clone(), Arc::clone(&failure));
        let inputs = LogicalInputs::reserve(
            &runtime,
            registration,
            &funding,
            &geometry,
            &start,
            Arc::clone(&installed),
            failure,
            wake,
        );
        Self {
            ledger,
            funding,
            marker_author: Some(marker_author),
            runtime,
            inputs,
            installed,
            seen,
            probe,
        }
    }
    fn scan(&mut self, exited: bool) -> InputProgress {
        self.inputs
            .progress(&self.runtime, exited, false, usize::MAX)
            .unwrap()
    }
    fn consume(&self) {
        assert!(self.runtime.poll_one(Tick(1)).unwrap());
    }
    fn finish(mut self) {
        self.inputs.close();
        let progress = self.scan(true);
        assert!(
            progress.complete,
            "all original input headers must really retire"
        );
        assert!(self.inputs.failure.close_marker_after_exit(false).unwrap());
        assert!(
            retire_author(
                &mut self.marker_author,
                &self.runtime,
                &self.inputs.registration
            )
            .unwrap()
        );
        self.funding.scope().close_external().unwrap();
        assert!(
            self.funding
                .progress(&self.runtime, &self.inputs.registration)
                .unwrap()
        );
        while let Some(host) = self.runtime.claim_host_actor() {
            host.release(false).unwrap();
        }
        self.runtime
            .remove_actor(self.inputs.registration.actor())
            .unwrap();
        self.ledger.remove_scope(self.funding.scope().id()).unwrap();
        assert!(
            self.ledger.is_empty(),
            "same original source reservations and Scope exit"
        );
    }
}
#[tokio::test]
async fn bootstrap_returns_after_original_fill_and_retires_without_long_cancel_observer_exit() {
    let mut f = Fixture::new();
    let publisher = f.inputs.bootstrap();
    publisher.publish_started().await.unwrap();
    assert!(
        f.inputs
            .bootstrap
            .original
            .lock()
            .position
            .as_ref()
            .unwrap()
            .in_flight()
            .unwrap()
            .is_some()
    );
    assert!(f.inputs.bootstrap.funding.is_some());
    assert!(!f.scan(false).complete);
    assert!(
        f.inputs.bootstrap.funding.is_some(),
        "actual Started retirement remains required"
    );
    f.consume();
    f.scan(false);
    assert!(
        f.inputs.bootstrap.funding.is_none(),
        "short publisher frame ended; long cancellation observer may remain"
    );
    assert!(
        f.inputs.globals[0].funding.is_some(),
        "no fabricated cancellation producer exit"
    );
    assert_eq!(publisher.publish_started().await, Err(LogicalSourceClosed));
    assert!(matches!(
        f.seen.lock().unwrap().as_slice(),
        [LogicalInput::Started]
    ));
    f.finish();
}
#[test]
fn shutdown_waits_for_same_retire_position_and_repeated_close_does_not_wake() {
    let mut f = Fixture::new();
    f.installed.requested_close.store(1, Ordering::Release);
    f.scan(false);
    let original = f.inputs.close_input.position.in_flight().unwrap().unwrap();
    f.installed.requested_close.store(2, Ordering::Release);
    for _ in 0..8 {
        assert!(!f.scan(false).progressed);
        assert_eq!(
            f.inputs.close_input.position.in_flight().unwrap(),
            Some(original)
        );
    }
    f.consume();
    f.scan(false);
    let shutdown = f.inputs.close_input.position.in_flight().unwrap().unwrap();
    assert_ne!(
        shutdown, original,
        "a new occurrence uses the same retired standing role"
    );
    f.consume();
    f.scan(false);
    let before = f.probe.0.load(Ordering::SeqCst);
    for _ in 0..16 {
        let progress = f.scan(false);
        assert!(!progress.progressed);
        assert!(!progress.more);
    }
    assert_eq!(
        f.probe.0.load(Ordering::SeqCst),
        before,
        "no wake for unchanged Retire/Shutdown"
    );
    assert!(matches!(
        f.seen.lock().unwrap().as_slice(),
        [
            LogicalInput::RegistryClose(RegistryClose::Retire),
            LogicalInput::RegistryClose(RegistryClose::Shutdown)
        ]
    ));
    f.finish();
}
#[tokio::test]
async fn exact_data_binding_is_idempotent_and_weak_wrong_kind_after_close_cannot_reopen_failure_marker()
 {
    let mut f = Fixture::new();
    let first = f.inputs.bind_data_activation(activation(1, 12)).unwrap();
    let repeated = f.inputs.bind_data_activation(activation(1, 12)).unwrap();
    assert!(Arc::ptr_eq(&first, &repeated));
    assert!(matches!(
        f.inputs.bind_data_activation(activation(1, 13)),
        Err(LogicalSourceRefusal::ForeignActivation)
    ));
    assert!(matches!(
        f.inputs.bind_data_activation(activation(2, 14)),
        Err(LogicalSourceRefusal::ForeignActivation)
    ));
    let mut weak = f.installed.source(LogicalSourceKind::Cancellation).unwrap();
    f.inputs.close();
    assert!(
        !f.scan(false).complete,
        "closed gate does not exit original producers"
    );
    assert_eq!(
        weak.send(LogicalHostFact::ConsumerClosed).await,
        Err(LogicalSourceClosed)
    );
    assert!(
        !f.inputs.failure.failed(),
        "closed wrong-kind handle cannot publish a late owner failure"
    );
    // Keeping original inert sender cells and weak caller views is not Work.
    f.finish();
    assert_eq!(
        weak.send(LogicalHostFact::ConsumerClosed).await,
        Err(LogicalSourceClosed)
    );
    drop((first, repeated));
}
#[test]
fn budgeted_scan_retires_other_inputs_but_keeps_exposed_ap_work_until_original_roles_close() {
    let mut f = Fixture::new();
    assert_eq!(f.inputs.ap_count(), 1);
    let registration = f.inputs.registration.clone();
    let author = f.inputs.ap_author(0).unwrap();
    let mut roles = Vec::new();
    {
        let class = InputClass::Lifecycle;
        roles.push(
            f.runtime
                .reserve_admitted_input_for(&registration, ActorId::new(91).unwrap(), class, author)
                .unwrap()
                .into_standing_input()
                .unwrap_or_else(|_| panic!("same original prepaid AP role")),
        );
    }
    f.inputs.close();
    let rows = f.inputs.data.len() + f.inputs.globals.len() + 2 + f.inputs.ap.len();
    for row in 0..rows {
        let progress = f.inputs.progress(&f.runtime, true, false, 1).unwrap();
        assert_eq!(progress.units, 1);
        assert_eq!(progress.more, row + 1 < rows);
        assert!(!progress.complete);
    }
    assert_eq!(
        f.inputs.live_authors, 1,
        "only the exposed original AP header remains"
    );
    assert!(f.inputs.ap[0].funding.is_some());
    for role in &mut roles {
        role.close_after_exit().unwrap();
    }
    f.inputs.ap_inputs_closed_after_producer_exit(0).unwrap();
    assert!(f.scan(true).complete);
    assert!(f.inputs.is_retired());
    f.finish();
}
