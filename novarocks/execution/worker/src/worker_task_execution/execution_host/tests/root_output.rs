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

//! The Root channel and its writer through one real Task: preparation that
//! fails, encoding that fails, and an abort before the first row.

use super::*;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::task_execution::status::TerminationDetail;
use novarocks_result_types::{FrozenRootOutput, InternalResultDomain};
use novarocks_worker::root_result_channel::RootResultChannel;
use std::sync::Weak;
use std::time::Instant;

const PATIENCE: Duration = Duration::from_secs(5);

fn await_fact(what: &str, mut fact: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !fact() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_refused_preparation_fails_its_task_and_returns_its_resources() {
    let after_prepare: fn(&OwnerFixture) =
        |fixture| fixture.host.reject_submit.store(true, Ordering::Release);
    let before_prepare: fn(&OwnerFixture) = |fixture| {
        fixture
            .facts
            .refuse_filter_session
            .store(true, Ordering::Release)
    };
    for (query, refuse) in [(91_210, after_prepare), (91_211, before_prepare)] {
        let fixture = OwnerFixture::new(query);
        refuse(&fixture);
        let root = fixture.identity(1);
        let receipt = fixture.create(
            &consistent_descriptor(root),
            &Body::bounded_root(FrozenRootOutput::CountOnly, &[]),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted);
        let status = fixture
            .node
            .wait_status(fixture.node_execution, root, PATIENCE, |status| {
                status.is_terminal()
            });
        assert_eq!(status.state(), TaskState::Failed);
        assert!(!status.installed());
        assert!(fixture.host.inner.task_runtime(root).is_none());
        let manager = fixture.manager.clone();
        drop(fixture);
        assert_eq!(
            manager.rpc_execution_resource_snapshot().active_fragments,
            0
        );
    }
}

#[test]
fn a_prepared_root_rolls_back_without_its_driver_executor_and_frees_its_channel() {
    let facts = Arc::new(StubNodeExecutionFacts::default());
    let manager = facts.query_manager.clone();
    let host = Arc::new(host(facts.clone()));
    let root = identity(91_232, 1, 1);
    let prepared_host = host.clone();
    let observed: Arc<Mutex<Weak<RootResultChannel>>> = Arc::default();
    let channel = observed.clone();
    inspect_rpc_receiver(
        &host,
        facts,
        consistent_descriptor(root),
        Body::bounded_root(FrozenRootOutput::CountOnly, &[1]).input(),
        None,
        move |result| {
            let installed = result.as_ref().expect("the bounded Root installs");
            assert_eq!(installed.facts().sink_kind(), FragmentSinkKind::Result);
            let runtime = prepared_host.task_runtime(root).unwrap();
            let installed = runtime.root_channel.as_ref().unwrap();
            assert_eq!(installed.spec().task, root);
            *channel.lock().unwrap() = Arc::downgrade(installed);
            prepared_host
                .execution_runtime
                .shutdown_driver_execution()
                .unwrap();
        },
    );
    assert!(host.task_runtime(root).is_none());
    assert!(
        observed.lock().unwrap().upgrade().is_none(),
        "rollback leaves no reference to the channel"
    );
    assert_eq!(
        manager.rpc_execution_resource_snapshot().active_fragments,
        0
    );
    assert!(host.execution_runtime.execution_health().is_healthy());
}

#[test]
fn an_encoding_failure_is_the_task_cause_and_ends_the_output() {
    let fixture = OwnerFixture::new(91_208);
    let root = fixture.identity(1);
    let (entered, reached) = std::sync::mpsc::sync_channel(1);
    let gate = Arc::new(CallbackGate {
        open: Mutex::new(false),
        changed: std::sync::Condvar::new(),
        started: Mutex::new(Some(entered)),
    });
    let pause = CallbackPause(gate.clone());
    fixture
        .host
        .inner
        .before_running
        .lock()
        .unwrap()
        .insert(root, Box::new(move || wait_callback_gate(&gate)));
    // Two bare integers are not a prepared write-commit artifact.
    let receipt = fixture.create(
        &consistent_descriptor(root),
        &Body::bounded_root(
            FrozenRootOutput::InternalFacts(InternalResultDomain::PreparedWriteCommitV1),
            &[1, 2],
        ),
    );
    assert_eq!(receipt.outcome(), OperationOutcome::Accepted);
    reached.recv_timeout(PATIENCE).unwrap();
    let source = fixture.reporter(root);
    let channel = fixture
        .host
        .inner
        .task_runtime(root)
        .unwrap()
        .root_channel
        .clone()
        .unwrap();
    let control = fixture.host.controls.lock().unwrap()[&root].clone();
    drop(pause);
    await_fact("the encoding failure ends its Task", || {
        source.current().unwrap().is_terminal()
    });
    let terminal = source.current().unwrap();
    assert_eq!(terminal.state(), TaskState::Failed);
    let Some(TerminationDetail::Failed(failure)) = terminal.termination() else {
        panic!("an encoding failure is a failure: {terminal:?}");
    };
    assert_eq!(failure.category(), TaskFailureCategory::Internal);
    let accepted = control.accepted().unwrap();
    let origin = accepted.originating_failure().unwrap();
    assert_ne!(
        origin.failure_fact(),
        super::super::RootHandoffMissing.failure_fact(),
        "the encoder's own cause wins"
    );
    assert_eq!(channel.snapshot().end_sequence, None);
}

#[test]
fn an_abort_seals_the_output_before_it_notifies_and_keeps_its_cause() {
    for (query, cause) in [
        (91_205, AbortCause::QueryFailed),
        (91_206, AbortCause::PeerTaskFailed),
        (91_207, AbortCause::Abandoned),
    ] {
        let fixture = OwnerFixture::new(query);
        let root = fixture.identity(1);
        // Hold the execution job between installation and its first driver.
        let (entered, reached) = std::sync::mpsc::sync_channel(1);
        let gate = Arc::new(CallbackGate {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            started: Mutex::new(Some(entered)),
        });
        let pause = CallbackPause(gate.clone());
        fixture
            .host
            .inner
            .before_running
            .lock()
            .unwrap()
            .insert(root, Box::new(move || wait_callback_gate(&gate)));
        let receipt = fixture.create(
            &consistent_descriptor(root),
            &Body::bounded_root(FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
        reached.recv_timeout(PATIENCE).unwrap();
        let source = fixture.reporter(root);
        let runtime = fixture.host.inner.task_runtime(root).unwrap();
        let channel = Arc::downgrade(runtime.root_channel.as_ref().unwrap());
        let connector = runtime.stop.view();
        drop(runtime);

        let control = fixture.host.controls.lock().unwrap()[&root].clone();
        let (sender, notified) = std::sync::mpsc::sync_channel(1);
        let at_notice = (control.clone(), source.clone(), channel);
        let first = AtomicBool::new(true);
        let observer = control.stop_observable().subscribe(Arc::new(move || {
            if first.swap(false, Ordering::AcqRel) {
                let (control, source, channel) = &at_notice;
                let sealed = channel.upgrade().is_some_and(|root| root.is_closed());
                sender
                    .send((
                        sealed,
                        source.current().unwrap(),
                        control.accepted(),
                        control.is_stopped(),
                    ))
                    .unwrap();
            }
        }));
        let original =
            super::super::super::tests::node_fixture::await_original(fixture.node.control.abort(
                novarocks_execution_types::AbortNodeExecution::new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    fixture.node_execution,
                    cause,
                ),
                fixture.node.deadline(),
            ))
            .expect("the Abort is delivered");
        drop(original);
        // The held job notifies once its paused step returns.
        assert_eq!(source.current().unwrap().state(), TaskState::Aborting);
        drop(pause);
        let (sealed, status, accepted, stopped) = notified.recv_timeout(PATIENCE).unwrap();
        await_fact("the connector sees the stop", || connector.is_stopped());
        await_fact("the held Task ends", || {
            source.current().unwrap().is_terminal()
        });
        drop(observer);
        assert!(sealed, "reads close before anyone hears of the stop");
        assert!(stopped, "the stop flag precedes its notification");
        assert_eq!(
            accepted.unwrap().neutral().conclusion(),
            &novarocks_execution_types::TaskConclusion::Terminated(TerminationDetail::Aborted(
                cause
            )),
        );
        assert_eq!(status.state(), TaskState::Aborting);
        let terminal = source.current().unwrap();
        assert_eq!(terminal.state(), TaskState::Aborted, "{terminal:?}");
        assert_eq!(
            terminal.termination(),
            Some(&TerminationDetail::Aborted(cause))
        );
    }
}
