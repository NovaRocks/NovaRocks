// SPDX-License-Identifier: Apache-2.0

//! The fixture driver and the loopback peer keep polling even when the FE data
//! worker is parked. Use a separate runtime for the role's control traffic.

use super::{ActorSendMode, run_actor_send, run_actor_send_on};
use crate::rpc::transport::ApplyEvent;
use novarocks_coordination_runtime::{CoordinationRuntime, TransportExecutor};
use novarocks_execution_types::OperationOutcome;
use std::{num::NonZeroUsize, sync::mpsc, time::Duration};
use tokio::runtime::{Builder, Handle};

pub(super) struct Isolated {
    pub data: Handle,
    pub control: TransportExecutor,
    pub warm: bool,
}

#[test]
fn control_and_failure_cleanup_reply_before_data_resumes_on_cold_and_warm_connections() {
    let data = Builder::new_multi_thread()
        .enable_all()
        .worker_threads(1)
        .build()
        .unwrap();
    let coordination = CoordinationRuntime::new(NonZeroUsize::MIN, 4 * 1024 * 1024, || {}).unwrap();
    let driver = Builder::new_current_thread().enable_all().build().unwrap();
    let (arrived, parked) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    #[expect(
        clippy::disallowed_methods,
        reason = "The test joins the parked worker and its witness before dropping the runtime."
    )]
    let blocker = data.handle().spawn(async move {
        arrived.send(()).unwrap();
        // Dropping the sender on unwind also releases this worker.
        let _ = blocked.recv();
    });
    parked.recv_timeout(Duration::from_secs(5)).unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "The test retains and awaits the original witness."
    )]
    let witness = data.handle().spawn(async {});
    for warm in [false, true] {
        let placement = Isolated {
            data: data.handle().clone(),
            control: coordination.executor().transport(),
            warm,
        };
        driver.block_on(run_actor_send_on(
            ActorSendMode::Send,
            Some(OperationOutcome::Accepted),
            Some(&placement),
        ));
        assert!(!witness.is_finished());
    }
    release.send(()).unwrap();
    driver.block_on(blocker).unwrap();
    driver.block_on(witness).unwrap();
    coordination.shutdown_timeout(Duration::from_secs(5));
}

#[tokio::test]
async fn withdrawal_before_and_after_the_send_gate_observes_materialization_and_submission() {
    for stage in [
        ApplyEvent::Waiting,
        ApplyEvent::Ready,
        ApplyEvent::Materialize,
    ] {
        run_actor_send(ActorSendMode::WithdrawAt(stage), None).await;
    }
}
