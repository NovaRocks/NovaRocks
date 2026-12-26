// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_query::session::StatementOutputShape;
use novarocks_query::session_control::{
    GovernedActionContext, GovernedStatementAction, StatementActionValue,
    StatementCommandCompletion, StatementCompletionProjection,
};
use std::{
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::oneshot;

struct Bound {
    entered: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
}
impl GovernedStatementAction for Bound {
    fn poll_action(
        &mut self,
        _: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if let Some(entered) = self.entered.take() {
            entered.send(()).unwrap();
        }
        std::pin::Pin::new(&mut self.release).poll(cx).map(|res| {
            res.unwrap();
            Ok(StatementActionValue::Ok(StatementCommandCompletion::empty()))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_command_receiver_preserves_the_original_join_and_cpu_exit() {
    crate::server::with_statement_service(
        novarocks_workload_control::WorkloadConfig {
            query_concurrency_limit: 1,
            ..Default::default()
        },
        Duration::from_secs(30),
        async |service, workload, request| {
            for outcome in ["return", "error", "panic"] {
                let session = service
                    .open_coordinator_statement_session(request(&service.query_control, "root"))
                    .unwrap();
                let owner = service
                    .query_control
                    .begin_queued_governed_query_statement(
                        session.token().unwrap(),
                        &service.workload_root_admission,
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                let decision = owner.decision().clone();
                let original = decision.clone();
                let (enter, entered) = oneshot::channel();
                let (release, wait) = oneshot::channel();
                let (cpu_release, cpu_wait) = std::sync::mpsc::channel::<()>();
                let (cpu_enter, cpu_entered) = oneshot::channel();
                let (cpu_exit, cpu_exited) = oneshot::channel();
                let dispatcher = service.dispatch_executor.clone();
                let control = service.query_control.clone();
                let work = async move {
                    let submitter = dispatcher.submitter();
                    let job = submitter
                        .start_claimed_job(submitter.claim_worker().unwrap(), move || {
                            let _ = cpu_enter.send(());
                            let _ = cpu_wait.recv();
                            let _ = cpu_exit.send(());
                        })
                        .unwrap();
                    original.observe_command_job(&job);
                    let mut waiter = None;
                    let mut action = Some(Box::new(Bound {
                        entered: Some(enter),
                        release: wait,
                    })
                        as Box<dyn GovernedStatementAction>);
                    control
                        .publish_statement_action_in(
                            &mut Some(owner),
                            &mut action,
                            StatementCompletionProjection::new(
                                StatementOutputShape::Empty,
                                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                                    Default::default(),
                                ),
                            ),
                            &mut waiter,
                        )
                        .unwrap()
                        .finish()
                        .unwrap();
                    let receipt = waiter.unwrap().await.unwrap();
                    let mut ready = None;
                    receipt
                        .take_ready_in(&mut ready)
                        .unwrap_or_else(|_| panic!("original command transfer"))
                        .finish()
                        .unwrap();
                    let _original = ready.unwrap();
                    match outcome {
                        "return" => Ok(()),
                        "error" => Err(internal_error("command failed")),
                        _ => panic!("command panic"),
                    }
                };
                let mut receive = Box::pin(session.run_command(decision.clone(), work));
                tokio::select! {
                    ()=async {entered.await.unwrap();cpu_entered.await.unwrap();}=>(),
                    _=&mut receive=>panic!("command returned before its action"),
                }
                drop(receive);
                tokio::time::timeout(Duration::from_secs(5), decision.cancellation().cancelled())
                    .await
                    .unwrap();
                let first = decision.first().unwrap();
                release.send(()).unwrap();
                tokio::time::timeout(
                    Duration::from_secs(5),
                    workload.wait_until_no_root_responsibilities(),
                )
                .await
                .unwrap();
                drop(cpu_release);
                cpu_exited.await.unwrap();
                session.close();
                assert_eq!(decision.first().unwrap(), first);
                assert_eq!(workload.snapshot().admitted_queries, 0);
                assert_eq!(service.query_reaper.retained_count(), 0);
                assert!(decision.take_command_exits().is_empty());
            }
        },
    )
    .await;
}
