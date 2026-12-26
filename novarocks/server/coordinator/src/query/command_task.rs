// SPDX-License-Identifier: Apache-2.0

//! The coordinator starts a command exactly once. A deadline can transfer
//! observation of that same task, never the command or its dispatch permit.

use super::*;
use futures::FutureExt;
use novarocks_query::cancellation::StatementDecision;
use novarocks_query::reclaim::RemainingQueryWork;
use novarocks_query::reclaim::{DetachedQuery, QueryWorkKind};
use tokio::time::Instant as Clock;

pub(super) struct CommandRoot {
    owner: Option<WorkOwner>,
    decision: Option<Arc<StatementDecision>>,
}
impl CommandRoot {
    pub(super) fn new(owner: WorkOwner, cancellation: &QueryCancellationView) -> Self {
        Self {
            owner: Some(owner),
            decision: cancellation.decision().cloned(),
        }
    }
    pub(super) fn returned(mut self) -> WorkOwner {
        self.owner.take().expect("command root returned once")
    }
}
impl Drop for CommandRoot {
    fn drop(&mut self) {
        if let Some(decision) = &self.decision {
            decision.preserve_command_root(&mut self.owner, None);
        }
        if let Some(owner) = self.owner.take() {
            owner.complete_after_terminal_cancel_settled();
        }
    }
}

impl CoordinatorQuerySession {
    /// No lease, next generation, or shared output slot is visible to the
    /// task. Dropping an old command cannot close a successor session.
    pub(super) fn command_context(
        &self,
        state: &SessionSqlState,
        admission: StatementAdmission,
    ) -> Self {
        Self {
            access: self.access.clone(),
            execution_authorization: self.execution_authorization.clone(),
            origin: self.origin.clone(),
            service: self.service.clone(),
            lease: Mutex::new(None),
            state: Arc::new(Mutex::new(state.clone())),
            prepared_statements: Mutex::default(),

            identity: self.identity.clone(),
            selection_inputs: self.selection_inputs.clone(),
            #[cfg(test)]
            selected_queries: Mutex::default(),
            admission: Default::default(),
            output_shape: Mutex::new(Some(admission.shape)),
        }
    }

    pub(super) async fn run_command<T: Send + 'static>(
        &self,
        decision: Arc<StatementDecision>,
        command: impl Future<Output = Result<T, QueryServiceError>> + Send + 'static,
    ) -> Result<T, QueryServiceError> {
        let returned = decision.start_command();
        let (mut reply, receive) = tokio::sync::oneshot::channel();
        let service = self.service.clone();
        let original = decision.clone();
        self.service.query_reaper.monitor(
            decision.query_id().clone(),
            QueryWorkKind::Statement,
            async move {
                let monitor = service.supervise_command(&original, returned, command);
                tokio::pin!(monitor);
                let result = tokio::select! {
                    result = &mut monitor => result,
                    () = reply.closed() => {
                        original.command_receiver_dropped();
                        monitor.await
                    }
                };
                let _ = reply.send(result);
            },
        );
        receive.await.unwrap_or_else(|_| {
            Err(decision.select_error(internal_error("command supervision stopped")))
        })
    }
}

impl CoordinatorQueryService {
    fn observe_command_exits(&self, decision: &Arc<StatementDecision>) -> bool {
        let mut pending = false;
        for mut work in decision.take_command_exits() {
            let original = match (&mut work).now_or_never() {
                Some(Ok(_)) => continue,
                Some(Err(original)) => Some(original),
                None => None,
            };
            pending = true;
            let query_id = decision.query_id().clone();
            let decision = decision.clone();
            let observer = self
                .query_control
                .reclaimer()
                .expect("execution cleanup owner")
                .clone();
            let local = Clock::now();
            let observed = query_id.clone();
            let monitor = async move {
                let info = |at: Clock| DetachedQuery {
                    query_id,
                    kind: QueryWorkKind::Blocking,
                    waited: at.elapsed(),
                    effects: decision.facts(),
                };
                if let Some(original) = original {
                    observer.retain(info(local), original);
                    return;
                }
                tokio::select! {
                    result = &mut work => if let Err(original) = result {
                        observer.retain(info(local), original);
                    },
                    at = decision.cleanup_due(local) => observer.continue_cleanup(info(at), work),
                }
            };
            self.query_reaper
                .monitor(observed, QueryWorkKind::Blocking, monitor);
        }
        pending
    }

    // Design: ADR-0406 (docs/adr/ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md)
    async fn supervise_command<T: Send + 'static>(
        &self,
        original_decision: &Arc<StatementDecision>,
        returned: novarocks_query::cancellation::CommandReturn,
        command: impl Future<Output = Result<T, QueryServiceError>> + Send + 'static,
    ) -> Result<T, QueryServiceError> {
        let decision = original_decision.clone();
        let control = &self.query_control;
        let reclaimer = control.reclaimer().expect("coordinator owns query cleanup");
        let custody = reclaimer.clone();
        let original = decision.clone();
        let mut command_job = novarocks_coordination_runtime::JobScope::new(move |jobs| {
            custody.retain(
                DetachedQuery {
                    query_id: original.query_id().clone(),
                    kind: original.cleanup_kind(),
                    waited: original
                        .first()
                        .map_or(std::time::Duration::ZERO, |first| first.at.elapsed()),
                    effects: original.facts(),
                },
                Box::new(jobs),
            );
        });
        assert!(
            command_job
                .spawn(&self.query_reaper.data, decision.token(), async move {
                    let _returned = returned;
                    command.await
                })
                .is_ok(),
            "fresh command scope is open"
        );
        let ready = tokio::select! {
            result = command_job.next() => Some(result.expect("one original command").1),
            _ = decision.due() => None,
        };
        let joined = match ready {
            Some(result) => result,
            None => {
                if let Some((cut, action)) = control.cut_command(&decision) {
                    let query_id = decision.query_id().clone();
                    let pending = self.observe_command_exits(&decision);
                    let completion = decision.clone();
                    let original_control = control.clone();
                    let join: RemainingQueryWork = Box::pin(async move {
                        let result = match command_job.next().await.expect("one original command").1
                        {
                            Ok(Ok(value)) => {
                                drop(value);
                                "returned"
                            }
                            Ok(Err(_)) => "failed",
                            Err(error) if error.is_panic() => "panicked",
                            Err(_) => "cancelled",
                        };
                        original_control.command_joined(&completion);
                        for job in completion.take_command_exits() {
                            job.await?;
                        }
                        Ok(result)
                    });
                    let tail: RemainingQueryWork = if let Some(action) = action {
                        Box::pin(async move {
                            let (command, source) = tokio::join!(join, action);
                            match (command, source) {
                                (Err(command), Err(source)) => {
                                    Err(Box::new((command, source)) as Box<dyn Send>)
                                }
                                (Err(original), _) | (_, Err(original)) => Err(original),
                                (Ok(status), Ok(_)) => Ok(status),
                            }
                        })
                    } else {
                        join
                    };
                    if pending {
                        // The executor still owns this work. Its waiting
                        // command must not contribute a second gauge.
                        let observer = reclaimer.clone();
                        let observed = query_id.clone();
                        let monitor = async move {
                            match tail.await {
                                Ok("returned") => (),
                                Ok(outcome) => tracing::warn!(
                                    %query_id, outcome, "Late command failed after CPU detachment"
                                ),
                                Err(original) => observer.retain(
                                    DetachedQuery {
                                        query_id,
                                        kind: QueryWorkKind::Blocking,
                                        waited: cut.first.at.elapsed(),
                                        effects: cut.facts,
                                    },
                                    original,
                                ),
                            }
                        };
                        self.query_reaper
                            .monitor(observed, QueryWorkKind::Blocking, monitor);
                    } else {
                        reclaimer.continue_cleanup(
                            DetachedQuery {
                                query_id,
                                kind: decision.cleanup_kind(),
                                waited: cut.first.at.elapsed(),
                                effects: cut.facts,
                            },
                            tail,
                        );
                    }
                    return Err(decision.terminal_error());
                }
                command_job.next().await.expect("one original command").1
            }
        };
        self.observe_command_exits(&decision);
        let error = match joined {
            Ok(Ok(result)) => {
                control.command_joined(&decision);
                return Ok(result);
            }
            Ok(Err(error)) => error,
            Err(error) if error.is_panic() => {
                let cause = novarocks_query::cpu::ExecutorJobFailure::panicked(error.into_panic());
                QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(cause),
                )
            }
            Err(_) => internal_error("command task stopped during runtime shutdown"),
        };
        decision.fail(error.clone());
        control.command_joined(&decision);
        Err(decision.select_error(error))
    }
}

#[cfg(test)]
mod tests;
