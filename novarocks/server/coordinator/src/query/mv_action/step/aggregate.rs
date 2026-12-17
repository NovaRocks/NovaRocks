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

//! Private state computation and publication owned by the original refresh step.

use super::{MvPhase, MvPhaseFailure, StepExecution, StepPort, new_publication, service};
use crate::query::statement_publication::{CommittedWriteEffect, StatementPublication};
use novarocks_connector_api::connector::{ConnectorRequestContext, ExternalMutationEffect};
use novarocks_connector_types::LakePublicationDisposition;
use novarocks_mv::aggregate_refresh::AggregateStateWrite;
use novarocks_query::{
    api::{StatementBackendHealthFailure, StatementExternalEffectDisposition},
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use std::task::{Context, Poll};

pub(super) struct AggregatePhasePlan {
    pub(super) prior_state_snapshot: Option<i64>,
    pub(super) write: AggregateStateWrite,
}

enum Phase {
    Activate,
    Compute,
    Freeze,
    Publish,
    PrepareResult(Option<i64>),
    Done,
}

pub(super) struct AggregatePhase {
    plan: AggregatePhasePlan,
    phase: Phase,
    distributed_phase: Option<MvPhase>,
    publication: Option<StatementPublication>,
    context: Option<ConnectorRequestContext>,
}

impl AggregatePhase {
    pub(super) fn new(plan: AggregatePhasePlan) -> Self {
        let phase = if plan.write == AggregateStateWrite::None {
            Phase::PrepareResult(None)
        } else {
            Phase::Activate
        };
        Self {
            plan,
            phase,
            distributed_phase: None,
            publication: None,
            context: None,
        }
    }

    pub(super) fn result_prepared(&self) -> bool {
        matches!(self.phase, Phase::Done)
    }

    pub(super) fn effect(&self) -> Option<StatementExternalEffectDisposition> {
        let publication = self.publication.as_ref()?;
        match publication.received_committed_effect() {
            Some(ExternalMutationEffect::Applied) => {
                Some(StatementExternalEffectDisposition::KnownCommitted)
            }
            Some(ExternalMutationEffect::NoOp) => None,
            None => match publication.disposition() {
                Some(LakePublicationDisposition::KnownUncommitted) => {
                    Some(StatementExternalEffectDisposition::KnownUncommitted)
                }
                Some(LakePublicationDisposition::CommitUnknown) => {
                    Some(StatementExternalEffectDisposition::CommitUnknown)
                }
                _ => None,
            },
        }
    }

    pub(super) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.distributed_phase
            .as_ref()
            .and_then(MvPhase::local_health_failure)
            .or_else(|| {
                self.publication
                    .as_ref()
                    .and_then(StatementPublication::local_health_failure)
            })
    }

    pub(super) fn poll_live_tails(&mut self, cx: &mut Context<'_>) {
        if let Some(distributed_phase) = self.distributed_phase.as_mut() {
            distributed_phase.poll_ready_tail(cx);
        }
        if let Some(publication) = self.publication.as_mut()
            && publication.committed_needed().is_some()
        {
            let _ = publication.poll_retirement(cx);
        }
    }

    pub(super) fn poll_closed(
        &mut self,
        execution: &StepExecution,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        let closed = match self.distributed_phase.as_mut() {
            Some(distributed_phase) => match distributed_phase.poll_closed(cx) {
                Poll::Ready(Ok(())) => true,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => false,
            },
            None => true,
        };
        let source = execution
            .source
            .as_ref()
            .expect("original aggregate refresh source");
        let session = source.state_session();
        if closed && self.publication.is_none() && session.is_some() {
            if execution.future.is_some() {
                return Poll::Pending;
            }
            let (target, attempt, context) = source
                .state_publication_identity()
                .map_err(|_| execution.retained_health.clone())?;
            self.publication = Some(
                new_publication(&target, &attempt)
                    .map_err(|_| execution.retained_health.clone())?,
            );
            self.context = Some(context);
        }
        let mut pending = !closed;
        if let Some(publication) = self.publication.as_mut() {
            if closed && (publication.call.is_some() || publication.disposition().is_none()) {
                pending |= publication
                    .poll_settle(
                        session.as_ref(),
                        self.context
                            .as_ref()
                            .expect("original state write request context"),
                        true,
                        cx,
                    )
                    .is_pending();
            }
            pending |= publication.poll_retirement(cx).is_pending();
            if !pending && publication.disposition().is_some() {
                publication
                    .freeze_terminal()
                    .map_err(|_| execution.retained_health.clone())?;
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }

    pub(super) fn poll(
        &mut self,
        port: &mut StepPort<'_, '_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), MvPhaseFailure>> {
        let execution = &mut port.execution;
        let source = execution
            .source
            .as_ref()
            .expect("original aggregate refresh source")
            .clone();
        loop {
            match self.phase {
                Phase::Activate => {
                    if execution.future.is_none() {
                        execution.future = Some(source.activate_state());
                    }
                    match execution.poll_phase(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(result) => result?,
                    }
                    let mut handoff = None;
                    source.take_in(&mut handoff)?;
                    let (initial, assembly) = handoff.expect("original state computation");
                    self.distributed_phase = Some(
                        MvPhase::new(
                            execution.root.clone(),
                            initial,
                            port.input.services.launcher.clone(),
                            assembly,
                            #[cfg(novarocks_dev_controls)]
                            None,
                        )
                        .use_as_auxiliary(),
                    );
                    self.phase = Phase::Compute;
                }
                Phase::Compute => {
                    let distributed_phase = self
                        .distributed_phase
                        .as_mut()
                        .expect("installed state computation");
                    match distributed_phase.poll_ready(
                        &(
                            port.input.services.blocking.clone(),
                            port.input.services.data.clone(),
                        ),
                        port.io,
                        port.owner,
                        cx,
                    ) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(result) => result?,
                    }
                    let counts = distributed_phase.delete_verification();
                    #[cfg(novarocks_dev_controls)]
                    let counts = if self.plan.write == AggregateStateWrite::Incremental
                        && distributed_phase.verified_coverage()
                        && counts.is_some()
                        && let Some(controls) = &port.input.services.controls
                        && let Some(target) = source.refresh_identity()?.map(|(target, _)| target)
                        && controls
                            .omit_aggregate_state_summary(
                                target
                                    .catalog()
                                    .ok_or_else(|| service("Aggregate MV has no catalog"))?,
                                target.namespace(),
                                target.name(),
                            )
                            .map_err(service)?
                    {
                        None
                    } else {
                        counts
                    };
                    verify_state_computation(
                        self.plan.write,
                        distributed_phase.verified_coverage(),
                        counts,
                    )?;
                    self.phase = Phase::Freeze;
                }
                Phase::Freeze => {
                    if execution.future.is_none() {
                        execution.future = Some(source.precommit_state());
                    }
                    match execution.poll_phase(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(result) => result?,
                    }
                    let (target, attempt, context) = source.state_publication_identity()?;
                    self.publication = Some(new_publication(&target, &attempt)?);
                    self.context = Some(context);
                    self.phase = Phase::Publish;
                }
                Phase::Publish => {
                    let publication = self
                        .publication
                        .as_mut()
                        .expect("original state publication");
                    if publication.call.is_none()
                        && let Some(error) = self
                            .distributed_phase
                            .as_mut()
                            .expect("original state computation")
                            .poll_supervision_failure(cx)
                    {
                        return Poll::Ready(Err(
                            novarocks_query::session_outcome::governed_query_execution_error(error)
                                .into(),
                        ));
                    }
                    let session = source
                        .state_session()
                        .ok_or_else(|| service("MV state publication lost its original session"))?;
                    if publication
                        .poll_settle(
                            Some(&session),
                            self.context
                                .as_ref()
                                .expect("state publication request context"),
                            false,
                            cx,
                        )
                        .is_pending()
                    {
                        return Poll::Pending;
                    }
                    if let Some((_, Some(observed))) = publication.unknown_evidence() {
                        tracing::info!(
                            publication_id = %observed.publication_id,
                            asserted_parent = ?observed.evidence.asserted_parent,
                            candidate_snapshot = observed.evidence.preselected_snapshot,
                            observed_main = ?observed.observed_current_snapshot,
                            conclusion = ?observed.conclusion,
                            "{}", novarocks_observation_markers::MV_AGGREGATE_STATE_ADJUDICATED,
                        );
                    }
                    publication.select(None)?;
                    let snapshot = state_publication_snapshot(
                        self.plan.write,
                        self.plan.prior_state_snapshot,
                        publication.committed_effect(),
                    )?;
                    publication.local_finalization = Some(Ok(()));
                    publication.freeze_terminal()?;
                    self.phase = Phase::PrepareResult(snapshot);
                }
                Phase::PrepareResult(snapshot) => {
                    if execution.future.is_none() {
                        execution.future = Some(source.prepare_aggregate_result(snapshot));
                    }
                    match execution.poll_phase(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(result) => result?,
                    }
                    self.phase = Phase::Done;
                }
                Phase::Done => return Poll::Ready(Ok(())),
            }
        }
    }
}

fn state_publication_snapshot(
    write: AggregateStateWrite,
    prior: Option<i64>,
    effect: Option<CommittedWriteEffect<'_>>,
) -> Result<Option<i64>, QueryServiceError> {
    let snapshot = match effect {
        Some(CommittedWriteEffect::Applied(receipt)) => {
            let snapshot = receipt
                .committed_version()
                .and_then(|version| version.snapshot_id())
                .filter(|snapshot| Some(*snapshot) != prior)
                .ok_or_else(|| service("MV state publication did not prove its new snapshot"))?;
            Some(snapshot)
        }
        Some(CommittedWriteEffect::NoOp) if write == AggregateStateWrite::Incremental => None,
        _ => {
            return Err(service(
                "MV state publication has no applicable committed effect",
            ));
        }
    };
    Ok(snapshot)
}

pub(super) fn verify_aggregate_withdrawals(
    input: &str,
    counts: Option<novarocks_result_types::DeleteVerificationCounts>,
) -> Result<(), QueryServiceError> {
    let counts = counts.ok_or_else(|| {
        service(format!(
            "Aggregate MV computation lacks withdrawal verification for {input}"
        ))
    })?;
    if counts.requested() != counts.matched() || counts.insufficient_keys() != 0 {
        return Err(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            format!(
                "Aggregate MV withdrawal verification failed for {input}: requested {}, matched {}, insufficient keys {}",
                counts.requested(),
                counts.matched(),
                counts.insufficient_keys(),
            ),
        ));
    }
    Ok(())
}

fn verify_state_computation(
    write: AggregateStateWrite,
    covered: bool,
    counts: Option<novarocks_result_types::DeleteVerificationCounts>,
) -> Result<(), QueryServiceError> {
    if !covered {
        return Err(service(
            "MV state computation has incomplete split coverage",
        ));
    }
    if write == AggregateStateWrite::Incremental {
        verify_aggregate_withdrawals("the state table", counts)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(super) fn published_state_for_test(
    applied: bool,
) -> Option<StatementExternalEffectDisposition> {
    use super::publication_migration_tests::{
        publication_after_actual_call, published_outcome, skipped_publication_outcome,
    };
    let outcome = if applied {
        published_outcome(0)
    } else {
        skipped_publication_outcome()
    };
    let (fixture, publication) = publication_after_actual_call(outcome, 1, 0, Vec::new());
    let write = AggregateStateWrite::Incremental;
    let snapshot =
        state_publication_snapshot(write, Some(7), publication.committed_effect()).unwrap();
    assert_eq!(snapshot, applied.then_some(42));
    let mut state = AggregatePhase::new(AggregatePhasePlan {
        prior_state_snapshot: Some(7),
        write,
    });
    state.publication = Some(publication);
    state.phase = Phase::PrepareResult(snapshot);
    assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
    state.effect()
}
