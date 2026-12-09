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

use super::*;
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use novarocks_execution_contract::failure::{FailureClass, FailureFact, FailureReason, domain};

/// One NID-2 identity fence, expressed as the wire value a backend misstates
/// and the coordinator refusal that must follow.
struct TaskFence {
    /// The runner-owned fault kind, armed by name through the cluster harness.
    fault: &'static str,
    /// The marker that fault prints, token-scoped to one arming.
    marker: &'static str,
    /// What the misstated value was, for the accepted-action line.
    subject: &'static str,
    /// An exact typed preparation failure expected for this statement, if set.
    expected_failure_fact: Option<FailureFact>,
    /// Substrings the client-visible error must carry.
    ///
    /// Both halves matter. The canonical public code and safe detail must
    /// agree with the expected projection. A token-scoped backend marker and,
    /// where set, the exact statement failure additionally bind the fence.
    /// A bare `expect_err` would have been satisfied by any
    /// failure at all, including one the fault did not cause.
    error_fragments: &'static [&'static str],
}

/// A refused `CreateTask` answer for a task that really was admitted.
///
/// # Why the subject moved, and why it had to
///
/// This case was `nid-2-stage-conflict`. Its fault claimed the retired
/// protocol's `StageFragments` handler and rewrote a staged participant's
/// outcome to a stage conflict; no production query reached that handler on
/// the task path, so the fault was armed, nothing consumed it, the query
/// succeeded, and the case waited out its whole budget for a marker with no
/// emitter. The handler, and the `stage-conflict-after-apply` fault kind with
/// it, have since been deleted.
///
/// It was then `nid-2-create-conflict`, which forged the task protocol's
/// content-conflict verdict. A create replay is now decided by the exact task
/// identity and its lifecycle, never by comparing bodies, so that verdict no
/// longer exists and a forged one would assert a dead outcome.
///
/// The fence itself did not move far. `CreateTask` is the task protocol's
/// single per-task admission point, and `InvalidStateOrRequest` is still the
/// refusal a first creation receives when the backend rejects its body, so the
/// fault answers an admitted create with that verdict. The coordinator half is
/// `RemoteTask::on_create_ack` reporting `CreateSettlement::FailedClosed` and
/// `QueryTaskExecution::acknowledge_task` turning it into
/// `TaskExecutionError::OperationFailed`
/// (`novarocks/server/coordinator/src/task_execution/execution.rs`).
///
/// What is preserved verbatim is the "after apply" half, which is the whole
/// reason this case can fail: the task is admitted and running on that backend,
/// so a coordinator that retried the refusal or ignored it would find working
/// state behind the lie and the statement would return rows.
#[derive(Default)]
pub(super) struct CreateRejectedAfterApply {
    intent: SqlIntentOwner,
}

impl Scenario for CreateRejectedAfterApply {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Create rejection after apply and its token-scoped Task observation",
            ))
    }

    fn name(&self) -> &'static str {
        "task-creation/rejected-after-apply"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![fault_statement(
                NID2_FENCE_QUERY,
                "create-task-rejected-after-apply",
            )],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_task_fence(
            context,
            &self.intent.take(0)?,
            &TaskFence {
                fault: "create-task-rejected-after-apply",
                marker: novarocks_failpoint::observation_marker::TASK_CREATE_REJECTED_AFTER_APPLY,
                subject: "a CreateTask rejection answered after the task was admitted",
                expected_failure_fact: None,
                error_fragments: &[
                    "[query.execution.invariant]",
                    "runner-owned CreateTask rejection",
                ],
            },
        )
    }
}

/// A `CreateTask` acknowledgement that names a task the coordinator never asked
/// about.
///
/// # Why the digest this replaces has no counterpart
///
/// This case was `nid-2-start-digest-conflict`. Its fault flipped a bit of the
/// stage digest carried by the retired protocol's `StartPreparedQuery`, and
/// the fence it met was that protocol's backend registry refusing a start
/// whose digest was not the one it had staged. Both the operation and the
/// `start-digest-corrupt` fault kind have since been deleted.
///
/// That fence does not exist on the task protocol, and no substitute was
/// invented for it. There is no second operation that commits an already
/// staged plan --- a descriptor travels once, on `CreateTask` --- and a
/// create's static plan is interpreted only by the backend that wins that
/// identity's creation, so no field of a first delivery can be corrupted into
/// disagreeing with a plan the receiver already holds. A replay of an existing
/// identity is answered from that task's lifecycle and its body is never read,
/// so there is no content comparison left to corrupt either.
///
/// What survives as a distinct fence is the identity half. `TaskIdentity` is
/// indivisible, and an answer that names another task is refused rather than
/// adopted --- by `decode_create_task_ack` against the request's own identity
/// (`novarocks/proto-codec/src/task_execution/operation.rs`) and again by
/// `TaskIdentity::verify_matches` in `RemoteTask::on_create_ack`. So the
/// forgery is the acknowledgement's task id, and the direction of the
/// substitution flips with it: the corrupted value is now in the answer rather
/// than in the request, because a `CreateTask` request is a validated neutral
/// value whose identity and context are checked against each other at
/// construction and therefore cannot be built inconsistent.
///
/// A coordinator that adopted the foreign receipt would mark this attempt's task
/// created and the statement would return rows, so the refusal is what the case
/// rests on.
#[derive(Default)]
pub(super) struct ForeignCreateReceipt {
    intent: SqlIntentOwner,
}

impl Scenario for ForeignCreateReceipt {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "foreign Create receipt fault and its token-scoped Task observation",
            ))
    }

    fn name(&self) -> &'static str {
        "task-creation/foreign-task-receipt"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![fault_statement(
                NID2_FENCE_QUERY,
                "create-task-receipt-foreign-task",
            )],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_task_fence(
            context,
            &self.intent.take(0)?,
            &TaskFence {
                fault: "create-task-receipt-foreign-task",
                marker: novarocks_failpoint::observation_marker::TASK_CREATE_RECEIPT_FOREIGN_TASK,
                subject: "a CreateTask acknowledgement naming a task the request never addressed",
                // A foreign Accepted receipt is refused by the coordinator
                // decoder, not a Worker InvalidStateOrRequest verdict. Keep
                // the exact original protocol invariant on attempt 1.
                expected_failure_fact: Some(FailureFact::new(
                    FailureClass::Invariant,
                    FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(9).unwrap()),
                )),
                error_fragments: &[
                    "[query.execution.invariant]",
                    "coordinator task protocol could not continue",
                ],
            },
        )
    }
}

/// A delivered task status event that names a foreign backend process.
///
/// # Why the subject moved, and why the verdict changed with it
///
/// This case was `nid-2-post-init-foreign-ref`. Its fault replaced the
/// participant reference of a fragment observation published on the retired
/// control stream, and the coordinator dropped that observation before it could
/// reach mutable telemetry state --- so the old case asserted that the
/// statement *succeeded* while the forged reference was refused. That stream,
/// and the `observation-foreign-participant` fault kind with it, have since
/// been deleted.
///
/// The surviving observation channel is `SubscribeTaskStatus`. It names no
/// participant of its own, so the forgeable fact is the backend process inside
/// the event's `TaskIdentity`, and the fence is `observe_event`
/// (`novarocks/server/coordinator/src/rpc/task_transport.rs`) comparing it against the
/// subscription's own query context.
///
/// The verdict is genuinely different, and this case now asserts the new one
/// rather than the old one: `SubscriptionState::ProcessMismatch` is fatal by
/// design, and `TaskRound::turn` reads it through `settled_fatally` and fails
/// the attempt with `TaskExecutionError::ParticipantUnobservable` naming the
/// backend. Asserting the old success would now be asserting the opposite of
/// what the protocol does.
///
/// The "never reached mutable state" half is still proved, just not from a
/// cluster: `observe_event` returns before `intake.publish`, and
/// `a_status_event_from_another_process_is_fatal` in that module asserts the
/// intake stayed empty. What only a cluster can show is that the fence fires at
/// all on a real subscription --- which is this case.
#[derive(Default)]
pub(super) struct ForeignStatusProcess {
    intent: SqlIntentOwner,
}

impl Scenario for ForeignStatusProcess {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "foreign status process fault and its token-scoped Task observation",
            ))
    }

    fn name(&self) -> &'static str {
        "task-status/foreign-process"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![fault_statement(
                NID2_FENCE_QUERY,
                "task-status-foreign-process",
            )],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_task_fence(
            context,
            &self.intent.take(0)?,
            &TaskFence {
                fault: "task-status-foreign-process",
                marker: novarocks_failpoint::observation_marker::TASK_STATUS_FOREIGN_PROCESS,
                subject: "a task status event naming a backend process other than its own",
                // QueryFailureReason::PreparationProtocol is the SEP-1
                // projection of a fatal non-transport participant violation.
                expected_failure_fact: Some(FailureFact::new(
                    FailureClass::Invariant,
                    FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(9).unwrap()),
                )),
                error_fragments: &[
                    "[query.execution.invariant]",
                    "coordinator task protocol could not continue",
                ],
            },
        )
    }
}

/// Drives one identity fence: arm, run, prove the refusal, disarm, converge.
///
/// The arming is cleared on every path, including a failed assertion, and that
/// is not tidiness. An arm the coordinator has already bound to this attempt is
/// harmless -- its trigger names a dead execution identity and can never match
/// again -- but a case that fails before its statement is scheduled leaves
/// three *unbound* arms behind, and the scheduler binds whatever it finds to
/// the next attempt it plans. That would perturb an unrelated scenario, and the
/// failure would be attributed to it.
fn run_task_fence(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    fence: &TaskFence,
) -> Result<()> {
    require_three_backends(context)?;
    let baseline = resource_snapshot(context)?;
    use crate::scenarios::paimon::scan_statement_actor::combine;

    let deadline = context.deadline();
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        deadline,
        &context.scenario_root().join("nid2-http"),
    )?;
    let post = actor.submit(NID2_FENCE_QUERY)?;
    let mut live = post.next_uri()?;
    let mut observation = None;
    let observed = (|| -> Result<_> {
        let submitted = post.assert_success()?;
        let id = submitted["id"]
            .as_str()
            .context("POST omitted query identity")?;
        ensure!(live.is_some(), "POST omitted first continuation");
        let armed = observation.insert(selected.arm_client_query(context, id, NID2_FENCE_QUERY)?);
        let tokens = vec![selected.token.clone(); REQUIRED_BACKENDS];
        context.action(format!(
            "armed NID-2 {} across every Backend participant with tokens {tokens:?}",
            fence.fault
        ));

        let error = loop {
            let page = actor.get(live.as_deref().context("missing NID-2 continuation")?)?;
            let value = page.json()?;
            ensure!(
                value["id"] == id,
                "NID-2 continuation changed query identity"
            );
            live = page.next_uri()?;
            if live.is_none() {
                let error =
                    require_error(&page, (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"))?;
                ensure!(
                    error["stats"]["state"] == "FAILED",
                    "NID-2 terminal state changed"
                );
                break error["error"]["message"]
                    .as_str()
                    .context("NID-2 refusal omitted its message")?
                    .to_owned();
            }
            page.assert_success()?;
            ensure!(
                value.get("data").is_none(),
                "NID-2 exposed rows before its refusal"
            );
        };
        let backend = observe_task_fence(context, fence, &tokens, armed, &error)?;
        Ok((backend, error))
    })();
    let cancelled = cancel_live_trino_query(&actor, live.as_deref());
    let cleared = context
        .handle()
        .clear_query_lifecycle_faults()
        .with_context(|| format!("clear {} tokens", fence.fault));
    let drained = if let Some(observation) = observation {
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline)
            .context("drain NID-2 statement observation")
    } else {
        Ok(())
    };
    let (backend, error) = combine(observed, combine(cancelled, combine(cleared, drained)))?;
    await_resource_convergence(context, &baseline)?;
    context.action(format!(
        "BE[{backend}] published {} and the coordinator fenced {}: {error}",
        fence.marker, fence.subject
    ));
    Ok(())
}

/// Correlate the public refusal with the original task fence observation.
fn observe_task_fence(
    context: &mut ScenarioContext,
    fence: &TaskFence,
    tokens: &[String],
    observation: &novarocks_cluster_harness::QueryLifecycleStatementObservation,
    error: &str,
) -> Result<usize> {
    for fragment in fence.error_fragments {
        ensure!(
            error.contains(fragment),
            "{} rejected the public query without naming its fence: expected {fragment:?} in {error}",
            fence.fault
        );
    }
    // Read after the refusal, and polled rather than sampled once. The marker
    // is printed before the answer that carries the forgery is sent, so it is
    // always already produced by now -- but backend output reaches the harness
    // through an asynchronous pump, so a single read can be a few milliseconds
    // early. The previous form read once and accepted any nonzero count, which
    // could be satisfied by an earlier scenario's marker in the same log.
    let backend = await_token_scoped_marker(context, fence.marker, tokens)?;
    if let Some(expected) = fence.expected_failure_fact {
        let deadline = context.deadline();
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(observation, false, deadline)
            .context("read exact NID-2 statement failure")?;
        ensure!(
            terminal.attempt_id == 1
                && terminal.failure_fact == Some(expected)
                && terminal.failure_site
                    == Some(novarocks_cluster_harness::QueryLifecycleFailureSite::Coordinator),
            "{} must retain the original attempt's exact preparation failure {expected:?}, got {terminal:?}",
            fence.fault,
        );
    }
    Ok(backend)
}
