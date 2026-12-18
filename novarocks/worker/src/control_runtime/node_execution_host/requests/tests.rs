// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Real Root Materialize/ScopeParent and direct NodeExecution R custody. The fixture
//! uses a rejected subscription to isolate a genuine original reply from
//! long-lived observation custody. Physical RF work has its own tests.

mod task_prefix;
mod task_routing;

use super::super::{tests::*, *};
use crate::control_runtime::{
    actors::NodeExecutionMessage,
    node_execution_host::requests::{
        NodeExecutionRequestError, NodeExecutionRequestPublishRefusal,
    },
    request_ready::ControlRequestReady,
};
use crate::control_runtime::{
    source_positions::SOURCE_SLOT_STORAGE, source_slot_issuer::SourceSlotIssuePartial,
};
use novarocks_control_runtime::completion::ReportSlot;
use novarocks_control_runtime_core::{
    completion::{ConsumerKind, Consumption},
    identity::{ConsumerId, ScopedWorkRef},
};
use novarocks_worker_decisions::node_execution::{
    NodeExecutionCommand, NodeExecutionEffect, NodeExecutionInput, NodeExecutionReplyBody,
};

fn original_node_execution(requests: usize) -> Harness {
    let mut f = Harness::new_with_request_capacity(NODE_EXECUTION_BOOTSTRAP_STORAGE, requests);
    let materialize = f.materialize();
    let binding = f.binding(node_execution_actor(), &materialize);
    f.service
        .adopt_node_execution(&materialize, binding)
        .unwrap();
    f.complete_materialize_handoff(materialize);
    f
}
fn ready_owner(f: &Harness) -> novarocks_control_runtime::actor_turn::ActorRegistration {
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .registration()
        .clone()
}
fn ready(f: &Harness, _count: usize) -> ControlRequestReady {
    ControlRequestReady::new(f.runtime.clone())
}
fn admit(
    f: &mut Harness,
    ready: &ControlRequestReady,
    operation: TaskOperationId,
) -> (
    ScopedWorkRef,
    crate::control_runtime::node_execution_host::requests::NodeExecutionRequestHandle,
) {
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_request(
            ready,
            ActorId::new(91).unwrap(),
            InputClass::Ordinary,
            operation,
            MonotonicInstant::from_origin(Duration::from_secs(5)),
        )
        .unwrap()
}
fn rejected_subscription() -> NodeExecutionCommand {
    NodeExecutionCommand::Subscribe {
        generation: 0,
        resume_revision: 0,
    }
}
fn submit_rejected_subscription(f: &mut Harness, work: ScopedWorkRef) {
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .submit_request(work, rejected_subscription())
        .unwrap();
    f.runtime.poll_one(Tick(2)).unwrap();
}
fn reply(f: &Harness, input: InputId) -> EffectTicket<WorkerAction> {
    let effects = f
        .runtime
        .ready_effects(
            node_execution_actor(),
            input,
            f.runtime
                .committed_effects(node_execution_actor(), input)
                .unwrap()
                .len(),
        )
        .unwrap();
    let mut reply = None;
    for action in effects {
        let ticket = f
            .runtime
            .take_effect(node_execution_actor(), input, action)
            .unwrap();
        match &ticket.effect {
            WorkerAction::Reply(_) => {
                assert!(
                    reply.replace(ticket).is_none(),
                    "one complete Core-authored reply"
                );
            }
            WorkerAction::NodeExecution(NodeExecutionEffect::CloseFanoutPrepared {
                targets: 0,
                ..
            }) => {
                // This component fixture has no Task fanout or physical host.
                // Consume the actual empty-scan fact, separately from its reply.
                f.runtime.effect_completed(ticket).unwrap();
            }
            _ => panic!("the original reply batch contains only its declared metadata"),
        }
    }
    reply.expect("one complete Core-authored reply")
}
impl NodeExecutionHostRecord {
    fn publish_fixture_reply(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), NodeExecutionRequestPublishRefusal> {
        // These fixtures take the ticket directly from the actor runtime and
        // advance its dependencies themselves. There is no indexed lane
        // waiting for the completion receipt.
        assert!(
            self.dispatch.is_empty(),
            "direct reply fixture has no ordering owner"
        );
        self.publish_request_reply(ticket).map(drop)
    }
}

fn advance(f: &mut Harness, work: ScopedWorkRef) -> bool {
    // The original reaper is bounded and may retire a sibling ready header
    // first. Do not alter protocol time or manufacture any exit observation.
    for _ in 0..8 {
        if f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .advance_request(work)
            .unwrap()
        {
            return true;
        }
    }
    false
}
fn finish(mut f: Harness) {
    assert!(
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .resources
            .requests
            .is_empty()
    );
    assert!(
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .resources
            .request_partials
            .is_empty()
    );
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .complete_failure_publications_for_test();
    f.dispose_service_bootstrap(node_execution_actor());
    f.finish_model_refusal();
}

#[test]
fn original_delivery_keeps_shared_r_until_its_actual_drop_and_core_receipt_survives_input_retirement()
 {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, mut handle) = admit(&mut f, &ready, operation(71));
    let request = handle.request();
    submit_rejected_subscription(&mut f, work);
    let core_committed = f
        .runtime
        .input_custody(node_execution_actor(), request.token)
        .unwrap()
        .is_some_and(|input| {
            input.phase == novarocks_control_runtime::actor_turn::InputPhase::Committed
        });
    let before_reply = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .advance_request(work)
        .unwrap();
    let ticket = reply(&f, request.token);
    let decided = match &ticket.effect {
        WorkerAction::Reply(reply) => reply.body.clone(),
        _ => panic!("actual Core reply"),
    };
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(ticket)
        .unwrap();
    let delivery = handle.try_take().unwrap();
    let same_body = delivery.body() == decided.as_ref() && delivery.request() == request;
    let refused_subscription = matches!(
        decided.as_ref(),
        NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::InvalidStateOrRequest
        ))
    );
    drop(handle); // Actual delivery, not the old wait handle, now owns the leg.
    let while_delivering = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .advance_request(work)
        .unwrap();
    let input_retired = f
        .runtime
        .input_custody(node_execution_actor(), request.token)
        .unwrap()
        .is_none();
    let charged = ready.registered();
    let (other, waiting) = admit(&mut f, &ready, operation(72));
    assert_eq!(ready.registered(), 2);
    drop(waiting);
    assert!(advance(&mut f, other));
    drop(delivery);
    let retired = advance(&mut f, work);
    let refunded = ready.registered() == 0;
    finish(f);

    assert!(core_committed && !before_reply);
    assert!(same_body && refused_subscription && !while_delivering && input_retired);
    assert_eq!(charged, 1);
    assert!(retired && refunded);
}

#[test]
fn canceled_external_wait_does_not_revoke_the_already_owned_core_command() {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(73));
    let input = handle.request().token;
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .submit_request(work, rejected_subscription())
        .unwrap();
    drop(handle);
    let before_core = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .advance_request(work)
        .unwrap();
    let charged_before_core = ready.registered();
    f.runtime.poll_one(Tick(2)).unwrap();
    let ticket = reply(&f, input);
    let exact_reply = matches!(&ticket.effect, WorkerAction::Reply(reply)
        if reply.request.token == input && reply.request.operation == operation(73)
            && reply.body.matches(reply.result));
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(ticket)
        .unwrap();
    let retired = advance(&mut f, work);
    finish(f);

    assert!(!before_core && charged_before_core == 1);
    assert!(exact_reply && retired);
}

#[test]
fn matching_numeric_node_execution_work_and_input_cannot_publish_a_foreign_runtime_ticket() {
    // Each NodeExecution came from its actual Root Materialize in a different real
    // runtime. Even matching ScopeId/WorkId/InputId and wire metadata do not
    // replace the private original runtime/ledger provenance.
    let mut a = original_node_execution(1);
    let mut b = original_node_execution(1);
    let ar = ready(&a, 1);
    let br = ready(&b, 1);
    let (aw, mut ah) = admit(&mut a, &ar, operation(74));
    let (bw, mut bh) = admit(&mut b, &br, operation(74));
    let same_numbers = aw == bw && ah.request().token == bh.request().token;
    submit_rejected_subscription(&mut a, aw);
    submit_rejected_subscription(&mut b, bw);
    let at = reply(&a, ah.request().token);
    let bt = reply(&b, bh.request().token);
    let original_a = match &at.effect {
        WorkerAction::Reply(reply) => reply.body.clone(),
        _ => panic!("the original A Core decision"),
    };
    let original_b = match &bt.effect {
        WorkerAction::Reply(reply) => reply.body.clone(),
        _ => panic!("the original B Core decision"),
    };
    let at = match b
        .service
        .node_execution(b.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_request_reply(at)
    {
        Err(NodeExecutionRequestPublishRefusal::Publication { ticket, .. }) => ticket,
        Err(NodeExecutionRequestPublishRefusal::Rejected { ticket, .. }) => ticket,
        _ => panic!("foreign ticket must return its original custody"),
    };
    let bt = match a
        .service
        .node_execution(a.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_request_reply(bt)
    {
        Err(NodeExecutionRequestPublishRefusal::Publication { ticket, .. }) => ticket,
        Err(NodeExecutionRequestPublishRefusal::Rejected { ticket, .. }) => ticket,
        _ => panic!("foreign ticket must return its original custody"),
    };
    let neither_published = ah.try_take().is_none() && bh.try_take().is_none();
    a.service
        .node_execution(a.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(at)
        .unwrap();
    b.service
        .node_execution(b.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(bt)
        .unwrap();
    let ad = ah.try_take().unwrap();
    let bd = bh.try_take().unwrap();
    // Both original intake rejections remain on their own exact R.
    let same_decisions = ad.body() == original_a.as_ref()
        && bd.body() == original_b.as_ref()
        && ad.request() == ah.request()
        && bd.request() == bh.request()
        && [ad.body(), bd.body()].into_iter().all(|body| {
            matches!(
                body,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::InvalidStateOrRequest
                ))
            )
        });
    drop((ad, bd, ah, bh));
    let retired = advance(&mut a, aw) && advance(&mut b, bw);
    finish(a);
    finish(b);

    assert!(same_numbers && neither_published && same_decisions && retired);
}

#[test]
fn task_command_refusal_returns_the_original_and_the_unused_r_withdraws() {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(75));
    let input = handle.request().token;
    let task = crate::control_runtime::actors::tests::task(f.identity, 1);
    let command = NodeExecutionCommand::GetDynamicFilters {
        task,
        acknowledged: None,
    };
    let refused = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .submit_request(work, command)
        .expect_err("the original admission is refused");
    let original = matches!(refused.command,
        Some(NodeExecutionCommand::GetDynamicFilters { task: same, acknowledged: None }) if same == task);
    let typed = matches!(
        refused.error,
        NodeExecutionRequestError::TaskPredecessorRequired
    );
    let not_submitted = f
        .runtime
        .input_custody(node_execution_actor(), input)
        .unwrap()
        .is_some_and(|input| {
            input.phase == novarocks_control_runtime::actor_turn::InputPhase::Reserved
        });
    let retained = !f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .advance_request(work)
        .unwrap();
    drop(handle);
    let withdrawn = advance(&mut f, work);
    finish(f);

    assert!(original && typed && not_submitted && retained && withdrawn);
}

fn unused_input_parcel(
    f: &Harness,
) -> (
    HostMetadataResources,
    novarocks_control_runtime::actor_turn::ReservedInputObligation<WorkerActor>,
) {
    let profile = StorageNeed {
        work: 1,
        inputs: 1,
        batches: 1,
        effects: crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
        ..StorageNeed::default()
    };
    let (mut work, capacity) = f
        .scope
        .reserve_next(
            generation(),
            profile.resources().unwrap(),
            WorkKind::Step,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Step)
        .unwrap();
    work.start().unwrap();
    let registration = ready_owner(f);
    let permit = f
        .runtime
        .reserve_admitted_input_for(
            &registration,
            ActorId::new(93).unwrap(),
            InputClass::Lifecycle,
            &work,
        )
        .unwrap();
    (HostMetadataResources { work, capacity }, permit)
}
fn retire_input_parcel(
    f: &Harness,
    mut owner: HostMetadataResources,
    permit: novarocks_control_runtime::actor_turn::ReservedInputObligation<WorkerActor>,
) {
    permit.revoke_unused().unwrap();
    let original = owner.work.retirement_observer();
    owner.work.body_exited().unwrap();
    owner.work.captures_exited().unwrap();
    f.ledger.reap_scope_ready(f.scope.id(), 16).unwrap();
    assert!(original.is_retired());
    finish_unused_bundle(&mut owner.capacity);
}
#[test]
fn unrelated_prepaid_lifecycle_position_does_not_borrow_the_original_rpc_inventory() {
    let mut f = original_node_execution(1);
    let (owner, permit) = unused_input_parcel(&f);
    let header = owner.work.retirement_observer();
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(76));
    assert_eq!(ready.registered(), 1);
    assert!(!header.is_retired());
    drop(handle);
    assert!(advance(&mut f, work));
    assert_eq!(ready.registered(), 0);
    assert!(
        !header.is_retired(),
        "ending R cannot retire the unrelated original position owner"
    );
    retire_input_parcel(&f, owner, permit);
    finish(f);
}

fn exhausted_report_parcel(f: &Harness, count: usize) -> (HostMetadataResources, Vec<ReportSlot>) {
    let profile = StorageNeed {
        work: 1,
        completions: count,
        ..StorageNeed::default()
    };
    let (mut work, mut capacity) = f
        .scope
        .reserve_next(
            generation(),
            profile.resources().unwrap(),
            WorkKind::Step,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Step)
        .unwrap();
    work.start().unwrap();
    let reports = (0..count)
        .map(|_| {
            ReportSlot::reserve_next(
                &mut capacity,
                generation(),
                1,
                [(ConsumerId::new(1).unwrap(), ConsumerKind::Observer)],
            )
            .unwrap()
        })
        .collect();
    assert_eq!(capacity.resources().unwrap().owned_slots.completions, 0);
    (HostMetadataResources { work, capacity }, reports)
}
fn retire_report_parcel(f: &Harness, mut owner: HostMetadataResources, reports: Vec<ReportSlot>) {
    for report in reports {
        report.revoke_unused().unwrap();
        assert_eq!(
            report.consumption(ConsumerId::new(1).unwrap()).unwrap(),
            Consumption::Pending
        );
        assert!(!report.try_retire().unwrap());
        report.body_exited().unwrap();
        assert!(!report.try_retire().unwrap());
        report.captures_exited().unwrap();
        assert_eq!(
            report.consumption(ConsumerId::new(1).unwrap()).unwrap(),
            Consumption::Pending
        );
        assert!(report.try_retire().unwrap());
    }
    let header = owner.work.retirement_observer();
    owner.work.body_exited().unwrap();
    owner.work.captures_exited().unwrap();
    f.ledger.reap_scope_ready(f.scope.id(), 16).unwrap();
    assert!(header.is_retired());
    finish_unused_bundle(&mut owner.capacity);
}
#[test]
fn exhausted_original_report_parcel_does_not_borrow_the_independent_request_positions() {
    let mut f = original_node_execution(1);
    let (owner, reports) = exhausted_report_parcel(&f, 3);
    let ready = ready(&f, 1);
    let (work, mut handle) = admit(&mut f, &ready, operation(77));
    let request = handle.request();
    submit_rejected_subscription(&mut f, work);
    let ticket = reply(&f, request.token);
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(ticket)
        .unwrap();
    let delivered = handle
        .try_take()
        .expect("the original R owns its distinct report/reply positions");
    assert_eq!(ready.registered(), 1);
    drop((handle, delivered));
    assert!(advance(&mut f, work));
    assert_eq!(ready.registered(), 0);
    retire_report_parcel(&f, owner, reports);
    finish(f);
}

#[test]
fn one_release_batch_replies_on_its_original_token_and_charges_until_actual_drop() {
    let mut f = original_node_execution(1);
    failure_publications::activate(&mut f);
    let ready = ready(&f, 1);
    let (work, mut handle) = admit(&mut f, &ready, operation(78));
    let request = handle.request();
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .submit_request(work, NodeExecutionCommand::Release)
        .unwrap();
    f.runtime.poll_one(Tick(2)).unwrap();
    let batch = f
        .runtime
        .committed_effects(node_execution_actor(), request.token)
        .unwrap();
    assert!(batch.len() > crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS);
    complete_model_effects(&mut f, request.token);
    let delivery = handle
        .try_take()
        .expect("the original release batch supplies its receipt");
    assert_eq!(delivery.request(), request);
    assert!(matches!(
        delivery.body(),
        NodeExecutionReplyBody::Release {
            release: novarocks_execution_types::ReleaseOutcome::Released,
            ..
        }
    ));
    assert!(!advance(&mut f, work));
    assert!(
        f.runtime
            .input_custody(node_execution_actor(), request.token)
            .unwrap()
            .is_none()
    );

    // A committed Release also owes its actual protocol observer.
    // Exercise the original job while holding the delivery open.
    struct ReleaseObserver(std::sync::Mutex<Option<crate::TaskProtocolEvent>>);
    impl crate::TaskProtocolObserver for ReleaseObserver {
        fn observe(&self, event: crate::TaskProtocolEvent) {
            assert!(self.0.lock().unwrap().replace(event).is_none());
        }
    }
    impl crate::TaskResultLifecycle for ReleaseObserver {
        fn discard_task(&self, _: TaskIdentity) {
            panic!("no Task in this release");
        }
        fn retire_task_result(&self, _: TaskIdentity) {
            panic!("no Task in this release");
        }
    }
    impl crate::TaskExecutionMetrics for ReleaseObserver {
        fn record_task_created(&self) {
            panic!("no Task in this release");
        }
    }
    let observer = Arc::new(ReleaseObserver(std::sync::Mutex::new(None)));
    use novarocks_execution::runtime::termination::Termination;
    let ports = crate::TaskExecutionPorts::new(
        Termination::worker(Termination::DEFAULT_TIMEOUT),
        observer.clone(),
        observer.clone(),
        observer.clone(),
        Arc::new(novarocks_execution::runtime::execution_health::ExecutionHealth::default()),
    );
    let job = {
        let address = f.service.node_execution(f.identity).unwrap();
        let mut host = address.lock().unwrap();
        let original = host.resources.requests.get_mut(&work).unwrap();
        original
            .protocol_observation
            .take_job(
                &ports,
                work.scope,
                work.work,
                crate::control_runtime::request_endpoint::RequestNotice(
                    original.endpoint.external().slot().clone(),
                ),
            )
            .expect("the original release observation")
    };
    job.run();
    assert!(
        matches!(observer.0.lock().unwrap().take(), Some(crate::TaskProtocolEvent::NodeExecutionReleaseApplied{node_execution}) if node_execution==f.identity)
    );
    assert!(!advance(&mut f, work));
    let charged = ready.registered() == 1;
    drop((delivery, handle));
    let retired = advance(&mut f, work);
    finish(f);

    assert!(charged && retired);
}

fn task_funding_node_execution() -> Harness {
    // The fixture supplies the actual Task-causal profile to the process
    // ledger. It does not borrow the NodeExecution bootstrap's paid inventory.
    let mut f = Harness::new_with_request_capacity(NODE_EXECUTION_BOOTSTRAP_STORAGE, 1);
    let materialize = f.materialize();
    let binding = f.binding(node_execution_actor(), &materialize);
    f.service
        .adopt_node_execution(&materialize, binding)
        .unwrap();
    f.complete_materialize_handoff(materialize);
    f
}

#[test]
fn task_request_source_siblings_and_outer_keep_shared_r_after_the_original_author_retires() {
    use crate::control_runtime::reported_work_admission::adopt_reported_work;
    use novarocks_control_runtime::exit_custody::{ExitCustody, ExitCustodyPhase};

    let f = task_funding_node_execution();
    let mut all_authors_retired = true;
    let mut all_sources_still_live = true;
    let mut original_outer_preserved = true;
    for _ in 0..3 {
        let funding = f
            .service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .reserve_task_request_funding()
            .unwrap();
        let author = funding.author;
        let sources = funding.sources;
        let mut outer = funding.outer;
        let main_retirement = author.work.retirement_observer();
        let source_retirements = sources
            .each_ref()
            .map(|source| source.reported().work().retirement_observer());
        let (main, authority) = ExitCustody::from_admitted(adopt_reported_work(
            author.work,
            author.capacity,
            author.report,
        ));
        // These holders have never been exposed to a Task, producer or RPC.
        // Only their own actual unused exit may be observed here.
        authority.withdraw_unpublished_and_exit().unwrap();
        let scope = f.scope.clone();
        f.ledger.reap_scope_ready(scope.id(), 8).unwrap();
        // The Root-funded Sources are siblings of this original R. Its
        // header may already have reaped; still retire the actual ExitCustody.
        let main_role_retired = main.try_retire().unwrap();
        all_authors_retired &= main_retirement.is_retired()
            && main_role_retired
            && main.phase() == ExitCustodyPhase::Retired;
        all_sources_still_live &= source_retirements.iter().all(|source| !source.is_retired());
        let original_outer = outer.resources().unwrap();
        assert_eq!(original_outer.owned_slots.work_headers, 0);
        let original_source_payment = SOURCE_SLOT_STORAGE
            .checked_mul(2)
            .unwrap()
            .resources()
            .unwrap();
        let retained = original_outer
            .checked_add(&original_source_payment)
            .unwrap();
        original_outer_preserved &=
            retained.quota == Default::default() && retained.owned_slots.replies == 1;
        let mut partial = SourceSlotIssuePartial::from_admissions(&scope, sources);
        let mut source_exit = false;
        for _ in 0..8 {
            if partial.try_retire(&f.ledger).unwrap() {
                source_exit = true;
                break;
            }
        }
        assert!(source_exit);
        f.ledger.reap_scope_ready(scope.id(), 8).unwrap();
        assert!(source_retirements.iter().all(|source| source.is_retired()));
        f.ledger.reap_scope_ready(scope.id(), 8).unwrap();
        assert!(main_retirement.is_retired());
        // Main Work has already gone; the same original outer is still the
        // unique paid reservation. It grants no new Work/derivation authority.
        outer.release_quota(&original_outer.quota).unwrap();
        outer.finish().unwrap();
    }
    finish(f);
    assert!(all_authors_retired && all_sources_still_live);
    assert!(original_outer_preserved);
}

#[test]
fn exhausted_original_report_parcel_preserves_the_task_r_author_and_source_sibling_positions() {
    use crate::control_runtime::reported_work_admission::dispose_unused_completion;
    let f = task_funding_node_execution();
    let (owner, reports) = exhausted_report_parcel(&f, 3);
    let funding = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .reserve_task_request_funding()
        .unwrap();
    let financial_scope = funding.author.work.scope().clone();
    assert!(financial_scope.same_scope(&f.scope));
    let author_header = funding.author.work.retirement_observer();
    let source_headers = funding
        .sources
        .each_ref()
        .map(|s| s.reported().work().retirement_observer());
    let expected = SOURCE_SLOT_STORAGE.resources().unwrap().owned_slots;
    for source in &funding.sources {
        assert_eq!(source.reported().bound_storage_profile().unwrap(), expected);
    }
    // Source2 are this original R's real children. They must leave first;
    // an unrelated report parcel neither supplies nor retires those holders.
    let mut partial = SourceSlotIssuePartial::from_admissions(&financial_scope, funding.sources);
    let mut exited = false;
    for _ in 0..8 {
        if partial.try_retire(&f.ledger).unwrap() {
            exited = true;
            break;
        }
    }
    assert!(exited);
    assert!(source_headers.iter().all(|source| source.is_retired()));
    assert!(!author_header.is_retired());
    dispose_unused_completion(funding.author);
    financial_scope.reap_ready(16).unwrap();
    assert!(author_header.is_retired());
    let mut outer = funding.outer;
    finish_unused_bundle(&mut outer);
    retire_report_parcel(&f, owner, reports);
    finish(f);
}

#[test]
fn task_funding_in_a_cleanup_epoch_keeps_the_original_core_consumer_generation() {
    use crate::control_runtime::reported_work_admission::adopt_reported_work;
    use novarocks_control_runtime::exit_custody::ExitCustody;
    let f = task_funding_node_execution();
    let scope = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    let original_generation = scope.gates().unwrap().generation;
    let cleanup_generation = scope.fail().unwrap();
    assert!(cleanup_generation > original_generation);
    let funding = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .reserve_task_request_funding()
        .unwrap();
    let reports = [
        funding.author.report.clone(),
        funding.sources[0].reported().report().clone(),
        funding.sources[1].reported().report().clone(),
    ];
    let mut original_core_legs = true;
    for report in &reports {
        original_core_legs &= report
            .abandon_failed_owner(ConsumerId::new(1).unwrap(), &scope, original_generation)
            .is_ok();
    }
    // No report/body was published to the external leg. These exact unexposed
    // holders now take their real unused exit; abandoning Core did not sign it.
    let (main, authority) = ExitCustody::from_admitted(adopt_reported_work(
        funding.author.work,
        funding.author.capacity,
        funding.author.report,
    ));
    let no_invented_physical_exit = !main.body_exited() && !main.captures_exited();
    authority.withdraw_unpublished_and_exit().unwrap();
    let mut partial = SourceSlotIssuePartial::from_admissions(&f.scope, funding.sources);
    let mut source_exit = false;
    for _ in 0..8 {
        if partial.try_retire(&f.ledger).unwrap() {
            source_exit = true;
            break;
        }
    }
    assert!(source_exit);
    f.ledger.reap_scope_ready(scope.id(), 8).unwrap();
    let retired = main.try_retire().unwrap();
    let mut outer = funding.outer;
    finish_unused_bundle(&mut outer);
    finish(f);
    assert!(original_core_legs && no_invented_physical_exit && retired);
}

// This is the actual NodeExecution/Task/R owner graph with modeled neutral
// materialization and an unstarted loader. It claims no RPC I/O or RF loan.
struct RpcTaskPending;
impl crate::task_port::TaskPendingNotice for RpcTaskPending {
    fn pending(&self) {}
}
pub(in crate::control_runtime::node_execution_host) fn model_fact(
    f: &mut Harness,
    fact: NodeExecutionInput,
    at: u64,
) -> InputId {
    let work = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .resources
        .metadata_resources[TIMER]
        .work
        .reference();
    let input = {
        let address = f.service.node_execution(f.identity).unwrap();
        let host = address.lock().unwrap();
        f.runtime
            .reserve_owned_input_for(
                host.registration(),
                ActorId::new(88).unwrap(),
                InputClass::Lifecycle,
                &host.resources.metadata_resources[TIMER].work,
            )
            .unwrap()
    }
    .fill(
        crate::control_runtime::actors::WorkerMessage::NodeExecution(
            NodeExecutionMessage::Command {
                work,
                request: None,
                command: fact,
            },
        ),
    )
    .unwrap();
    f.runtime.poll_one(Tick(at)).unwrap();
    input
}
pub(in crate::control_runtime::node_execution_host) fn complete_model_effects(
    f: &mut Harness,
    input: InputId,
) {
    complete_model_effects_with_preparation(f, input, None);
}
fn complete_model_effects_with_preparation(
    f: &mut Harness,
    input: InputId,
    mut preparation: Option<&mut Option<HostMetadataResources>>,
) {
    use novarocks_control_runtime_core::effect::EffectState;
    loop {
        let inventory = f
            .runtime
            .committed_effects(node_execution_actor(), input)
            .unwrap();
        for (action, phase) in &inventory {
            if *phase == EffectState::Pending {
                for predecessor in &action.dependencies {
                    if inventory.iter().any(|(actual, state)| {
                        actual.id == *predecessor && *state == EffectState::Completed
                    }) {
                        f.runtime
                            .acknowledge_dependency(
                                node_execution_actor(),
                                input,
                                action.id,
                                *predecessor,
                            )
                            .unwrap();
                    }
                }
            }
        }
        let ready = f
            .runtime
            .ready_effects(
                node_execution_actor(),
                input,
                f.runtime
                    .committed_effects(node_execution_actor(), input)
                    .unwrap()
                    .len(),
            )
            .unwrap();
        if ready.is_empty() {
            break;
        }
        for action in ready {
            let ticket = f
                .runtime
                .take_effect(node_execution_actor(), input, action)
                .unwrap();
            if let WorkerAction::NodeExecution(NodeExecutionEffect::EnqueuePreparation {
                reservation,
                ..
            }) = &ticket.effect
            {
                let slot = preparation
                    .as_deref_mut()
                    .expect("the fixture must retain the actual preparation guard");
                let guard = f
                    .runtime
                    .take_step_reservation(
                        &ticket,
                        crate::control_runtime::request_endpoint::runtime_reservation(*reservation),
                    )
                    .unwrap();
                let (work, capacity) = guard.bind(WorkKind::Business).unwrap();
                assert!(
                    slot.replace(HostMetadataResources { work, capacity })
                        .is_none()
                );
                f.runtime.effect_completed(ticket).unwrap();
            } else if let WorkerAction::NodeExecution(NodeExecutionEffect::HeaderDecided {
                node_execution,
                decision,
                ..
            }) = &ticket.effect
            {
                assert_eq!(*node_execution, f.identity);
                let decision = decision.clone();
                assert!(
                    f.model_establishment_decision
                        .replace(decision.clone())
                        .is_none()
                );
                f.runtime.effect_completed(ticket).unwrap();
                assert!(
                    f.command(
                        ControlInput::HeaderDecided {
                            node_execution: f.identity,
                            decision
                        },
                        None
                    )
                    .is_none()
                );
            } else if let WorkerAction::NodeExecution(
                NodeExecutionEffect::CloseExternalAdmission { generation, .. },
            ) = &ticket.effect
            {
                f.service
                    .node_execution(f.identity)
                    .unwrap()
                    .lock()
                    .unwrap()
                    .resources
                    .execution_close_epoch =
                    Some(crate::control_runtime::request_endpoint::runtime_generation(*generation));
                f.runtime.effect_completed(ticket).unwrap();
            } else if matches!(ticket.effect, WorkerAction::Reply(_)) {
                f.service
                    .node_execution(f.identity)
                    .unwrap()
                    .lock()
                    .unwrap()
                    .publish_fixture_reply(ticket)
                    .unwrap();
            } else {
                // Neutral component publications only. Never use this helper
                // to claim a runtime callback, pin, body or opaque disposal exit.
                f.runtime.effect_completed(ticket).unwrap();
            }
        }
    }
}
fn pending_loading_task_fixture(
    identity: Option<NodeExecutionRef>,
) -> (
    Harness,
    TaskIdentity,
    ScopedWorkRef,
    crate::control_runtime::node_execution_host::requests::NodeExecutionRequestHandle,
    EffectTicket<WorkerAction>,
) {
    pending_loading_task_fixture_with_submit(identity, |f, task, work| {
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .submit_request(
                work,
                NodeExecutionCommand::Create {
                    task,
                    payload: novarocks_worker_decisions::creation::PayloadId(1),
                },
            )
            .unwrap();
    })
}
fn pending_loading_task_fixture_with_submit(
    identity: Option<NodeExecutionRef>,
    submit: impl FnOnce(&mut Harness, TaskIdentity, ScopedWorkRef),
) -> (
    Harness,
    TaskIdentity,
    ScopedWorkRef,
    crate::control_runtime::node_execution_host::requests::NodeExecutionRequestHandle,
    EffectTicket<WorkerAction>,
) {
    let mut f =
        Harness::new_with_node_execution_identity(NODE_EXECUTION_BOOTSTRAP_STORAGE, 1, 1, identity);
    let materialize = f.materialize();
    let binding = f.binding(node_execution_actor(), &materialize);
    f.service
        .adopt_node_execution(&materialize, binding)
        .unwrap();
    f.complete_materialize_handoff(materialize);
    let activated = model_fact(
        &mut f,
        NodeExecutionInput::MaterializationFinished {
            result: Ok(crate::control_runtime::actors::tests::initial_materialized()),
        },
        2,
    );
    complete_model_effects(&mut f, activated);
    f.runtime
        .retire_input(node_execution_actor(), activated)
        .unwrap();
    let task = crate::control_runtime::actors::tests::task(f.identity, 1);
    let ready = ready(&f, 1);
    let (work, create) = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_request(
            &ready,
            ActorId::new(87).unwrap(),
            InputClass::Ordinary,
            operation(79),
            MonotonicInstant::from_origin(Duration::from_nanos(4)),
        )
        .unwrap();
    let input = create.request().token;
    submit(&mut f, task, work);
    f.runtime.poll_one(Tick(3)).unwrap();
    let load_action = f
        .runtime
        .ready_effects(
            node_execution_actor(),
            input,
            f.runtime
                .committed_effects(node_execution_actor(), input)
                .unwrap()
                .len(),
        )
        .unwrap()[0];
    let load = f
        .runtime
        .take_effect(node_execution_actor(), input, load_action)
        .unwrap();
    assert!(matches!(
        load.effect,
        WorkerAction::NodeExecution(NodeExecutionEffect::LoadInput { .. })
    ));
    (f, task, work, create, load)
}
fn live_loading_task_fixture() -> (Harness, TaskIdentity) {
    let (mut f, task, work, create, load) = pending_loading_task_fixture(None);
    let registration = ready_owner(&f);
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .adopt_task(
            &f.runtime,
            &load,
            &crate::control_runtime::task::TaskHostBinding {
                registration: registration.clone(),
                node_execution: f.identity,
                task_source: ActorId::new(86).unwrap(),
                protocol_generation: generation(),
                pending: Arc::new(RpcTaskPending),
                health: Arc::new(
                    novarocks_execution::runtime::execution_health::ExecutionHealth::default(),
                ),
            },
        )
        .unwrap();
    finish_create_waiter(&mut f, work, create, load);
    (f, task)
}
fn finish_create_waiter(
    f: &mut Harness,
    work: ScopedWorkRef,
    mut create: crate::control_runtime::node_execution_host::requests::NodeExecutionRequestHandle,
    load: EffectTicket<WorkerAction>,
) {
    let input = create.request().token;
    f.runtime.effect_completed(load).unwrap();
    assert!(
        !f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .advance_request(work)
            .unwrap()
    );
    assert!(
        f.runtime
            .input_custody(node_execution_actor(), input)
            .unwrap()
            .is_none()
    );
    // The Create waiter expires; its elected Task/loader responsibility stays.
    // No timeout or reply is used to claim that the loader actually exited.
    let tick = model_fact(f, NodeExecutionInput::Tick, 5);
    complete_model_effects(f, tick);
    f.runtime
        .retire_input(node_execution_actor(), tick)
        .unwrap();
    let delivered = create.try_take().expect("original Create timeout reply");
    assert!(matches!(
        delivered.body(),
        NodeExecutionReplyBody::Verdict(RequestResult::TimeoutWhileAccepted)
    ));
    drop((create, delivered));
    assert!(advance(f, work));
}
// These component fixtures never exposed the original disposal job. Its
// Available gate must revoke the same authority/report and reap its real
// NodeExecution-lifetime sibling before NodeExecution teardown can release that parent.
fn retire_unused_task_roles(
    f: &Harness,
    resources: &mut crate::control_runtime::task::TaskHostResources,
) {
    let mut retired = false;
    for _ in 0..64 {
        if resources.disposal.retire_unused(&f.ledger).unwrap() {
            retired = true;
            break;
        }
    }
    assert!(retired && resources.disposal.is_retired());
    if let Some(mut original) = resources.accepted_completion_storage.take() {
        assert!(original.resources().unwrap().quota.is_empty());
        original.finish().unwrap();
    }
}
// Reap each original Source through its actual financial owner. A rotated
// external RPC pair can belong to the Root even while this Task stays live.
fn reap_original_source_pair(
    ingress: &crate::task_proposal_ingress::TaskProposalIngress,
    route: crate::task_proposal_ingress::PairRoute,
) -> [crate::control_runtime::source_positions::ReapedPosition; 2] {
    for original in ingress.pair_inventory(route).unwrap() {
        let mut retired = original.custody.reusable();
        for _ in 0..64 {
            if retired {
                break;
            }
            assert!(original.custody.try_retire().unwrap());
            original.custody.financial_scope().reap_ready(1).unwrap();
            retired = original.custody.reusable();
        }
        assert!(
            retired,
            "the exact original Source header must really retire"
        );
    }
    ingress
        .prepare_pair_reap(route)
        .unwrap()
        .map(|probe| probe.observe_reaped().unwrap())
}
fn finish_task_fixture(f: Harness, task: TaskIdentity) {
    finish_task_fixture_with(f, task, |_| {});
}
fn finish_task_fixture_with(f: Harness, task: TaskIdentity, before_finish: impl FnOnce(&Harness)) {
    use crate::task_proposal_ingress::PairRoute;
    let host_address = f.service.node_execution(f.identity).unwrap();
    let mut host = host_address.lock().unwrap();
    host.close_task_request_admission(task).unwrap();
    let member = task;
    let owner = host
        .take_task_for_teardown(task)
        .expect("original requests and cuts have drained");
    let crate::control_runtime::task::TaskHostOwner::Ready(task) = owner else {
        panic!("same actual ready Task");
    };
    drop(host);
    let mut resources = task.into_resources();
    assert!(resources.causal.is_empty());
    let ingress = resources.port.ingress().clone();
    ingress.seal_source_admission();
    for route in [PairRoute::Open, PairRoute::ConsumingOpen] {
        for holder in ingress
            .take_unused_pair(route)
            .unwrap()
            .into_iter()
            .flatten()
        {
            holder.exit();
        }
        for source in ingress.pair_inventory(route).unwrap() {
            assert!(source.source.is_none());
            assert!(source.custody.try_retire().unwrap());
        }
    }
    let scope = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    f.ledger.reap_scope_ready(scope.id(), 32).unwrap();
    for route in [PairRoute::Open, PairRoute::ConsumingOpen] {
        let reaped = reap_original_source_pair(&ingress, route);
        let storage = ingress
            .release_closed_route_pair(route, reaped)
            .unwrap_or_else(|_| panic!("actual source and summary teardown"));
        drop(storage); // Original reaped Source records carry no second payment.
    }
    crate::control_runtime::task::retire_unused_host_calls_for_test(
        &resources.host_calls,
        &f.ledger,
    );
    retire_unused_task_roles(&f, &mut resources);
    resources.lifetime.body_exited().unwrap();
    resources.lifetime.captures_exited().unwrap();
    if let Some(open) = &mut resources.open_summary {
        open.close_after_exit(&resources.lifetime).unwrap();
    }
    finish_unused_bundle(&mut resources.active);
    f.ledger.reap_scope_ready(scope.id(), 32).unwrap();
    drop((resources, ingress));
    assert!(
        host_address
            .lock()
            .unwrap()
            .return_task_inputs_after_exit(member)
            .unwrap()
    );
    before_finish(&f);
    finish(f);
}

#[test]
fn actual_task_r_repeats_at_r_one_and_retains_the_original_delivery_and_real_delayed_token() {
    let (f, task) = live_loading_task_fixture();
    let ready = ready(&f, 1);
    let mut prior_input = None;
    for sequence in 0..3 {
        let operation = operation(80 + sequence);
        let (work, mut handle) = f
            .service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .admit_task_request(
                &ready,
                task,
                InputClass::Control,
                operation,
                MonotonicInstant::from_origin(Duration::from_secs(5)),
            )
            .unwrap();
        assert_eq!(handle.request().operation, operation);
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .submit_request(
                work,
                NodeExecutionCommand::GetFinalInfo {
                    task,
                    stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
                },
            )
            .unwrap();
        let delivery = f
            .service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .deliver_task_event(task)
            .unwrap()
            .unwrap();
        assert_ne!(prior_input, Some(delivery.event));
        prior_input = Some(delivery.event);
        f.runtime.poll_one(Tick(6 + u64::from(sequence))).unwrap();
        let ticket = reply(&f, delivery.event);
        let original_token = match &ticket.effect {
            WorkerAction::Reply(reply) => {
                reply.request.token == delivery.event
                    && reply.request.operation == operation
                    && reply.task == Some(task)
            }
            _ => false,
        };
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .publish_fixture_reply(ticket)
            .unwrap();
        let delivered = handle.try_take().unwrap();
        assert!(matches!(
            delivered.body(),
            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::InvalidStateOrRequest
            ))
        ));
        drop(handle);
        assert!(
            !f.service
                .node_execution(f.identity)
                .unwrap()
                .lock()
                .unwrap()
                .advance_request(work)
                .unwrap()
        );
        assert_eq!(ready.registered(), 1);
        assert!(
            f.runtime
                .input_custody(node_execution_actor(), delivery.event)
                .unwrap()
                .is_none()
        );
        assert!(original_token);
        drop(delivered);
        // Progress uses only the original real ready address, including the
        // retry emitted when a bounded reaper first visits another sibling.
        let mut retired = false;
        for _ in 0..8 {
            let actual = ready
                .next_node_execution_ready(&ready_owner(&f))
                .expect("same original R must remain ready");
            assert_eq!(actual, work);
            if f.service
                .node_execution(f.identity)
                .unwrap()
                .lock()
                .unwrap()
                .advance_request(actual)
                .unwrap()
            {
                retired = true;
                break;
            }
        }
        assert!(retired);
        assert_eq!(ready.registered(), 0);
    }
    finish_task_fixture(f, task);
}

#[test]
fn a_separate_original_lifecycle_position_does_not_refund_or_block_the_task_request_author() {
    let (mut f, task) = live_loading_task_fixture();
    let (owner, permit) = unused_input_parcel(&f);
    let ready = ready(&f, 1);
    let (work, handle) = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_task_request(
            &ready,
            task,
            InputClass::Control,
            operation(110),
            MonotonicInstant::from_origin(Duration::from_secs(5)),
        )
        .unwrap();
    assert_eq!(ready.registered(), 1);
    drop(handle);
    assert!(advance(&mut f, work));
    assert_eq!(ready.registered(), 0);
    assert!(
        f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .task(task)
            .is_some()
    );
    retire_input_parcel(&f, owner, permit);
    finish_task_fixture(f, task);
}

fn accepted_task_fixture() -> (Harness, TaskIdentity, HostMetadataResources) {
    let (mut f, task) = live_loading_task_fixture();
    // This neutral model has no measured runtime input. Its explicit cost is
    // accepted by the real synchronous port, which owns the actual P/bytes
    // reservation below. No state flag or fabricated Installed fact is used.
    let loaded = model_fact(
        &mut f,
        NodeExecutionInput::Loaded {
            task,
            result: Ok(novarocks_worker_decisions::creation::CreationCost {
                input_retained_bytes: 1,
                ingress_retained_bytes: 1,
                structural_bytes: 1,
            }),
        },
        6,
    );
    let mut preparation = None;
    complete_model_effects_with_preparation(&mut f, loaded, Some(&mut preparation));
    f.runtime
        .retire_input(node_execution_actor(), loaded)
        .unwrap();
    (
        f,
        task,
        preparation.expect("original Accepted queue reservation"),
    )
}
fn finish_accepted_task_fixture(
    f: Harness,
    task: TaskIdentity,
    preparation: HostMetadataResources,
) {
    finish_accepted_task_fixture_with(f, task, preparation, |_| {});
}
fn finish_accepted_task_fixture_with(
    f: Harness,
    task: TaskIdentity,
    mut preparation: HostMetadataResources,
    before_finish: impl FnOnce(&Harness),
) {
    // The test never starts this original queued preparation or captures a
    // host input/body. Its actual unused holder exits here before Task close.
    preparation.work.body_exited().unwrap();
    preparation.work.captures_exited().unwrap();
    let scope = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    f.ledger.reap_scope_ready(scope.id(), 32).unwrap();
    finish_unused_bundle(&mut preparation.capacity);
    drop(preparation);
    finish_task_fixture_with(f, task, before_finish);
}

#[test]
fn accepted_task_request_retires_its_own_r_without_refunding_the_still_queued_preparation() {
    let (f, task, preparation) = accepted_task_fixture();
    let ready = ready(&f, 1);
    let (work, mut handle) = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_task_request(
            &ready,
            task,
            InputClass::Ordinary,
            operation(112),
            MonotonicInstant::from_origin(Duration::from_secs(5)),
        )
        .unwrap();
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .submit_request(
            work,
            NodeExecutionCommand::GetDynamicFilters {
                task,
                acknowledged: None,
            },
        )
        .unwrap();
    let delivery = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .deliver_task_event(task)
        .unwrap()
        .unwrap();
    f.runtime.poll_one(Tick(7)).unwrap();
    let ticket = reply(&f, delivery.event);
    f.service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .publish_fixture_reply(ticket)
        .unwrap();
    let delivered = handle.try_take().unwrap();
    assert!(matches!(
        delivered.body(),
        NodeExecutionReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::Idempotent))
    ));
    drop((handle, delivered));
    let mut retired = false;
    for _ in 0..8 {
        let actual = ready
            .next_node_execution_ready(&ready_owner(&f))
            .expect("actual R ready or bounded-reaper retry");
        assert_eq!(actual, work);
        if f.service
            .node_execution(f.identity)
            .unwrap()
            .lock()
            .unwrap()
            .advance_request(work)
            .unwrap()
        {
            retired = true;
            break;
        }
    }
    let own_r_returned = retired && ready.registered() == 0;
    let queued_preparation_still_owned = !preparation.capacity.is_released();
    finish_accepted_task_fixture(f, task, preparation);
    assert!(own_r_returned && queued_preparation_still_owned);
}

#[test]
fn task_adoption_rejects_a_foreign_original_runtime_even_with_identical_wire_and_actor_identities()
{
    let owner = original_node_execution(1);
    let (mut original, task, work, create, load) =
        pending_loading_task_fixture(Some(owner.identity));
    assert_eq!(owner.identity, original.identity);
    let before = original
        .runtime
        .step_reservations(
            load.actor,
            load.input,
            None,
            crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
        )
        .unwrap();
    assert!(
        before.is_empty(),
        "Core elects loading without reserving Task capacity"
    );
    let binding = || crate::control_runtime::task::TaskHostBinding {
        registration: original
            .service
            .node_execution(original.identity)
            .unwrap()
            .lock()
            .unwrap()
            .registration()
            .clone(),
        node_execution: original.identity,
        task_source: ActorId::new(86).unwrap(),
        protocol_generation: generation(),
        pending: Arc::new(RpcTaskPending),
        health: Arc::new(
            novarocks_execution::runtime::execution_health::ExecutionHealth::default(),
        ),
    };
    let foreign_binding = binding();
    let refused = owner
        .service
        .node_execution(owner.identity)
        .unwrap()
        .lock()
        .unwrap()
        .adopt_task(&original.runtime, &load, &foreign_binding);
    let wrong_runtime = matches!(refused, Err(NodeExecutionHostError::WrongRuntime));
    let guard_preserved = original
        .runtime
        .step_reservations(
            load.actor,
            load.input,
            None,
            crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
        )
        .unwrap()
        == before;
    let foreign_not_owned = owner
        .service
        .node_execution(owner.identity)
        .unwrap()
        .lock()
        .unwrap()
        .task(task)
        .is_none();
    // Teardown also remains honest if this origin regression reappears: move
    // that same wrongly adopted inventory back to its actual original Scope.
    // No replacement guard, admission, Work or physical-exit fact is invented.
    if refused.is_ok() {
        let actual = owner
            .service
            .node_execution(owner.identity)
            .unwrap()
            .lock()
            .unwrap()
            .tasks
            .remove(&task)
            .unwrap();
        assert!(
            original
                .service
                .node_execution(original.identity)
                .unwrap()
                .lock()
                .unwrap()
                .tasks
                .insert(task, actual)
                .is_none()
        );
    } else {
        // Acquire the original registration before borrowing that same
        // NodeExecution; evaluating the binding while locked would reenter it.
        let local_binding = binding();
        original
            .service
            .node_execution(original.identity)
            .unwrap()
            .lock()
            .unwrap()
            .adopt_task(&original.runtime, &load, &local_binding)
            .unwrap();
    }
    finish_create_waiter(&mut original, work, create, load);
    finish_task_fixture(original, task);
    finish(owner);
    assert!(
        wrong_runtime && guard_preserved && foreign_not_owned,
        "wrong_runtime={wrong_runtime}, guard_preserved={guard_preserved}, foreign_not_owned={foreign_not_owned}"
    );

    // A separate real fixture preserves the original foreign-origin and
    // healthy retry assertions above, then exercises the early failure cut.
    {
        use crate::control_runtime::{
            loading::TaskCreatePayload,
            task::{TaskHostBinding, TaskHostError, TaskHostOwner},
        };
        use novarocks_control_runtime_core::{
            completion::ReturnState,
            effect::{EffectError, EffectState},
        };
        use novarocks_execution::runtime::execution_health::ExecutionHealth;
        use novarocks_execution_types::{
            CreateTask, CreationContent, ExchangeTopology, FrozenBytes, TaskCreationInput,
            TaskDescriptor,
        };
        use std::{
            any::Any,
            num::NonZeroUsize,
            sync::{
                Mutex,
                atomic::{AtomicUsize, Ordering},
            },
            thread::{self, ThreadId},
        };

        struct NoTaskEffects;
        impl crate::TaskProtocolObserver for NoTaskEffects {
            fn observe(&self, _: crate::TaskProtocolEvent) {
                panic!("a Reserved Task never publishes a Task event");
            }
        }
        impl crate::TaskResultLifecycle for NoTaskEffects {
            fn discard_task(&self, _: TaskIdentity) {
                panic!("a Reserved Task never owns a Task result");
            }
            fn retire_task_result(&self, _: TaskIdentity) {
                panic!("a Reserved Task never owns a Task result");
            }
        }
        impl crate::TaskExecutionMetrics for NoTaskEffects {
            fn record_task_created(&self) {
                panic!("a Reserved Task never reaches the Task creation gate");
            }
        }
        #[derive(Debug)]
        struct OriginalBacking {
            _permit: tokio::sync::OwnedSemaphorePermit,
            drops: Arc<AtomicUsize>,
        }
        impl crate::WorkerIngressBacking for OriginalBacking {}
        impl Drop for OriginalBacking {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        #[derive(Debug)]
        struct OriginalRaw {
            _backing: crate::WorkerIngressResponsibility,
            drops: Arc<AtomicUsize>,
            getters: Arc<AtomicUsize>,
            thread: Arc<Mutex<Option<ThreadId>>>,
        }
        impl CreationContent for OriginalRaw {
            fn encoded_len(&self) -> usize {
                self.getters.fetch_add(1, Ordering::SeqCst);
                1
            }
            fn retained_bytes(&self) -> usize {
                self.getters.fetch_add(1, Ordering::SeqCst);
                1
            }
            fn into_stored(self: Box<Self>) -> Box<dyn Any + Send> {
                self.getters.fetch_add(1, Ordering::SeqCst);
                self
            }
        }
        impl Drop for OriginalRaw {
            fn drop(&mut self) {
                *self.thread.lock().unwrap() = Some(thread::current().id());
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let raw_drops = Arc::new(AtomicUsize::new(0));
        let raw_getters = Arc::new(AtomicUsize::new(0));
        let backing_drops = Arc::new(AtomicUsize::new(0));
        let raw_thread = Arc::new(Mutex::new(None));
        // This is one actual component ingress position, retained inside the
        // original opaque capture. It does not claim runtime permit geometry.
        let backing_gate = Arc::new(tokio::sync::Semaphore::new(1));
        let backing =
            crate::WorkerIngressResponsibility::from_admitted(Arc::new(OriginalBacking {
                _permit: backing_gate.clone().try_acquire_owned().unwrap(),
                drops: backing_drops.clone(),
            }));
        let health = Arc::new(ExecutionHealth::new());
        let raw = OriginalRaw {
            _backing: backing,
            drops: raw_drops.clone(),
            getters: raw_getters.clone(),
            thread: raw_thread.clone(),
        };
        let (mut failed, failed_task, failed_work, mut failed_create, failed_load) =
            pending_loading_task_fixture_with_submit(None, |f, task, work| {
                let registration = ready_owner(f);
                let descriptor = TaskDescriptor::try_new(
                    task,
                    novarocks_cluster_types::UniqueId::new(77, 88),
                    NonZeroUsize::new(1).unwrap(),
                    vec![],
                    ExchangeTopology::default(),
                )
                .unwrap();
                let request = Arc::new(
                    CreateTask::try_new(operation(79), f.identity, descriptor, vec![]).unwrap(),
                );
                let binding = TaskHostBinding {
                    registration,
                    node_execution: f.identity,
                    task_source: ActorId::new(86).unwrap(),
                    protocol_generation: generation(),
                    pending: Arc::new(RpcTaskPending),
                    health: health.clone(),
                };
                let payload = TaskCreatePayload {
                    id: PayloadId(1),
                    request,
                    input: TaskCreationInput::new(
                        FrozenBytes::freeze_encoded(vec![1]),
                        Box::new(raw),
                    ),
                    ingress_retained_bytes: 0,
                };
                f.service
                    .node_execution(f.identity)
                    .unwrap()
                    .lock()
                    .unwrap()
                    .submit_task_create(work, payload, binding)
                    .unwrap_or_else(|_| panic!("the same original R captures its rich Create"));
            });
        let failed_input = failed_load.input;
        let guard_before = failed
            .runtime
            .step_reservations(
                node_execution_actor(),
                failed_input,
                None,
                crate::control_runtime::actors::NodeExecutionActor::BATCH_SLOTS,
            )
            .unwrap();
        assert!(guard_before.is_empty());
        let (r_header, root_registration) = {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let host = address.lock().unwrap();
            let r = host.resources.requests[&failed_work]
                .observation_for_test()
                .unwrap();
            assert_eq!(r.return_state, ReturnState::Reserved);
            (r.header, host.control_registration.clone())
        };
        assert_eq!(
            failed
                .service
                .node_execution(failed.identity)
                .unwrap()
                .lock()
                .unwrap()
                .resources
                .requests
                .len(),
            1
        );
        assert!(!r_header.is_retired());
        // This is the actual healthy outer preflight, before the same Core
        // fails between that check and local loading storage admission.
        failed.runtime.validate_effect_ticket(&failed_load).unwrap();
        let failure = failure_publications::actual_failure(&mut failed);
        let failure_input = failure.input;
        assert!(
            failed
                .runtime
                .effect_completion_observer(&failed_load)
                .is_ok()
        );
        assert!(
            failed
                .runtime
                .effect_inventory(node_execution_actor(), failed_input, None, 1)
                .unwrap()
                .iter()
                .any(|(_, state)| *state == EffectState::Started)
        );
        assert_eq!(
            failed
                .runtime
                .step_reservations(node_execution_actor(), failed_input, None, 1)
                .unwrap(),
            guard_before
        );
        let binding = TaskHostBinding {
            registration: ready_owner(&failed),
            node_execution: failed.identity,
            task_source: ActorId::new(86).unwrap(),
            protocol_generation: generation(),
            pending: Arc::new(RpcTaskPending),
            health: health.clone(),
        };
        {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let mut host = address.lock().unwrap();
            let error = host
                .adopt_task(&failed.runtime, &failed_load, &binding)
                .unwrap_err();
            assert!(matches!(
                error,
                NodeExecutionHostError::Task(TaskHostError::ActorTurn(
                    ActorTurnError::FailurePublicationRequired
                        | ActorTurnError::Effect(EffectError::StaleGeneration)
                ))
            ));
            assert!(matches!(host.tasks.get(&failed_task),
                Some(TaskHostOwner::Unpublished(owner)) if owner.matches_loading(&failed_load)));
            assert!(host.task_io.member_inputs[&failed_task].is_none());
            assert!(host.resources.pending_host_jobs.actor_effect.is_none());
            // Move the same Started ticket into the existing refusal custody;
            // no new dispatch, guard, report or permission is manufactured.
            host.resources.pending_host_jobs.actor_effect = Some(failed_load);
            host.begin_failure_publications(failure).unwrap();
        }
        assert!(
            failed
                .runtime
                .step_reservations(node_execution_actor(), failed_input, None, 1)
                .unwrap()
                .is_empty(),
            "the failed election never obtains a loading reservation"
        );
        assert_eq!(raw_drops.load(Ordering::SeqCst), 0);
        assert_eq!(raw_getters.load(Ordering::SeqCst), 0);
        assert_eq!(backing_drops.load(Ordering::SeqCst), 0);
        let (executor, mut ports) =
            failure_publications::original_lifecycle_executor(&failed.runtime, root_registration);
        let no_task = Arc::new(NoTaskEffects);
        ports.protocol_events = Some(crate::TaskExecutionPorts::new(
            novarocks_execution::runtime::termination::Termination::worker(
                novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
            ),
            no_task.clone(),
            no_task.clone(),
            no_task,
            health,
        ));
        {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let mut host = address.lock().unwrap();
            assert!(matches!(
                host.advance_failed_task_cleanup(&ports, 0),
                Err(
                    crate::control_runtime::node_execution_host::NodeExecutionIoHandoffError::Failure(
                        failure::FailurePublicationError::NotDrained
                    )
                )
            ));
        }
        let (drained, supervisor_alive) =
            failure_publications::drain_one_unit_turns(&mut failed, failure_input);
        assert!(drained && supervisor_alive);
        let failed_delivery = failed_create
            .try_take()
            .expect("the original Create receives OwnerFailed");
        assert!(matches!(
            failed_delivery.body(),
            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(OperationOutcome::OwnerFailed))
        ));
        let mut task_retired = false;
        for _ in 0..128 {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let mut host = address.lock().unwrap();
            let runnable = host.advance_failed_task_cleanup(&ports, 1).unwrap();
            if !host.tasks.contains_key(&failed_task) {
                task_retired = true;
                break;
            }
            assert!(
                runnable,
                "the original unused metadata cannot park on an external R"
            );
        }
        assert!(task_retired);
        assert!(
            failed
                .runtime
                .input_custody(node_execution_actor(), failed_input)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            failed
                .service
                .node_execution(failed.identity)
                .unwrap()
                .lock()
                .unwrap()
                .resources
                .requests
                .len(),
            1
        );
        assert!(!r_header.is_retired());
        assert_eq!(raw_drops.load(Ordering::SeqCst), 0);
        assert_eq!(raw_getters.load(Ordering::SeqCst), 0);
        assert_eq!(backing_drops.load(Ordering::SeqCst), 0);
        assert_eq!(backing_gate.available_permits(), 0);
        {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let mut host = address.lock().unwrap();
            host.advance_request_notification(failed_work, &ports)
                .unwrap();
            assert!(!host.advance_request(failed_work).unwrap());
        }
        assert_eq!(raw_drops.load(Ordering::SeqCst), 0);
        drop((failed_create, failed_delivery));
        failed
            .service
            .node_execution(failed.identity)
            .unwrap()
            .lock()
            .unwrap()
            .advance_request_notification(failed_work, &ports)
            .unwrap();
        drop(
            executor
                .shutdown()
                .unwrap_or_else(|_| panic!("the original disposal host joins")),
        );
        assert_eq!(raw_drops.load(Ordering::SeqCst), 1);
        assert_eq!(raw_getters.load(Ordering::SeqCst), 0);
        assert_eq!(backing_drops.load(Ordering::SeqCst), 1);
        assert_eq!(backing_gate.available_permits(), 1);
        assert_ne!(raw_thread.lock().unwrap().unwrap(), thread::current().id());
        {
            let address = failed.service.node_execution(failed.identity).unwrap();
            let host = address.lock().unwrap();
            assert_eq!(
                host.resources.requests[&failed_work]
                    .observation_for_test()
                    .unwrap()
                    .return_state,
                ReturnState::Filled
            );
        }
        // Pure custody takes the actual physical return; no report is filled
        // or consumed by this test and no authority exit is synthesized.
        assert!(
            failed
                .service
                .node_execution(failed.identity)
                .unwrap()
                .lock()
                .unwrap()
                .advance_request(failed_work)
                .unwrap()
        );
        assert!(r_header.is_retired());
        assert_eq!(
            failed
                .service
                .node_execution(failed.identity)
                .unwrap()
                .lock()
                .unwrap()
                .resources
                .requests
                .len(),
            0
        );
        drop(ports);
        failure_publications::finish_failed_fixture(failed, failure_input);
    }
}

mod source_slot_lifetime;

mod failure_publications;

mod failed_runtime_inputs;

mod task_host_calls;

mod internal;

#[test]
fn unused_task_domain_sources_and_direct_return_finish_from_original_ready_notices() {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(91));
    // This real external Drop is the only initial R notification. No timer,
    // extra producer event or manual retry contributes to the observed drain.
    drop(handle);
    let settled = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .domain_funding_ready_drain_for_test(work, &ready, false);
    finish(f);
    assert!(
        settled,
        "ready Domain Source2/direct funding parked with an empty R ready queue"
    );
}

#[test]
fn ready_direct_domain_return_finishes_when_an_earlier_sibling_is_also_ready() {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(92));
    drop(handle);
    let settled = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .domain_funding_ready_drain_for_test(work, &ready, true);
    finish(f);
    assert!(
        settled,
        "original direct return parked after an unrelated ready sibling won the reaper turn"
    );
}

#[test]
fn pending_task_domain_funding_finishes_from_original_ready_notices() {
    let mut f = original_node_execution(1);
    let ready = ready(&f, 1);
    let (work, handle) = admit(&mut f, &ready, operation(93));
    drop(handle);
    let settled = f
        .service
        .node_execution(f.identity)
        .unwrap()
        .lock()
        .unwrap()
        .pending_domain_funding_ready_drain_for_test(work, &ready);
    finish(f);
    assert!(
        settled,
        "untaken Task domain funding parked after the original ready queue drained"
    );
}
