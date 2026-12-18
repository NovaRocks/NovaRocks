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

//! Real original metadata/decoder/session boundaries, without starting BE writers.
use super::*;
use crate::query_execution::write_result::{RootWriteDecodeContract, RootWriteResultDecoder};
use crate::query_execution::write_session::tests::{
    commit_fragment_bytes, fixture_with_outcome, known_committed, request_context,
};
use novarocks_workload_control::{WorkClass, WorkRequest, WorkloadConfig, WorkloadControl};
use std::task::{Context, Waker};

fn original_runtime() -> WorkloadControl {
    let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    control.mark_ready().unwrap();
    control
}
fn writer_facts() -> (QueryExecutionId, PlanSeal, Option<Arc<[u8]>>) {
    let cohorts = TaskManifestBinding::original_writer_occurrences_for_test();
    assert_eq!(
        cohorts.len(),
        2,
        "two actual placements of the checked writer"
    );
    let execution = cohorts[0].task().query_execution_id();
    let plan = cohorts[0].plan();
    let quote = WriterIndexLayout::for_occurrences(cohorts.len())
        .unwrap()
        .unwrap();
    assert_eq!(quote.occurrences(), 2);
    assert_eq!(quote.metadata_bytes(), 2 * COHORT_BYTES);
    let facts = Some(encode_occurrences(cohorts.into_iter().rev(), quote).unwrap());
    (execution, plan, facts)
}

fn register_original(
    session: &ConnectorWriteSession,
    rewritten_target: Option<&ConnectorRewrittenTargetFact>,
) -> (QueryExecutionId, PlanSeal) {
    let (execution, plan, mut facts) = writer_facts();
    let expected = facts.as_ref().unwrap().to_vec();
    session
        .register_production_ready_in(
            execution,
            plan,
            &[WriteTargetOrdinal::try_new(0).unwrap()],
            &mut facts,
            rewritten_target,
        )
        .unwrap();
    assert_eq!(
        session
            .productions
            .lock()
            .unwrap()
            .current
            .as_ref()
            .unwrap()
            ._writers
            .as_ref(),
        expected
    );
    (execution, plan)
}

fn decoder(
    session: &ConnectorWriteSession,
    execution: QueryExecutionId,
    plan: PlanSeal,
) -> RootWriteResultDecoder {
    let targets = [WriteTargetOrdinal::try_new(0).unwrap()];
    let mut decoder = RootWriteResultDecoder::for_test_local(
        RootWriteDecodeContract::try_new(
            &targets,
            session.targets(),
            novarocks_result_types::PerKind::empty(),
        )
        .unwrap(),
    );
    decoder.bind_production_execution(execution, plan);
    decoder
}
/// The exact connector registration can verify writer membership before End,
/// independently of the coordinator production mutex and the session's receiving phase.
#[test]
fn original_writer_index_is_available_before_first_record_and_without_coordinator_lock() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(2, 1, known_committed());
    let session = &fixture.session;
    let catalog_name = session.catalog_properties().handle().catalog_name().clone();
    let supplied = Arc::new([19_u8; 32]);
    let fact = ConnectorRewrittenTargetFact::new(
        novarocks_connector_types::LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
        },
        Arc::clone(&supplied),
    );
    let (execution, plan) = register_original(session, Some(&fact));
    {
        let recorded = fixture.recorded.lock().unwrap();
        let [Some(received)] = recorded.received_rewritten_targets.as_slice() else {
            panic!("connector registration lost the rewritten target fact");
        };
        assert!(Arc::ptr_eq(
            received.value(catalog_name.as_str()).unwrap(),
            &supplied
        ));
    }
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let proof = {
        let recorded = fixture.recorded.lock().unwrap();
        let [(query, targets, proof)] = recorded.received_query_registrations.as_slice() else {
            panic!("exactly one connector registration must precede arrivals");
        };
        assert_eq!(
            *query,
            super::super::write_query_identity(execution, plan).unwrap()
        );
        assert_eq!(targets, &[target]);
        Arc::clone(proof.as_ref().unwrap())
    };
    assert!(session.has_unreceived_productions().unwrap());
    assert_eq!(fixture.received_fragment_count(), 0);

    let (done, completed) = std::sync::mpsc::sync_channel(1);
    let lock = session.productions.lock().unwrap();
    let checker = std::thread::spawn(move || {
        let cohorts = TaskManifestBinding::original_writer_occurrences_for_test();
        for cohort in cohorts {
            let mut query = [0; 16];
            query[..8].copy_from_slice(&execution.query_id().high().to_be_bytes());
            query[8..].copy_from_slice(&execution.query_id().low().to_be_bytes());
            let attempt = execution.attempt_id().get();
            let mut key = [0; 16];
            key[..8].copy_from_slice(&cohort.task_key().high().to_be_bytes());
            key[8..].copy_from_slice(&cohort.task_key().low().to_be_bytes());
            let mut foreign_query = query;
            foreign_query[0] ^= 1;
            let mut foreign_key = key;
            foreign_key[0] ^= 1;
            let physical = |query, attempt, task, writer_ordinal| {
                ConnectorWriterPhysicalContext::new(query, attempt, task, 17, writer_ordinal)
            };
            assert!(
                proof
                    .admits(target, &physical(query, attempt, key, 0))
                    .unwrap()
            );
            for other in [
                physical(foreign_query, attempt, key, 0),
                physical(query, attempt + 1, key, 0),
                physical(query, attempt, foreign_key, 0),
                physical(query, attempt, key, 1),
            ] {
                assert!(!proof.admits(target, &other).unwrap());
            }
            assert!(
                !proof
                    .admits(
                        WriteTargetOrdinal::try_new(1).unwrap(),
                        &physical(query, attempt, key, 0),
                    )
                    .unwrap()
            );
        }
        drop(proof);
        let _ = done.send(());
    });
    let completed_under_lock = completed.recv_timeout(std::time::Duration::from_secs(5));
    drop(lock);
    checker.join().unwrap();
    completed_under_lock.expect("writer proof must not require the coordinator production lock");

    let mut root = decoder(session, execution, plan);
    let mut decode = session.computation_decode(&[target]).unwrap();
    decode
        .apply_body(
            &mut root,
            &crate::query_execution::write_result::tests::component_write_body(
                commit_fragment_bytes(),
            ),
        )
        .unwrap();
    assert_eq!(fixture.received_fragment_count(), 1);
    assert!(session.has_unreceived_productions().unwrap());
    root.check_relay_end(2).unwrap();
    root.observe_root_eof().unwrap();
    let segment = decode.complete_root(root.finish().unwrap()).unwrap();
    session.receiving_port().accept(segment).unwrap();
    assert!(session.production_fully_received().unwrap());
    session.abort_for_test(request_context()).unwrap();
    work.business.release();
    work.owner.complete();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

/// A definite connector registration refusal before dispatch cannot leave an
/// unknown production in the original workload ledger.
#[test]
fn connector_registration_refusal_withdraws_only_its_undispatched_production() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = &fixture.session;
    fixture.recorded.lock().unwrap().query_registration_failure = Some(ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "scripted connector rejected the original query registration",
    ));
    let (execution, plan, mut facts) = writer_facts();
    let result = session.register_production_ready_in(
        execution,
        plan,
        &[WriteTargetOrdinal::try_new(0).unwrap()],
        &mut facts,
        None,
    );
    assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::CorruptData);
    assert!(session.production_never_registered().unwrap());
    assert!(
        fixture
            .recorded
            .lock()
            .unwrap()
            .received_query_registrations
            .is_empty()
    );
    assert_eq!(
        session.abort_production().unwrap(),
        novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::NotStarted,
    );
    session.abort_for_test(request_context()).unwrap();
    work.business.release();
    work.owner.complete();
    assert_eq!(control.snapshot().root_responsibilities, 0);
}

/// A connector registration unwind preserves the original unknown claim and
/// leaves its coordinator terminal owner able to drive the original abort.
#[test]
fn connector_registration_panic_preserves_unproven_production_and_abort_access() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = &fixture.session;
    fixture.recorded.lock().unwrap().panic_query_registration = true;
    let (execution, plan, mut facts) = writer_facts();
    let expected = facts.as_ref().unwrap().to_vec();

    let unwound = catch_unwind(AssertUnwindSafe(|| {
        session.register_production_ready_in(
            execution,
            plan,
            &[WriteTargetOrdinal::try_new(0).unwrap()],
            &mut facts,
            None,
        )
    }));
    assert!(unwound.is_err());
    assert!(facts.is_none(), "the writer index was already registered");
    assert!(session.has_unreceived_productions().unwrap());
    assert_eq!(
        session
            .productions
            .lock()
            .unwrap()
            .current
            .as_ref()
            .unwrap()
            ._writers
            .as_ref(),
        expected
    );
    session.abort_for_test(request_context()).unwrap();
    assert_eq!(
        fixture.recorded.lock().unwrap().abort_production,
        Some(novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::Unproven),
    );
    work.business.release();
    work.owner.complete();
    assert_eq!(
        session
            .productions
            .lock()
            .unwrap()
            .current
            .as_ref()
            .unwrap()
            ._writers
            .as_ref(),
        expected
    );
}

#[test]
fn checked_writer_prefix_without_end_keeps_actual_record_and_refuses_cleanup_complete() {
    for targets in [1, 2] {
        let control = original_runtime();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let fixture = fixture_with_outcome(targets, 1, known_committed());
        let session = fixture.session;
        let (execution, plan) = register_original(&session, None);
        let mut decoder = decoder(&session, execution, plan);
        decoder
            .apply_relay_body(
                &crate::query_execution::write_result::tests::component_write_body(
                    commit_fragment_bytes(),
                ),
            )
            .unwrap();
        assert!(
            decoder.finish().is_err(),
            "a real prefix cannot manufacture complete End"
        );
        let failure = session
            .prepare_finish_call(request_context())
            .err()
            .expect("a registered writer prefix cannot publish without complete End");
        assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(session.terminal.lock().unwrap().is_none());
        assert_eq!(session.accumulated_row_count().unwrap(), 0);
        assert_eq!(fixture.recorded.lock().unwrap().finish, 0);
        let mut call = session.prepare_abort_call(request_context()).unwrap();
        assert!(
            call.poll_completed(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        assert!(
            call.local_health_failure().is_none(),
            "missing End is retained responsibility, not a local poll failure"
        );
        let mut outcome = None;
        call.take_abort_outcome_in(&mut outcome).unwrap();
        let outcome = outcome.unwrap().unwrap();
        assert!(matches!(
            outcome,
            ConnectorWriteAbortOutcome::KnownUncommitted {
                cleanup: novarocks_connector_api::connector::ExternalMutationFinalization::Failed(
                    _
                )
            }
        ));
        assert!(session.has_unreceived_productions().unwrap());
        assert!(
            session.has_no_accepted_formation().unwrap(),
            "actual abort may retire decoded formation without disposing unknown production"
        );
        assert_eq!(
            session.cleanup_responsibility().unwrap(),
            novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Retained
        );
        drop(session);
        work.business.release();
        work.owner.complete();
    }
}
#[test]
fn complete_actual_end_moves_same_set_then_requires_explicit_publication_disposition() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = fixture.session;
    let (execution, plan) = register_original(&session, None);
    assert!(matches!(
        fixture
            .recorded
            .lock()
            .unwrap()
            .received_rewritten_targets
            .as_slice(),
        [None]
    ));
    let mut decoder = decoder(&session, execution, plan);
    decoder
        .apply_relay_body(
            &crate::query_execution::write_result::tests::component_write_body(
                commit_fragment_bytes(),
            ),
        )
        .unwrap();
    decoder.check_relay_end(2).unwrap();
    decoder.observe_root_eof().unwrap();
    let prepared = decoder.finish().unwrap();
    let decode = session
        .computation_decode(&[WriteTargetOrdinal::try_new(0).unwrap()])
        .unwrap();
    let interpreted = decode.interpret(prepared).unwrap();
    let accepted = session.receiving_port().accept(interpreted).unwrap();
    assert!(accepted.belongs_to(&session));
    assert_eq!(accepted.row_count(), 3);
    assert!(session.production_fully_received().unwrap());
    work.business.release();
    work.owner.complete();
    let mut call = session.prepare_finish_call(request_context()).unwrap();
    assert!(
        call.poll_needed_ready(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    assert!(call.needed_ready().is_some());
    assert_eq!(
        call.publication_disposition(),
        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted)
    );
    assert!(
        call.poll_completed(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    drop(call);
}

#[test]
fn terminal_decision_during_registration_keeps_both_original_sources() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = fixture.session;
    let (execution, plan, mut facts) = writer_facts();
    let expected = facts.as_ref().unwrap().to_vec();
    let _actual_abort = session.abort_for_test(request_context()).unwrap();
    assert!(
        session
            .register_production_ready_in(
                execution,
                plan,
                &[WriteTargetOrdinal::try_new(0).unwrap()],
                &mut facts,
                None,
            )
            .is_err()
    );
    assert_eq!(facts.as_ref().unwrap().as_ref(), expected);
    assert!(session.productions.lock().unwrap().current.is_none());
    work.business.release();
    work.owner.complete();
    assert!(control.snapshot().root_responsibilities == 0);
}

#[test]
fn complete_original_end_transfers_same_union_to_abort_call_and_retires_canonical_rows() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = fixture.session;
    let (execution, plan) = register_original(&session, None);
    let mut decoder = decoder(&session, execution, plan);
    decoder
        .apply_relay_body(
            &crate::query_execution::write_result::tests::component_write_body(
                commit_fragment_bytes(),
            ),
        )
        .unwrap();
    decoder.check_relay_end(2).unwrap();
    decoder.observe_root_eof().unwrap();
    let original = decoder.finish().unwrap();
    let decode = session
        .computation_decode(&[WriteTargetOrdinal::try_new(0).unwrap()])
        .unwrap();
    let interpreted = decode.interpret(original).unwrap();
    let accepted = session.receiving_port().accept(interpreted).unwrap();
    assert!(accepted.belongs_to(&session));
    assert!(session.production_fully_received().unwrap());
    let mut call = session.prepare_abort_call(request_context()).unwrap();
    assert!(
        !session.has_no_accepted_formation().unwrap(),
        "accepted output in the original abort input still owns its complete payload"
    );
    assert_eq!(session.accumulated_row_count().unwrap(), 3);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(call.poll_completed(&mut cx).is_ready());
    let mut result = None;
    call.take_abort_outcome_in(&mut result).unwrap();
    assert!(matches!(
        result,
        Some(Ok(ConnectorWriteAbortOutcome::KnownUncommitted { .. }))
    ));
    let recorded = fixture.recorded.lock().unwrap();
    assert_eq!(
        recorded.abort_production,
        Some(
            novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::CompleteReceived
        )
    );
    assert_eq!(recorded.abort_received_fragments, Some(1));
    assert_eq!(recorded.finish, 0);
    drop(recorded);
    drop((call, session, accepted));
    work.business.release();
    work.owner.complete();
}

#[test]
fn cancel_between_precheck_and_claim_hands_same_complete_end_to_original_abort() {
    let control = original_runtime();
    let work = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let fixture = fixture_with_outcome(1, 1, known_committed());
    let session = fixture.session;
    let (execution, plan) = register_original(&session, None);
    let mut decoder = decoder(&session, execution, plan);
    decoder
        .apply_relay_body(
            &crate::query_execution::write_result::tests::component_write_body(
                commit_fragment_bytes(),
            ),
        )
        .unwrap();
    decoder.check_relay_end(2).unwrap();
    decoder.observe_root_eof().unwrap();
    let decode = session
        .computation_decode(&[WriteTargetOrdinal::try_new(0).unwrap()])
        .unwrap();
    let accepted = session
        .receiving_port()
        .accept(decode.interpret(decoder.finish().unwrap()).unwrap())
        .unwrap();
    assert!(accepted.belongs_to(&session));
    assert_eq!(session.accumulated_row_count().unwrap(), 3);
    let stop = novarocks_connector_api::connector::ConnectorStopOwner::new();
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        stop.view(),
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    assert!(
        !context.is_cancelled(),
        "the earlier business precheck passed"
    );
    stop.request_stop();
    let mut call = None;
    let mut refusal = None;
    session
        .prepare_finish_or_abort_call_in(context, &mut call, &mut refusal)
        .unwrap();
    assert_eq!(
        refusal.as_ref().unwrap().kind(),
        ConnectorErrorKind::Cancelled
    );
    let mut call = call.unwrap();
    assert!(
        call.poll_completed(&mut Context::from_waker(Waker::noop()))
            .is_ready()
    );
    let mut outcome = None;
    call.take_abort_outcome_in(&mut outcome).unwrap();
    assert!(matches!(
        outcome,
        Some(Ok(ConnectorWriteAbortOutcome::KnownUncommitted { .. }))
    ));
    let recorded = fixture.recorded.lock().unwrap();
    assert_eq!(
        recorded.abort_production,
        Some(
            novarocks_connector_api::connector::write_stack::ConnectorWriteAbortProduction::CompleteReceived
        )
    );
    assert_eq!(recorded.abort_received_fragments, Some(1));
    assert_eq!(recorded.finish, 0);
    drop(recorded);
    drop((call, session, accepted, refusal));
    work.business.release();
    work.owner.complete();
}
