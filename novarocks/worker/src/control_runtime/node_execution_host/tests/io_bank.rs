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

//! The original NodeExecution funds these unused metadata roles. No host instance,
//! M/R callback, materialization or successful Core fact is fabricated.

use super::*;
use crate::control_runtime::node_execution_io::{
    NODE_EXECUTION_IO_CALLBACKS, NODE_EXECUTION_IO_COMPLETIONS, NodeExecutionIoError,
};

fn adopted_metadata_node_execution() -> Harness {
    let mut fixture = Harness::new(NODE_EXECUTION_BOOTSTRAP_STORAGE);
    let materialize = fixture.materialize();
    let binding = fixture.binding(node_execution_actor(), &materialize);
    fixture
        .service
        .adopt_node_execution(&materialize, binding)
        .unwrap();
    fixture.complete_materialize_handoff(materialize);
    fixture
}

#[test]
fn an_original_node_execution_binds_and_withdraws_its_prepaid_io_bank_without_new_charge() {
    let mut fixture = adopted_metadata_node_execution();
    let scope = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    let baseline = scope.snapshot().unwrap();
    let original_callbacks = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_io()
        .unwrap();
    let admitted = scope.snapshot().unwrap();
    let callbacks = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    let duplicate_refused = matches!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .admit_io(),
        Err(NodeExecutionHostError::Io(
            NodeExecutionIoError::AlreadyAdmitted
        ))
    );
    let duplicate_unchanged = scope.snapshot().unwrap() == admitted;
    let inventory = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .resources
        .io
        .take()
        .unwrap();
    inventory.withdraw_unused();
    let withdrawn = scope.snapshot().unwrap();
    let callbacks_after_withdrawal = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    let withdrawn_bank_cannot_rebind = matches!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .admit_io(),
        Err(NodeExecutionHostError::Io(
            NodeExecutionIoError::AlreadyAdmitted
        ))
    );
    let withdrawal_retry_unchanged = scope.snapshot().unwrap() == withdrawn;
    let reaped = fixture
        .ledger
        .reap_scope_ready(scope.id(), NODE_EXECUTION_IO_COMPLETIONS)
        .unwrap();
    let restored = scope.snapshot().unwrap();
    let (host, retirement) = fixture.actual_model_refusal_retirement();
    fixture.finish_retired_node_execution(host, retirement);

    assert_eq!(admitted.work, baseline.work + NODE_EXECUTION_IO_COMPLETIONS);
    assert_eq!(
        admitted.storage,
        baseline.storage + NODE_EXECUTION_IO_COMPLETIONS
    );
    assert_eq!(
        callbacks.standing_inputs,
        original_callbacks.standing_inputs + NODE_EXECUTION_IO_CALLBACKS
    );
    assert_eq!(callbacks.inputs, 0);
    assert!(duplicate_refused);
    assert!(duplicate_unchanged);
    assert_eq!(withdrawn.work, admitted.work);
    assert_eq!(withdrawn.storage, baseline.storage);
    assert_eq!(
        callbacks_after_withdrawal.standing_inputs,
        original_callbacks.standing_inputs
    );
    assert_eq!(callbacks_after_withdrawal.inputs, 0);
    assert!(withdrawn_bank_cannot_rebind);
    assert!(withdrawal_retry_unchanged);
    assert_eq!(reaped, NODE_EXECUTION_IO_COMPLETIONS);
    assert_eq!(restored.work, baseline.work);
    assert_eq!(restored.storage, baseline.storage);
}

#[test]
fn a_stopped_and_sealed_node_execution_refuses_io_before_binding_any_partial_role() {
    let mut fixture = adopted_metadata_node_execution();
    let scope = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    let baseline = scope.snapshot().unwrap();
    // Obtain the actual pure Core close while its real lifecycle source is
    // still open. A later driver seal cannot be reopened to invent that fact.
    fixture.close_model_core();
    fixture
        .runtime
        .close_actor_admission(node_execution_actor())
        .unwrap();
    // This stopped component driver withdraws its one original unused parent
    // source before sealing; an empty input queue alone cannot revoke it.
    assert!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .resources
            .owner_control
            .close_for_teardown()
            .unwrap()
    );
    assert!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .resources
            .internal
            .close_for_teardown()
            .unwrap()
    );
    // Closing the original unused sources leaves their actual host-ready
    // notification queued. Release only claims whose batches really drained
    // before asking the scheduler to seal this same actor.
    Harness::release_drained_effect_claims(&fixture.runtime);
    fixture.runtime.seal_actor(node_execution_actor()).unwrap();
    let callback_refused = matches!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .admit_io(),
        Err(NodeExecutionHostError::Io(NodeExecutionIoError::Runtime(
            novarocks_control_runtime::transaction::RuntimeError::Scope(
                novarocks_control_runtime_core::scope::ScopeError::Stopped
            )
        )))
    );
    let partial = scope.snapshot().unwrap();
    let no_inventory = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .resources
        .io
        .is_none();
    let callbacks = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    let failed_bank_cannot_rebind = matches!(
        fixture
            .service
            .node_execution(fixture.identity)
            .unwrap()
            .lock()
            .unwrap()
            .admit_io(),
        Err(NodeExecutionHostError::Io(
            NodeExecutionIoError::AlreadyAdmitted
        ))
    );
    let refusal_retry_unchanged = scope.snapshot().unwrap() == partial;
    let reaped = fixture
        .ledger
        .reap_scope_ready(scope.id(), NODE_EXECUTION_IO_COMPLETIONS)
        .unwrap();
    let restored = scope.snapshot().unwrap();
    // The actual seal can be repeated by the ordinary metadata cleanup path.
    // Its success grants neither an Active fact nor a materialization result.
    let resealed = fixture.runtime.seal_actor(node_execution_actor()).is_ok();
    let (host, retirement) = fixture.actual_model_refusal_retirement();
    fixture.finish_retired_node_execution(host, retirement);

    assert!(callback_refused);
    assert!(no_inventory);
    // The actual Core close already stopped business admission. M is the
    // first bank role, so this earlier gate refuses before any partial role
    // or callback exists; the sealed mailbox grants no later admission.
    assert_eq!(partial.work, baseline.work);
    assert_eq!(partial.storage, baseline.storage);
    assert_eq!(callbacks.inputs, 0);
    assert_eq!(callbacks.standing_inputs, 0);
    assert!(failed_bank_cannot_rebind);
    assert!(refusal_retry_unchanged);
    assert_eq!(reaped, 0);
    assert_eq!(restored.work, baseline.work);
    assert_eq!(restored.storage, baseline.storage);
    assert!(resealed);
}

#[test]
fn an_actual_holder_cleanup_retires_with_only_its_host_observer_and_no_core_callback() {
    use crate::{
        control_runtime::{
            node_execution_io::NodeExecutionIoParts,
            reported_work_admission::{adopt_reported_work, dispose_unused_completion},
        },
        task_completion_set::AdmittedCompletionTransfer,
    };
    use novarocks_control_runtime::exit_custody::ExitCustody;
    use novarocks_control_runtime_core::identity::ConsumerId;
    use std::thread;

    let mut fixture = adopted_metadata_node_execution();
    let scope = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .scope()
        .clone();
    let baseline = scope.snapshot().unwrap();
    let original_callbacks = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .admit_io()
        .unwrap();
    let NodeExecutionIoParts {
        materialization,
        release,
        holder,
        mut materialization_input,
        mut release_input,
    } = fixture
        .service
        .node_execution(fixture.identity)
        .unwrap()
        .lock()
        .unwrap()
        .resources
        .io
        .take()
        .unwrap()
        .into_parts();
    let no_core_input_before = fixture
        .runtime
        .input_inventory(node_execution_actor(), None, 8)
        .unwrap()
        .is_empty();
    let AdmittedCompletionTransfer {
        work,
        capacity,
        report,
    } = holder;
    let holder_report = report.clone();
    let reported = adopt_reported_work(work, capacity, report);
    let (holder, mut authority) = ExitCustody::from_admitted(reported);
    let holder = thread::spawn(move || {
        authority.start().unwrap();
        // This original holder has no instance or opaque capture yet. Its
        // actual host invocation ends here, independently of either M/R role.
        authority.exited().unwrap();
        holder
    })
    .join()
    .unwrap();
    assert!(holder.actual_exit_ready().unwrap());
    holder_report.consume(ConsumerId::new(2).unwrap()).unwrap();
    let retired_without_core = holder.try_retire().unwrap();
    if !retired_without_core {
        // Preserve the real oracle above. If the constructor still declared a
        // phantom Core consumer, acknowledge it only for diagnostic teardown,
        // so strict Scope Drop cannot replace the intended ordinary assertion.
        holder_report.consume(ConsumerId::new(1).unwrap()).unwrap();
        assert!(holder.try_retire().unwrap());
    }
    let no_core_input_after = fixture
        .runtime
        .input_inventory(node_execution_actor(), None, 8)
        .unwrap()
        .is_empty();
    drop(holder_report);
    drop(holder);
    dispose_unused_completion(materialization);
    dispose_unused_completion(release);
    materialization_input.close_after_exit().unwrap();
    release_input.close_after_exit().unwrap();
    let report_storage_restored = scope.snapshot().unwrap().storage == baseline.storage;
    let reaped = fixture
        .ledger
        .reap_scope_ready(scope.id(), NODE_EXECUTION_IO_COMPLETIONS)
        .unwrap();
    let restored = scope.snapshot().unwrap();
    let callbacks = fixture.runtime.snapshot(node_execution_actor()).unwrap();
    let (host, retirement) = fixture.actual_model_refusal_retirement();
    fixture.finish_retired_node_execution(host, retirement);

    assert!(
        retired_without_core,
        "the physical holder must not wait for a Core callback it never owns"
    );
    assert!(no_core_input_before);
    assert!(no_core_input_after);
    assert!(report_storage_restored);
    assert_eq!(reaped, NODE_EXECUTION_IO_COMPLETIONS);
    assert_eq!(restored.work, baseline.work);
    assert_eq!(restored.storage, baseline.storage);
    assert_eq!(
        callbacks.standing_inputs,
        original_callbacks.standing_inputs
    );
    assert_eq!(callbacks.inputs, 0);
}
