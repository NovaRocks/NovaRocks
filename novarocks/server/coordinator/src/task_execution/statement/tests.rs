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

//! Statement counters reflect the accepted facts before client settlement.

pub(in crate::task_execution) mod fixtures;
use super::*;
use crate::task_execution::tests::start;
use fixtures::with_statement;
use futures::FutureExt;
use novarocks_coordination_types::{AttemptActionId, AttemptNodeExecutionConvergence};
use novarocks_execution_types::{OperationKind, OperationOutcome, operation::OperationResult};
use std::num::NonZeroU64;

#[test]
fn exact_create_refusal_is_visible_before_the_same_failure_handoff_is_consumed() {
    use novarocks_attempt::error::TaskExecutionError;
    let start = start();
    let task = start.plan.graph.root;
    let node_execution = *start.plan.headers.first_key_value().unwrap().0;
    for create_rejected_without_custody in [false, true] {
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let rejection = OperationResult::Verdict {
            outcome: OperationOutcome::InvalidStateOrRequest,
            detail: None,
            acknowledgement: None,
        };
        let failure = AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::OperationFailed {
            task: Some(task),
            create_rejected_without_custody,
            node_execution,
            operation_id: operation,
            kind: OperationKind::CreateTask,
            rejection,
        }));

        let message = AttemptToLogical {
            activation: start.activation.identity,
            action: AttemptActionId::new(NonZeroU64::MIN),
            body: AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(failure)),
        };
        let snapshot = with_statement(task, |writer| {
            record_create_rejection(Some(writer), &message);
            assert!(ConvergenceObservation::prepare(&message).is_none());
        });
        assert_eq!(snapshot.nodes, create_rejected_without_custody.then_some(0));
        assert_eq!(
            snapshot.counters.physical_written_bytes,
            create_rejected_without_custody.then_some(0)
        );
    }
}

#[test]
fn absent_statement_writer_immediately_closes_the_counter_window() {
    let execution = start().activation.identity.execution();
    assert_eq!(counter_window(execution, None).now_or_never(), Some(()));
}

#[test]
fn failed_activation_closes_the_registered_graph_without_waiting_for_counters() {
    let task = start().plan.graph.root;
    let execution = task.query_execution_id();
    let snapshot = with_statement(task, |writer| {
        assert!(
            counter_window(execution, Some(writer.clone()))
                .now_or_never()
                .is_none()
        );
        close_unstarted(execution, writer);
        assert_eq!(
            counter_window(execution, Some(writer.clone())).now_or_never(),
            Some(())
        );
    });
    assert_eq!(snapshot.nodes, Some(0));
    assert_eq!(snapshot.counters.physical_written_bytes, Some(0));
}

#[test]
fn only_committed_convergence_closes_local_observation_and_keeps_the_original_selection() {
    let start = start();
    let activation = start.activation.identity;
    let task = start.plan.graph.root;
    let node = *start.plan.headers.first_key_value().unwrap().0;
    let observation = OriginalAttemptObservation::new(activation, false, true);
    let selection = Arc::new(RuntimeFilterDiagnostic {
        complete: true,
        contributions: Vec::new(),
    });
    let message = AttemptToLogical {
        activation,
        action: AttemptActionId::new(NonZeroU64::MIN),
        body: AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: Some(Arc::new(AttemptConvergenceClosure::Evidence(vec![(
                node,
                AttemptNodeExecutionConvergence::NeverEstablished,
            )]))),
            lifecycle_runtime_filters: Some(selection.clone()),
        },
    };
    let snapshot = with_statement(task, |writer| {
        let prepared = ConvergenceObservation::prepare(&message).unwrap();
        let mut window = Box::pin(counter_window(activation.execution(), Some(writer.clone())));
        assert!(window.as_mut().now_or_never().is_none());
        assert!(observation.lifecycle_selection().is_none());
        prepared.committed(Some(writer), &observation);
        assert_eq!(window.as_mut().now_or_never(), Some(()));
        assert!(Arc::ptr_eq(
            &selection,
            &observation.lifecycle_selection().unwrap()
        ));
    });
    assert_eq!(snapshot.nodes, Some(0));
}
