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

//! Observe cause, profile, protocol finish and physical exit on a real split source.

use super::{
    super::{SplitEvent, SplitFact},
    fixtures::{PUMP, Source, events},
};
use crate::{
    query_execution::split_assignment::SplitAssignmentSchedulerError,
    task_execution::error::TaskExecutionError,
};
use novarocks_attempt::{
    effect::EffectBody,
    failure::{AttemptFailure, HostFailureRef},
    input::{ExecutorFact, SplitDeliveryRef},
    port_projection::project_failure,
    publication::SplitDiagnosticObservation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_coordination_types::{AttemptActionId, AttemptFailureClass};
use novarocks_execution_types::failure::FailureProjection;
use std::{num::NonZeroU64, sync::atomic::Ordering, time::Duration};

fn connector_resource_fact() -> novarocks_execution_types::failure::FailureFact {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "fixture").failure_fact()
}

fn expect_fact(event: SplitEvent) -> SplitFact {
    match event {
        SplitEvent::Fact(fact) => *fact,
        SplitEvent::Unresolved(failure) => panic!("unresolved source close: {failure:?}"),
        _ => panic!("an enumeration failure cannot deliver splits"),
    }
}

#[tokio::test]
async fn unstarted_assignment_awaits_one_close_and_preserves_its_diagnostic() {
    let mut source = Source::new(true);
    assert!(!source.pump.has_started());
    let job = tokio::spawn(source.pump.clone().close_unstarted());
    source.wait_for_close().await;
    assert!(source.pump.has_started());
    assert!(!job.is_finished());
    assert!(matches!(
        source.pump.clone().close_unstarted().await,
        Err(TaskExecutionError::Schedule(_))
    ));
    source.release();
    let error = tokio::time::timeout(Duration::from_secs(2), job)
        .await
        .expect("connector close returned")
        .expect("close job joined")
        .unwrap_err();
    assert!(matches!(
        error,
        TaskExecutionError::SplitAssignment(SplitAssignmentSchedulerError::SourceClose { .. })
    ));
    let input = error.preparation_input();
    assert_eq!(input.fact(), connector_resource_fact());
    assert_eq!(
        input.detail().as_str(),
        "closing the connector split source failed"
    );
    assert_eq!(source.enumerations.load(Ordering::SeqCst), 0);
    source.finish().await;
}

#[tokio::test]
async fn enumeration_failure_reaches_the_writer_before_close_and_retains_its_identity() {
    for fail_close in [false, true] {
        let mut source = Source::new(fail_close);
        assert_eq!(source.pump.reference(), PUMP);
        let key = NonZeroU64::new(101).unwrap();
        let (emit, mut events) = events();
        let job = tokio::spawn(source.pump.clone().run(AttemptActionId::new(key), emit));
        source.wait_for_close().await;
        let Some(SplitEvent::Fact(event)) =
            tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
        else {
            panic!("expected the original failure before the close returns");
        };
        let SplitFact {
            fact:
                ExecutorFact::PumpFailed {
                    pump: PUMP,
                    failure: first,
                },
            cause: Some((reference, cause)),
        } = *event
        else {
            panic!("only the first failure registers the original cause");
        };
        assert_eq!(reference, HostFailureRef(key));
        assert!(matches!(&first, AttemptFailure::Host(host) if host.original == reference));
        assert!(matches!(
            cause,
            TaskExecutionError::SplitAssignment(
                SplitAssignmentSchedulerError::SourceEnumeration { .. }
            )
        ));
        let terminal = project_failure(&first, &mut |id| {
            (id == reference).then(|| cause.preparation_input())
        })
        .unwrap();
        assert_eq!(terminal.input().fact(), connector_resource_fact());
        assert_eq!(
            terminal.input().detail().as_str(),
            "enumerating the connector split source failed"
        );
        assert!(!terminal.error().message().contains("opaque connector text"));
        assert_eq!(terminal.class(), AttemptFailureClass::ResourceGovernance);
        assert_eq!(source.enumerations.load(Ordering::SeqCst), 1);
        assert!(events.is_empty());
        assert!(!job.is_finished());
        source.pump.request_stop();
        source
            .pump
            .apply_notice(&EffectBody::PumpUpdateAdmitted {
                pump: PUMP,
                delivery: SplitDeliveryRef(key),
                settlement: None,
            })
            .unwrap();
        source.release();
        tokio::time::timeout(Duration::from_secs(2), job)
            .await
            .unwrap()
            .unwrap();

        let profile = expect_fact(events.try_recv().unwrap());
        assert!(matches!(
            profile,
            SplitFact {
                fact: ExecutorFact::SplitProfile {
                    pump: PUMP,
                    observation: SplitDiagnosticObservation::Failed
                },
                cause: None,
            }
        ));
        let finished = expect_fact(events.try_recv().unwrap());
        assert!(matches!(finished, SplitFact {
            fact: ExecutorFact::PumpFinished { pump: PUMP, result: Err(failure) },
            cause: None,
        } if failure == first));
        assert!(events.is_empty());
        assert_eq!(source.enumerations.load(Ordering::SeqCst), 1);
        source.finish().await;
    }
}

#[tokio::test]
async fn a_runner_stopped_before_its_first_turn_closes_and_publishes_the_profile() {
    let mut source = Source::new(false);
    source.pump.request_stop();
    let (emit, mut events) = events();
    let job = tokio::spawn(
        source
            .pump
            .clone()
            .run(AttemptActionId::new(NonZeroU64::MIN), emit),
    );
    source.wait_for_close().await;
    assert!(!job.is_finished());
    assert!(events.is_empty());
    source.release();
    tokio::time::timeout(Duration::from_secs(2), job)
        .await
        .unwrap()
        .unwrap();
    let profile = expect_fact(events.try_recv().unwrap());
    assert!(matches!(
        profile,
        SplitFact {
            fact: ExecutorFact::SplitProfile {
                pump: PUMP,
                observation: SplitDiagnosticObservation::Available(PUMP)
            },
            cause: None,
        }
    ));
    let finished = expect_fact(events.try_recv().unwrap());
    assert!(matches!(
        finished,
        SplitFact {
            fact: ExecutorFact::PumpFinished {
                pump: PUMP,
                result: Ok(())
            },
            cause: None,
        }
    ));
    assert!(events.is_empty());
    assert_eq!(source.enumerations.load(Ordering::SeqCst), 0);
    source.finish().await;
}
