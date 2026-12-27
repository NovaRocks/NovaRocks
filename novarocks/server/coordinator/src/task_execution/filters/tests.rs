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

//! Observe read settlement across stop and the separate, ordered admission of a frozen payload.

mod fixtures;

use novarocks_attempt::input::{DynamicFilterRead, ExecutorFact};
use novarocks_coordination_types::AttemptRequestToken;
use std::num::NonZeroU64;

use super::*;
use fixtures::{ADMIT, Fixture, PAYLOAD, PUMP, READ, REQUEST, exact};
use novarocks_attempt::failure::AttemptFailure;
use novarocks_rpc_transport::ingress::IngressRejection;

#[tokio::test]
async fn closing_feedback_preserves_the_original_read_result_and_fences_later_reads() {
    for (status, transient) in [
        (None, false),
        (
            Some(IngressRejection::BodyLimit.status("wire refusal")),
            false,
        ),
        (
            Some(tonic::Status::resource_exhausted("wire refusal")),
            false,
        ),
        (Some(tonic::Status::unavailable("wire loss")), true),
    ] {
        let f = Fixture::new().await;
        assert_eq!(f.filters.reference(), PUMP);
        let expected = status
            .as_ref()
            .map_or("task wire test peer rejects FetchTaskDynamicFilters", |s| {
                s.message()
            })
            .to_owned();
        if let Some(status) = status {
            f.peer.reject_filter_read(status);
        }
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let FilterResult {
            fact,
            cause,
            answers,
        } = {
            let read = f
                .filters
                .read(READ, REQUEST, f.task, operation, None, PAYLOAD);
            tokio::pin!(read);
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert!(f.waiting());
            f.filters.close();
            assert!(!f.waiting());
            read.await
        };
        assert!(answers.is_empty());
        let ExecutorFact::DynamicFiltersRead {
            request,
            task,
            result,
        } = fact
        else {
            panic!("missing dynamic filter read");
        };
        assert_eq!((request, task), (REQUEST, f.task));
        let reference = HostFailureRef(NonZeroU64::new(READ.get()).unwrap());
        if transient {
            assert!(matches!(result, DynamicFilterRead::Unavailable(id) if id == reference));
            assert!(cause.is_none());
        } else {
            assert!(
                matches!(result, DynamicFilterRead::Refused(AttemptFailure::Host(host)) if host.original == reference)
            );
            assert!(
                matches!(cause, Some((id, TaskExecutionError::Schedule(detail)))
                if id == reference && detail.contains(&expected))
            );
        }
        let later = f
            .filters
            .read(READ, REQUEST, f.task, operation, None, PAYLOAD)
            .await;
        assert!(matches!(later.fact, ExecutorFact::DynamicFiltersRead {
            request: REQUEST, task, result: DynamicFilterRead::Unavailable(id),
        } if task == f.task && id == reference));
        assert!(later.cause.is_none());
        assert_eq!(f.peer.filter_read_count(), 1);
        f.finish().await;
    }
}

#[tokio::test]
async fn admission_only_consumes_the_read_selected_by_the_core() {
    let f = Fixture::new().await;
    let version = DomainVersion::new(2).unwrap();
    assert!(matches!(
        f.provide(0, vec![]).fact,
        ExecutorFact::DynamicFiltersRead {
            result: DynamicFilterRead::Empty,
            ..
        }
    ));
    assert!(matches!(
        f.provide(2, vec![]).fact,
        ExecutorFact::DynamicFiltersRead {
            result: DynamicFilterRead::Empty,
            ..
        }
    ));
    let read = f.provide(2, vec![exact()]);
    assert!(matches!(read.fact, ExecutorFact::DynamicFiltersRead {
        result: DynamicFilterRead::Available { version: actual, feedback: PAYLOAD }, ..
    } if actual == version));
    assert!(f.waiting());
    let wrong = f.filters.admit(ADMIT, REQUEST, f.task, version, PUMP, &[]);
    assert!(matches!(
        wrong.fact,
        ExecutorFact::DynamicFilterFeedbackAdmitted { result: Err(_), .. }
    ));
    assert!(f.waiting());
    let admitted = f
        .filters
        .admit(ADMIT, REQUEST, f.task, version, PAYLOAD, &[]);
    assert!(
        matches!(admitted.fact, ExecutorFact::DynamicFilterFeedbackAdmitted {
        request: REQUEST, task, result: Ok(()),
    } if task == f.task)
    );
    assert!(admitted.cause.is_none());
    assert!(!f.waiting());
    assert!(!f.filters.has_pending_read());
    f.finish().await;
}

#[tokio::test]
async fn malformed_domain_fails_admission_and_preserves_an_earlier_winner() {
    for valid_first in [false, true] {
        let f = Fixture::new().await;
        let mut payloads = vec![vec![0xff]];
        if valid_first {
            payloads.insert(0, exact());
        }
        let read = f.provide(2, payloads);
        assert!(matches!(
            read.fact,
            ExecutorFact::DynamicFiltersRead {
                result: DynamicFilterRead::Available {
                    feedback: PAYLOAD,
                    ..
                },
                ..
            }
        ));
        assert!(f.waiting());
        let failure = f.filters.admit(
            ADMIT,
            REQUEST,
            f.task,
            DomainVersion::new(2).unwrap(),
            PAYLOAD,
            &[],
        );
        let reference = HostFailureRef(NonZeroU64::new(ADMIT.get()).unwrap());
        assert!(
            matches!(failure.fact, ExecutorFact::DynamicFilterFeedbackAdmitted {
            request: REQUEST, task, result: Err(AttemptFailure::Host(host)),
        } if task == f.task && host.original == reference)
        );
        assert!(
            matches!(failure.cause, Some((id, TaskExecutionError::Schedule(detail)))
            if id == reference && detail.contains("channel 7 is not admissible"))
        );
        assert_eq!(f.waiting(), !valid_first);
        f.finish().await;
    }
}

#[tokio::test]
async fn reversed_reads_are_retained_by_original_request_and_close_discards_unused_payloads() {
    let f = Fixture::new().await;
    let other = TaskIdentity::new(
        f.task.query_execution_id(),
        f.task.stage_id(),
        novarocks_execution_types::TaskId::new(2).unwrap(),
        f.task.worker_process_id(),
    );
    let request = AttemptRequestToken::new(NonZeroU64::new(2).unwrap());
    let version = DomainVersion::FIRST;
    f.provide_for(other, request, 1, vec![exact()]);
    f.provide(1, vec![exact()]);
    assert_eq!(f.filters.pending_reads(), 2);
    let wrong = f
        .filters
        .admit(ADMIT, request, f.task, version, PAYLOAD, &[]);
    assert!(wrong.cause.is_some());
    assert!(
        f.filters
            .admit(ADMIT, REQUEST, f.task, version, PAYLOAD, &[])
            .cause
            .is_none()
    );
    assert_eq!(f.filters.pending_reads(), 1);
    f.filters.close();
    assert!(!f.filters.has_pending_read());
    f.provide_for(other, request, 1, vec![exact()]);
    assert!(!f.filters.has_pending_read());
    f.finish().await;
}

#[tokio::test]
async fn an_entry_ahead_of_the_response_is_refused_before_admission() {
    let f = Fixture::new().await;
    let read = f.provide(1, vec![exact(), exact()]);
    assert!(matches!(
        read.fact,
        ExecutorFact::DynamicFiltersRead {
            result: DynamicFilterRead::Refused(_),
            ..
        }
    ));
    assert!(f.waiting());
    assert!(!f.filters.has_pending_read());
    f.finish().await;
}
