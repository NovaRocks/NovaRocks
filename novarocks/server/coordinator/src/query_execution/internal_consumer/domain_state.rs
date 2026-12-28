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

pub(crate) use novarocks_query::internal_consumer::domain_state::*;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_execution::internal_result_cpu::{
        InternalResultCpuOwner, InternalResultValue, admitted_internal_fixture,
    };
    use crate::query_execution::statistics::StatisticsRootResultDecoder;
    use novarocks_coordination::delivery::RetainedRootReply;
    use novarocks_execution_types::root_result::RootResultEnd;

    use crate::wake::TestIntakeWake;
    use novarocks_query::cancellation::QueryCancellationSource;
    use std::{
        num::NonZeroU64,
        sync::Arc,
        time::{Duration, Instant},
    };

    async fn claim(
        job: &mut crate::query_execution::internal_result_cpu::InternalResultCpuJob<
            Result<InternalDomainSlot, InternalDomainFailure>,
        >,
    ) -> Result<InternalResultValue<InternalDomainSlot>, InternalDomainFailure> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let result = std::future::poll_fn(|cx| job.poll_take(cx))
                .await
                .expect("real CPU completion")
                .try_transform(|slot, _| slot);
            // The result alone is not the stable original job's exit.
            // Retire its original packet only after the real forwarder
            // joins, before asserting complete capacity reclamation.
            job.join_closed()
                .await
                .expect("actual original CPU job exit");
            result
        })
        .await
        .expect("domain CPU watchdog")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn statistics_eof_and_all_success_finalization_are_distinct_cpu_receipts() {
        let (_control, root, binding, capacity) = admitted_internal_fixture();
        let mut owner = InternalResultCpuOwner::try_new_for_test().unwrap();
        let runtime = tokio::runtime::Handle::current();
        let cancellation = QueryCancellationSource::new();
        let end = RootResultEnd {
            sequence: NonZeroU64::new(1).unwrap(),
            output_rows: 0,
        };
        let input =
            InternalResultValue::try_produce(binding.scope(), binding.window_alias(), |_| {
                Ok(InternalDomainSlot::Collecting {
                    state: Box::new(StatisticsRootResultDecoder::for_test_with_capacity(
                        [],
                        &binding,
                    )),
                    receipt: None,
                })
            })
            .unwrap()
            .track_actual_exit(&binding)
            .unwrap();
        let mut eof = owner.runtime().submit(
            input,
            cancellation.view(),
            &runtime,
            Arc::new(TestIntakeWake::default()),
            move |slot, _| slot.finish_eof(end),
        );
        let checked_eof = claim(&mut eof).await.unwrap();
        binding.wait_result_activities_exited();
        assert_eq!(checked_eof.value().end(), Some(end));
        assert!(!checked_eof.value().finished());
        assert!(checked_eof.value().receipt().is_none());
        let mut finalization = owner.runtime().submit(
            checked_eof.track_actual_exit(&binding).unwrap(),
            cancellation.view(),
            &runtime,
            Arc::new(TestIntakeWake::default()),
            |slot, _| slot.finish(),
        );
        let finished = claim(&mut finalization).await.unwrap();
        binding.wait_result_activities_exited();
        assert!(finished.value().finished());
        drop(binding);
        root.statement.settle();

        assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
        let artifacts = finished
            .hand_off(|slot, _| {
                slot.into_output::<crate::query_execution::statistics::StatisticsArtifactList>()
            })
            .unwrap();
        assert!(artifacts.is_empty());
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bad_domain_body_never_produces_an_ack_receipt() {
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
        use novarocks_execution_types::{
            identity::TaskIdentity,
            root_result::{RootReadOutcome, RootResultData, RootResultReply},
        };
        use novarocks_result_types::{InternalResultDomain, RootOutputKind, RootProfileId};
        let (_control, root, binding, capacity) = admitted_internal_fixture();
        let mut owner = InternalResultCpuOwner::try_new_for_test().unwrap();
        let runtime = tokio::runtime::Handle::current();
        let cancellation = QueryCancellationSource::new();
        let kind = RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1);
        let reply = RetainedRootReply::try_new(
            novarocks_execution_types::root_result::RootReadResponse::Reply(RootResultReply {
                root_task: TaskIdentity::new(
                    QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
                    StageId::new(1).unwrap(),
                    TaskId::new(1).unwrap(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                profile: RootProfileId::V1,
                kind,
                accepted_consumed: 0,
                outcome: RootReadOutcome::Data(
                    RootResultData::try_new(
                        kind,
                        NonZeroU64::new(1).unwrap(),
                        bytes::Bytes::from_static(
                            b"invalid record prefix with enough bytes to fail validation",
                        ),
                        None,
                    )
                    .unwrap(),
                ),
            }),
            binding.window_alias(),
            1024,
        )
        .unwrap();
        let input =
            InternalResultValue::try_produce(binding.scope(), binding.window_alias(), |_| {
                Ok(InternalDomainSlot::Collecting {
                    state: Box::new(StatisticsRootResultDecoder::for_test_with_capacity(
                        [],
                        &binding,
                    )),
                    receipt: None,
                })
            })
            .unwrap()
            .transform(|slot, _| (slot, reply))
            .track_actual_exit(&binding)
            .unwrap();
        let mut job = owner.runtime().submit(
            input,
            cancellation.view(),
            &runtime,
            Arc::new(TestIntakeWake::default()),
            |(slot, reply), _| slot.apply_body(Arc::new(reply)),
        );
        assert!(claim(&mut job).await.is_err());
        binding.wait_result_activities_exited();
        drop(binding);
        root.statement.settle();

        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}
