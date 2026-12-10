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

//! Serial Internal domain state moved between application consumers and finite CPU jobs.

use std::sync::Arc;

use crate::query_execution::{
    statistics::{StatisticsArtifactList, StatisticsRootResultDecoder},
    write_result::RootWriteResultDecoder,
};
use novarocks_execution_types::root_result::RootResultEnd;
use novarocks_query::api::{RetainedRootReply, RootReplyView};
use novarocks_result_types::{DeleteVerificationCounts, RootContractError};

/// The actual Internal domain retains typed sources through its CPU result.
/// Legacy diagnostic-only domains keep their original projection separately.
#[derive(Debug)]
pub(crate) enum InternalDomainFailure {
    Diagnostic(String),
    Source(novarocks_failure_types::SharedFailureCause),
}
impl From<String> for InternalDomainFailure {
    fn from(message: String) -> Self {
        Self::Diagnostic(message)
    }
}
impl From<&str> for InternalDomainFailure {
    fn from(message: &str) -> Self {
        Self::Diagnostic(message.to_owned())
    }
}
impl From<novarocks_spi::connector::ConnectorError> for InternalDomainFailure {
    fn from(source: novarocks_spi::connector::ConnectorError) -> Self {
        Self::Source(novarocks_failure_types::SharedFailureCause::new(source))
    }
}
impl From<crate::query_execution::write_result::RootWriteDecodeFailure> for InternalDomainFailure {
    fn from(error: crate::query_execution::write_result::RootWriteDecodeFailure) -> Self {
        let (message, source) = error.into_parts();
        match source {
            Some(source) => Self::Source(source),
            None => Self::Diagnostic(message),
        }
    }
}
impl From<crate::query_execution::statistics::StatisticsDecodeFailure> for InternalDomainFailure {
    fn from(error: crate::query_execution::statistics::StatisticsDecodeFailure) -> Self {
        use crate::query_execution::statistics::StatisticsDecodeFailure;
        use novarocks_failure_types::SharedFailureCause;
        use novarocks_native_adapter::root_record_assembly::RootRecordFramingError;
        match error {
            StatisticsDecodeFailure::Connector(source) => Self::from(source),
            StatisticsDecodeFailure::Record(source)
            | StatisticsDecodeFailure::Framing(RootRecordFramingError::Statistics(source)) => {
                Self::Source(SharedFailureCause::new(source))
            }
            StatisticsDecodeFailure::Framing(source) => {
                Self::Source(SharedFailureCause::new(source))
            }
            StatisticsDecodeFailure::Contract(detail) => Self::Diagnostic(detail),
        }
    }
}

impl InternalDomainFailure {
    pub(crate) fn execution_input(
        &self,
    ) -> Option<novarocks_query::execution_error::ExecutionFailureInput> {
        use novarocks_failure_types::FailureProjection;
        let Self::Source(source) = self else {
            return None;
        };
        Some(
            novarocks_query::execution_error::ExecutionFailureInput::new(
                source.failure_fact(),
                novarocks_execution_types::SafeDetail::truncating(
                    "statement execution failed in its coordinator",
                ),
                novarocks_query::execution_error::ExecutionFailureSite::Coordinator,
            ),
        )
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "Cold per-consumer state already has one Collecting box created after the original Internal capacity check; boxing a variant would add another allocation."
)]
pub(crate) enum InternalDomainState {
    Statistics(StatisticsRootResultDecoder),
    DeleteVerification(Option<DeleteVerificationCounts>),
    WriteComputation {
        decoder: RootWriteResultDecoder,
        decode: crate::query_execution::write_session::WriteComputationDecode,
    },
}

pub(crate) enum InternalDomainCompletion {
    Statistics(StatisticsRootResultDecoder),
    DeleteVerification(DeleteVerificationCounts),
    WriteDecoded(crate::query_execution::write_session::SessionDecodedWriteSegment),
}

pub(crate) struct InternalDomainEof {
    completion: InternalDomainCompletion,
    #[cfg(test)]
    end: RootResultEnd,
}

pub(crate) enum InternalDomainSlot {
    // Only a closed worker completion marker. Provider facts/capabilities stay
    // in its original packet, never disguised as a result domain payload.
    ProviderCreatorFinished,
    Collecting {
        state: Box<InternalDomainState>,
        #[cfg(test)]
        receipt: Option<u64>,
    },
    Eof(Box<InternalDomainEof>),
    StatisticsFinished(StatisticsArtifactList),
    WriteAccepted(crate::query_execution::write_session::AcceptedWriteSegment),
}
impl InternalDomainSlot {
    #[cfg(test)]
    pub(crate) fn receipt(&self) -> Option<u64> {
        match self {
            Self::Collecting { receipt, .. } => *receipt,
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn end(&self) -> Option<RootResultEnd> {
        match self {
            Self::Eof(eof) => Some(eof.end),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn statistics_finished(&self) -> bool {
        matches!(self, Self::StatisticsFinished(_))
    }
    pub(crate) fn apply_body(
        self,
        reply: Arc<RetainedRootReply>,
    ) -> Result<Self, InternalDomainFailure> {
        let Self::Collecting { mut state, .. } = self else {
            return Err("internal domain received data after EOF".into());
        };
        let RootReplyView::Data {
            #[cfg(any(test, novarocks_dev_controls))]
            sequence,
            body,
            ..
        } = reply.outcome()
        else {
            return Err("internal domain data owner has no data".into());
        };
        let result = match &mut *state {
            InternalDomainState::Statistics(decoder) => decoder
                .apply_relay_body(body)
                .map_err(InternalDomainFailure::from),
            InternalDomainState::DeleteVerification(receipt) => {
                if receipt.is_some() {
                    return Err("delete verification root delivered a repeated receipt".into());
                }
                DeleteVerificationCounts::decode_receipt(body)
                    .map(|value| {
                        *receipt = Some(value);
                    })
                    .map_err(|source| {
                        InternalDomainFailure::Source(
                            novarocks_failure_types::SharedFailureCause::new(source),
                        )
                    })
            }
            InternalDomainState::WriteComputation { decoder, decode } => {
                #[cfg(novarocks_dev_controls)]
                decode.observe_segment(decoder, sequence.get(), body.len());
                decode
                    .apply_body(decoder, body)
                    .map_err(InternalDomainFailure::from)
            }
        };
        // Receipt contains no body alias. Relinquish this job's original reply
        // before CPU completion, local consumption and the remote ACK.
        drop(reply);
        result?;
        Ok(Self::Collecting {
            state,
            #[cfg(test)]
            receipt: Some(sequence.get() - 1),
        })
    }
    pub(crate) fn finish_eof(self, end: RootResultEnd) -> Result<Self, InternalDomainFailure> {
        let Self::Collecting { state, .. } = self else {
            return Err("internal domain received duplicate EOF".into());
        };
        let completion = match *state {
            InternalDomainState::Statistics(mut decoder) => {
                decoder.check_relay_end(end.output_rows)?;
                decoder.observe_root_eof()?;
                InternalDomainCompletion::Statistics(decoder)
            }
            InternalDomainState::DeleteVerification(receipt) => {
                let receipt = receipt.filter(|_| end.output_rows == 1).ok_or_else(|| {
                    InternalDomainFailure::Source(novarocks_failure_types::SharedFailureCause::new(
                        RootContractError::InvalidPayload,
                    ))
                })?;
                InternalDomainCompletion::DeleteVerification(receipt)
            }
            InternalDomainState::WriteComputation {
                mut decoder,
                decode,
            } => {
                decoder.check_relay_end(end.output_rows)?;
                decoder.observe_root_eof()?;
                let prepared = decode.complete_root(decoder.finish()?)?;
                InternalDomainCompletion::WriteDecoded(prepared)
            }
        };
        Ok(Self::Eof(Box::new(InternalDomainEof {
            completion,
            #[cfg(test)]
            end,
        })))
    }
    pub(crate) fn finish_statistics(self) -> Result<Self, InternalDomainFailure> {
        let Self::Eof(eof) = self else {
            return Err("statistics finalization requires its checked EOF".into());
        };
        let InternalDomainEof {
            completion: InternalDomainCompletion::Statistics(mut decoder),
            ..
        } = *eof
        else {
            return Err("statistics finalization requires its checked EOF".into());
        };
        decoder.observe_execution_success()?;
        Ok(Self::StatisticsFinished(decoder.finish()?))
    }
    pub(crate) fn accept_write(
        self,
        receiving: crate::query_execution::write_session::WriteReceivingPort,
    ) -> Result<Self, InternalDomainFailure> {
        let Self::Eof(eof) = self else {
            return Err("write receiving requires its original checked End".into());
        };
        let InternalDomainEof {
            completion: InternalDomainCompletion::WriteDecoded(segment),
            ..
        } = *eof
        else {
            return Err("write receiving requires its original checked End".into());
        };
        Ok(Self::WriteAccepted(receiving.accept(segment)?))
    }
    pub(crate) fn into_accepted_write(
        self,
    ) -> Result<crate::query_execution::write_session::AcceptedWriteSegment, String> {
        match self {
            Self::WriteAccepted(accepted) => Ok(accepted),
            _ => Err("write domain has no original accepted segment".into()),
        }
    }
    pub(crate) fn into_statistics(self) -> Result<StatisticsArtifactList, String> {
        match self {
            Self::StatisticsFinished(artifacts) => Ok(artifacts),
            _ => Err("statistics lost its CPU-validated artifact membership".into()),
        }
    }

    pub(crate) fn into_delete_verification(self) -> Result<DeleteVerificationCounts, String> {
        if let Self::Eof(eof) = self
            && let InternalDomainCompletion::DeleteVerification(receipt) = eof.completion
        {
            return Ok(receipt);
        }
        Err("delete verification has no checked root receipt".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_execution::internal_result_cpu::{
        InternalResultCpuOwner, InternalResultValue, admitted_internal_fixture,
    };
    use crate::rpc::data_runtime::CoordinatorDataRuntime;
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
        let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let cancellation = QueryCancellationSource::new();
        let end = RootResultEnd {
            sequence: NonZeroU64::new(1).unwrap(),
            output_rows: 0,
        };
        let input =
            InternalResultValue::try_produce(binding.scope(), binding.window_alias(), |_| {
                Ok(InternalDomainSlot::Collecting {
                    state: Box::new(InternalDomainState::Statistics(
                        StatisticsRootResultDecoder::for_test_with_capacity([], &binding),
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
        assert!(!checked_eof.value().statistics_finished());
        assert!(checked_eof.value().receipt().is_none());
        let mut finalization = owner.runtime().submit(
            checked_eof.track_actual_exit(&binding).unwrap(),
            cancellation.view(),
            &runtime,
            Arc::new(TestIntakeWake::default()),
            |slot, _| slot.finish_statistics(),
        );
        let finished = claim(&mut finalization).await.unwrap();
        binding.wait_result_activities_exited();
        assert!(finished.value().statistics_finished());
        drop(binding);
        root.owner.complete();
        root.business.release();
        assert_eq!(capacity.snapshot().held_positions, [0, 0, 1, 0]);
        let artifacts = finished.hand_off(|slot, _| slot.into_statistics()).unwrap();
        assert!(artifacts.is_empty());
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bad_domain_body_never_produces_an_ack_receipt() {
        use novarocks_cluster_types::WorkerProcessId;
        use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
        use novarocks_execution_types::{
            identity::TaskIdentity,
            root_result::{RootReadOutcome, RootResultData, RootResultReply},
        };
        use novarocks_result_types::{InternalResultDomain, RootOutputKind, RootProfileId};
        let (_control, root, binding, capacity) = admitted_internal_fixture();
        let mut owner = InternalResultCpuOwner::try_new_for_test().unwrap();
        let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let cancellation = QueryCancellationSource::new();
        let kind = RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1);
        let reply = RetainedRootReply::try_new(
            novarocks_execution_types::root_result::RootReadResponse::Reply(RootResultReply {
                root_task: TaskIdentity::new(
                    QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
                    StageId::new(1).unwrap(),
                    TaskId::new(1).unwrap(),
                    WorkerProcessId::new_v7(),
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
                    state: Box::new(InternalDomainState::Statistics(
                        StatisticsRootResultDecoder::for_test_with_capacity([], &binding),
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
        root.owner.complete();
        root.business.release();
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}
