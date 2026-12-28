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

pub mod domain_cpu;
pub mod domain_state;

use crate::{
    api::QueryExecutionError,
    cancellation::{QueryCancellationReason, QueryCancellationView},
    internal_result_cpu::InternalResultValue,
};
use domain_cpu::{DomainOutput, domain_error};
use novarocks_coordination::delivery::{
    ComputationReadySource, InternalResultDelivery, InternalResultStream,
};
use novarocks_execution_types::root_result::RootResultEnd;

/// One product's protocol barrier and its original receiving slot. Only the
/// coordinating actor can accept the receipt as computation readiness.
pub trait Completion<T>: Send {
    fn wait(
        &mut self,
        stream: &mut InternalResultStream,
        cancellation: &QueryCancellationView,
    ) -> impl Future<Output = Result<(), QueryExecutionError>> + Send;
    fn stage(
        self,
        end: RootResultEnd,
        output: InternalResultValue<T>,
    ) -> Result<(), QueryExecutionError>;

    #[cfg(any(test, feature = "test-support"))]
    fn body_applied(&self) {}
    #[cfg(any(test, feature = "test-support"))]
    fn end_consumed(&self, _end: RootResultEnd) {}
    #[cfg(any(test, feature = "test-support"))]
    fn before_finish(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

impl<T: Send + 'static> DomainOutput<T> {
    /// Borrow the Ready source until the product has taken the complete output.
    /// On error the caller still owns it and reports failure before joining.
    pub async fn consume(
        &self,
        stream: &mut InternalResultStream,
        source: &mut Option<ComputationReadySource>,
        cancellation: &QueryCancellationView,
        mut completion: impl Completion<T>,
    ) -> Result<(), QueryExecutionError> {
        let original = source.as_ref().expect("original Ready source");
        let (activation, root) = (original.activation(), original.root());
        let delivery = loop {
            match stream.next().await? {
                Some(InternalResultDelivery::Segment(delivery)) => {
                    let (reply, consumed) = delivery.into_parts();
                    if let Err(error) = self.apply_body(reply).await {
                        consumed.fail(error.clone());
                        return Err(error);
                    }
                    consumed.complete();
                    #[cfg(any(test, feature = "test-support"))]
                    completion.body_applied();
                }
                Some(InternalResultDelivery::End(delivery)) => {
                    if delivery.activation() != activation {
                        let error = domain_error("internal End has a foreign activation");
                        delivery.fail(error.clone());
                        return Err(error);
                    }
                    if let Err(error) = self.finish_eof(delivery.end()).await {
                        delivery.fail(error.clone());
                        return Err(error);
                    }
                    break delivery;
                }
                None => return Err(domain_error("internal computation did not receive End")),
            }
        };
        let end = delivery.end();
        // Release the relay first. Later Task summaries can require this ACK.
        let decoded = delivery.complete().await?;
        #[cfg(any(test, feature = "test-support"))]
        completion.end_consumed(end);
        completion.wait(stream, cancellation).await?;
        #[cfg(any(test, feature = "test-support"))]
        completion.before_finish().await;
        self.finish().await?;
        completion.wait(stream, cancellation).await?;
        if let Some(reason) = cancellation.reason() {
            return Err(cancelled(reason));
        }
        completion.stage(end, self.take_output()?)?;
        self.finish_computation_after_handoff()?;
        let token = source
            .take()
            .expect("original Ready source")
            .accept(decoded)
            .await?;
        debug_assert!(
            token.activation() == activation && token.root() == root && token.end() == end
        );
        Ok(())
    }
}
pub fn cancelled(reason: QueryCancellationReason) -> QueryExecutionError {
    if matches!(reason, QueryCancellationReason::ClusterMemory(_)) {
        return QueryExecutionError::from_execution(
            crate::session_outcome::cancellation_failure_input(reason),
        );
    }
    use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        match reason {
            QueryCancellationReason::DeadlineExceeded { .. }
            | QueryCancellationReason::PlanningTimeExceeded { .. }
            | QueryCancellationReason::CoordinatorDrainDeadlineExceeded { .. } => {
                QueryFailureReason::DeadlineExceeded
            }
            _ => QueryFailureReason::Cancelled,
        }
        .failure_fact(),
        SafeDetail::truncating("internal computation was cancelled"),
        ExecutionFailureSite::Coordinator,
    ))
}

#[test]
fn cluster_memory_failure_survives_decoded_consumer_cancellation() {
    use crate::execution_error::ClusterMemoryFailure::*;
    for reason in [UserLimit(20), TotalLimit(17), Pressure] {
        let error = cancelled(QueryCancellationReason::ClusterMemory(reason));
        assert_eq!(
            error.execution_failure().unwrap().cluster_memory_failure(),
            Some(reason)
        );
    }
}
