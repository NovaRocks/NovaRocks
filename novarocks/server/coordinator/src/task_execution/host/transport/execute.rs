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

//! Record the local submission before waiting for any Worker response.
use super::settlement::AcceptedReceipts;
use crate::rpc::task_transport::wire::EncodedMethodRequest;
#[cfg(any(test, novarocks_dev_controls))]
use crate::rpc::transport::Client;
use crate::task_execution::{
    host::failure_lifecycle::LifecycleStarts, operation::OperationDispatchResult,
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_coordinator_rpc::apply::ReadyApply;
pub(crate) async fn send_operations_in(
    #[cfg(any(test, novarocks_dev_controls))] client: &Client,
    request: EncodedMethodRequest,
    expires_at: tokio::time::Instant,
    receipts: &mut AcceptedReceipts,
    clock: &dyn MonotonicClock,
    lifecycle: Option<&LifecycleStarts>,
    selected: ReadyApply,
) -> Result<(), OperationDispatchResult> {
    #[cfg(novarocks_dev_controls)]
    let cleanup_probe = client
        .control_rpc()
        .and_then(|control| control.subscription_scope())
        .and_then(|scope| match &request {
            EncodedMethodRequest::Control(batch) => Some((
                scope,
                batch
                    .operations
                    .iter()
                    .map(|operation| operation.envelope.as_ref().map(|e| e.max_wait_millis))
                    .collect::<Vec<_>>(),
            )),
            EncodedMethodRequest::Ordinary(_) => None,
        });

    let reply = selected
        .submit(request, receipts.len(), expires_at, || {
            #[cfg(test)]
            client.observe_apply(crate::rpc::transport::ApplyEvent::Submitted);
            receipts.report_submission(clock);
            if let Some(starts) = lifecycle {
                receipts.record_lifecycle_starts(starts);
            }
            #[cfg(novarocks_dev_controls)]
            if let Some((scope, waits)) = &cleanup_probe
                && scope.is_active()
            {
                receipts.record_cleanup_submissions(waits);
            }
        })
        .await?;
    receipts.response(
        reply,
        #[cfg(novarocks_dev_controls)]
        client.control_rpc(),
    );
    Ok(())
}
