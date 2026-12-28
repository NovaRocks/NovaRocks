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

//! Adapt the coordinator's backend connection and development probes to one Apply call.
#[cfg(any(test, feature = "test-support"))]
use crate::transport::ApplyEvent;
use crate::{
    apply::{ApplyReply, ReadyApply},
    wire::{self, EncodedMethodRequest},
};
use crate::{
    apply_send_owner::{ActiveSend, ApplySendPort},
    transport::{ChannelAcquisitionError, Client},
};
#[cfg(novarocks_dev_controls)]
use novarocks_coordination::intent::AckPayload;
use novarocks_coordination::{
    intent::OperationIntent,
    send::{
        PreparedSendBatch,
        job::{ApplyPort, PreparationFailure},
        settlement::AcceptedReceipts,
    },
};
use novarocks_coordination_types::{MonotonicClock, OperationDispatchResult};
use novarocks_rpc_codec::TransportBudget;
use std::sync::Arc;
use tokio::time::Instant;
#[derive(Clone)]
pub struct SendEnv {
    pub client: Client,
    pub apply: ApplySendPort,
    pub transport: TransportBudget,
    pub clock: Arc<dyn MonotonicClock>,
}

pub struct ReadyAction {
    call: ReadyApply,
    _active: Option<ActiveSend>,
}

pub fn channel_failure(error: ChannelAcquisitionError) -> PreparationFailure {
    tracing::warn!(%error, "Task operation channel acquisition failed before submission");
    PreparationFailure::Channel {
        rejected: error.apply_rejection().is_some(),
    }
}

impl ApplyPort for SendEnv {
    type Ready = ReadyAction;
    fn clock(&self) -> &dyn MonotonicClock {
        self.clock.as_ref()
    }
    fn materializing(&self) {
        #[cfg(any(test, feature = "test-support"))]
        self.client.observe_apply(ApplyEvent::Materialize);
    }
    async fn prepare(
        &self,
        batch: &PreparedSendBatch,
        deadline: Instant,
    ) -> Result<ReadyAction, PreparationFailure> {
        let apply = self.apply.clone();
        #[cfg(novarocks_dev_controls)]
        let apply = match batch.create().zip(self.client.control_rpc()) {
            Some(((identity, operation), control))
                if control.close_create_gate(identity, operation) =>
            {
                let (owner, closed) = crate::apply_send_owner::ApplySendOwner::new();
                drop(owner);
                closed
            }
            _ => apply,
        };
        let active = if batch.control {
            None
        } else {
            Some(
                apply
                    .enter()
                    .map_err(PreparationFailure::WorkloadAdmission)?,
            )
        };
        let client = &self.client;
        let call = client.ready_apply(wire::apply_method(batch.control), deadline);
        #[cfg(any(test, feature = "test-support"))]
        let call = {
            let mut call = Box::pin(call);
            std::future::poll_fn(move |cx| {
                let result = call.as_mut().poll(cx);
                if result.is_pending() {
                    client.observe_apply(ApplyEvent::Waiting);
                }
                result
            })
        };
        let call = call.await.map_err(channel_failure)?;
        #[cfg(any(test, feature = "test-support"))]
        client.observe_apply(ApplyEvent::Ready);
        Ok(ReadyAction {
            call,
            _active: active,
        })
    }
    async fn submit(
        &self,
        ready: ReadyAction,
        intents: &[OperationIntent],
        remaining: impl Fn() -> Instant + Sync + Send,
        receipts: &mut AcceptedReceipts<'_>,
    ) -> Result<(), OperationDispatchResult> {
        #[cfg(any(test, feature = "test-support"))]
        self.client.observe_apply(ApplyEvent::Encode);
        let request = match wire::encode_apply_batch(intents, self.transport) {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(%error, "Original Apply batch encoding failed");
                receipts.uniform(OperationDispatchResult::NonWorkerRejected);
                return Ok(());
            }
        };
        let deadline = remaining();
        let now = Instant::now();
        if now >= deadline {
            receipts.uniform(OperationDispatchResult::DefinitelyUnsent);
            return Ok(());
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = self.client.control_rpc()
            && let wire::EncodedMethodRequest::Ordinary(batch) = &request.request
        {
            let bytes = prost::Message::encoded_len(batch);
            for intent in intents {
                observer.split_request(intent, bytes);
            }
        }

        send_operations_in(
            #[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
            &self.client,
            request.request,
            deadline.min(now + request.deadline),
            receipts,
            self.clock.as_ref(),
            ready.call,
        )
        .await
    }
}

fn response(
    receipts: &mut AcceptedReceipts<'_>,
    response: ApplyReply,
    #[cfg(novarocks_dev_controls)] probe: Option<&crate::control_rpc::ControlRpc>,
) {
    let sent = receipts.pending();
    for projection in response
        .project(sent)
        .into_iter()
        .map(wire::project_receipt)
    {
        if let Some(detail) = projection.unreadable_ack.as_ref() {
            tracing::warn!(detail=%detail,"task operation acknowledgement is unreadable");
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(probe) = probe
            && !projection.reply_contract_violation
            && projection.acknowledgement.is_applied()
            && let AckPayload::Update(receipt) = projection.acknowledgement.payload()
        {
            probe.observe_exchange_open(receipt, projection.acknowledgement.operation_id());
        }
        receipts.next(
            projection.acknowledgement,
            projection.reply_contract_violation,
        );
    }
}
async fn send_operations_in(
    #[cfg(any(test, feature = "test-support", novarocks_dev_controls))] client: &Client,
    request: EncodedMethodRequest,
    expires_at: tokio::time::Instant,
    receipts: &mut AcceptedReceipts<'_>,
    clock: &dyn MonotonicClock,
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
            #[cfg(any(test, feature = "test-support"))]
            client.observe_apply(crate::transport::ApplyEvent::Submitted);
            receipts.report_submission(clock);
            #[cfg(novarocks_dev_controls)]
            if let Some((scope, waits)) = &cleanup_probe
                && scope.is_active()
            {
                receipts.record_cleanup_submissions(waits);
            }
        })
        .await?;
    response(
        receipts,
        reply,
        #[cfg(novarocks_dev_controls)]
        client.control_rpc(),
    );
    Ok(())
}
