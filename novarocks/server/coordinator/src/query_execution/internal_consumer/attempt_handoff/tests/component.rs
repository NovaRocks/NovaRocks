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

// Included as a child of attempt_handoff; all product payloads stay concrete.
use novarocks_coordination::diagnostics::TaskResultTransport;
use novarocks_coordinator_rpc::reads::{
    FinalNodeExecutionInfoRead, FinalReadError, FinalTaskInfoRead,
};
use novarocks_execution_types::OperationOutcome;

struct UnavailableFinalInfo;
impl TaskResultTransport for UnavailableFinalInfo {
    fn final_node_execution_info(
        &self,
        _: novarocks_execution_types::NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, FinalReadError>> {
        panic!("this task-only fixture has no runtime filter contribution")
    }

    fn final_task_info(
        &self,
        _: novarocks_execution_types::FinalTaskInfoKey,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, FinalReadError>> {
        Box::pin(async { Ok(FinalTaskInfoRead::Unavailable(OperationOutcome::Gone)) })
    }
}

mod actual_fixture;

#[tokio::test(flavor = "current_thread")]
async fn actual_staged_bundle_waits_for_drive_then_claims_once_and_reaches_real_ready() {
    actual_fixture::staged_original_bundle().await;
}

#[tokio::test(flavor = "current_thread")]
async fn original_claim_keeps_storage_through_read_and_refuses_another_reservation() {
    actual_fixture::claimed_original_bundle().await;
}

// Child tests reuse this original private fixture instead of cloning a driver.
mod profile;
