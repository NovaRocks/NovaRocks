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

use super::*;
use crate::query_execution::{
    compiler::PreparedDmlWriteAssembly,
    internal_consumer::{
        decoded::{
            DecodedConsumerRuntime, ReadyStatisticsComputation, StatisticsComputationOutput,
        },
        write::{ReadyWriteComputation, WriteComputationOutput},
    },
    logical_execution::{InitialComputationReservation, PreparedLogicalComputation},
};
pub(crate) use novarocks_query::statement_computation::*;

use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_query::api::ReservedExecutionIdentity;
use novarocks_query::internal_consumer::domain_cpu::DomainCpuCustody;
impl StatementComputationOutput for WriteComputationOutput {
    type Ready = ReadyWriteComputation;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        self.cpu_custody()
    }
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        self.take_ready(token)
    }
}

impl StatementComputationOutput for StatisticsComputationOutput {
    type Ready = ReadyStatisticsComputation;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        StatisticsComputationOutput::cpu_custody(self)
    }
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        StatisticsComputationOutput::take_ready(self, token)
    }
}

impl StatementComputationAssembly for PreparedDmlWriteAssembly {
    type Output = WriteComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        self.prepare_computation(initial, runtime)
    }
}

impl StatementComputationAssembly
    for crate::query_execution::statistics::preparation::PreparedStatisticsComputationAssembly
{
    type Output = StatisticsComputationOutput;
    fn prepare(
        self,
        initial: InitialComputationReservation,
        runtime: DecodedConsumerRuntime,
    ) -> Result<
        (
            PreparedLogicalComputation,
            ReservedExecutionIdentity,
            Self::Output,
        ),
        QueryExecutionError,
    > {
        self.prepare_computation(initial, runtime)
    }
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn count_refusal_occupied_repeat_and_panic_preserve_actual_rpc_observers() {
    novarocks_query::statement_computation::tests::count_handoff_tests::verify_count_handoff(
        crate::query::write_action::tests::residual_without_session,
    )
    .await;
}
