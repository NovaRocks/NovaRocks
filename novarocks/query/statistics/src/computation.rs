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

use crate::decoded::{ReadyStatisticsComputation, StatisticsComputationOutput};
use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_query::{
    api::{QueryExecutionError, ReservedExecutionIdentity},
    internal_consumer::domain_cpu::DomainCpuCustody,
    logical_execution::{InitialComputationReservation, PreparedLogicalComputation},
    statement_computation::{
        DecodedConsumerRuntime, StatementComputationAssembly, StatementComputationOutput,
    },
};
use std::sync::Arc;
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

impl StatementComputationAssembly
    for crate::collection::preparation::PreparedStatisticsComputationAssembly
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
