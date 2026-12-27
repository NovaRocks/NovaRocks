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

use crate::delivery::{ResultRowCarrier, ResultSchema};
use crate::{PlanScanIdentity, PlanSeal};
use novarocks_coordination_types::ExecutionEffect;
use novarocks_logical_execution::start::LogicalFinishBoundary;

/// Immutable facts from the same completed plan as the preparation seed.
/// The statement retains the operator templates and access rights.
pub trait ExecutionPlanFacts: Send + Sync {
    fn plan_identity(&self) -> PlanSeal;
    fn scan_identities(&self) -> &[PlanScanIdentity];
    fn row_carrier(&self) -> Result<ResultRowCarrier, String>;
    fn result_schema(&self) -> Option<ResultSchema>;
    fn effect(&self) -> ExecutionEffect;
    fn finish_boundary(&self) -> LogicalFinishBoundary;
}
