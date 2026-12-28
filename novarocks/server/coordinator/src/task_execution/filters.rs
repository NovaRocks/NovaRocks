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

//! Loopback coverage for a query-bound feedback reader.
use novarocks_attempt::{failure::HostFailureRef, start::PayloadRef};
use novarocks_coordination::error::TaskExecutionError;
use novarocks_coordination::filters;
use novarocks_coordinator_rpc::task_result_transport::RpcTaskResultTransport;
use novarocks_execution_types::{DomainVersion, TaskIdentity};
use novarocks_query::filter::{
    feedback::RuntimeFilterFeedbackState,
    reader::{Feedback, bind},
};
use std::sync::Arc;
type FilterResult = filters::FilterResult<TaskExecutionError>;
type DynamicFilters = filters::DynamicFilters<Feedback<RpcTaskResultTransport>>;
mod tests;
