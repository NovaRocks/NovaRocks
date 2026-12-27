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

use super::SealProducer;
use novarocks_query_results::ResultWindowAlias;
use novarocks_statement_context::statement_error::StatementError;

/// Operations on the original admitted window. Retaining an alias must
/// preserve both its accounting and its statement activity source.
pub trait ResultCapacity: Send + Sync {
    fn scope(&self) -> &novarocks_statement_context::deadlines::StatementContext;
    fn result_activities_exited(&self) -> crate::logical_source::LogicalFuture<'_, ()>;
    fn window_alias(&self) -> ResultWindowAlias;
    fn retain(&self) -> Box<dyn ResultCapacity>;
    fn streamed_producer(&self) -> Option<Box<dyn StreamedProducer>>;
    fn begin_consumer_activity(&self) -> Result<Option<Box<dyn ConsumerActivity>>, StatementError>;
}

/// Keep the original activity alive through the actual consumer join.
pub trait ConsumerActivity: Send {}

/// The producer outlives preparation. Only pump completion and actual
/// body exit can retire its contribution to the original computation.
pub trait StreamedProducer: Send + Sync {
    fn seal_operation(&self) -> SealProducer;
    fn body_exited(&self) -> Result<(), StatementError>;
}
