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

//! Freeze the applied resume revision at the opening of a generation.

use super::QueryTaskExecution;
use crate::{error::TaskExecutionError, observation::SubscriptionRequest};
use novarocks_execution_contract::ParticipationRef;
use std::num::NonZeroU64;

impl QueryTaskExecution {
    pub(crate) fn begin_covered_subscription(
        &mut self,
        participation: ParticipationRef,
        generation: NonZeroU64,
    ) -> Result<SubscriptionRequest, TaskExecutionError> {
        let state = self
            .covered_observation
            .get_mut(&participation)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        state.begin_generation(generation.get());
        Ok(SubscriptionRequest {
            participation,
            generation,
            resume: state.applied_prefix,
        })
    }
}
