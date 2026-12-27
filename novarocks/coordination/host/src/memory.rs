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

//! Frozen distributed limits and the original Root intervention.
use novarocks_coordination_types::ClusterMemoryFailure;
use novarocks_statement_context::deadlines::CancellationReceipt;
use novarocks_statement_context::deadlines::CancellationView;
use novarocks_statement_context::statement_error::StatementError;
use std::sync::{Arc, MutexGuard};

/// Effective FE limits for one logical query. Either limit may be lower
/// after session overrides, even though deployment limits are ordered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClusterMemoryLimits {
    pub user_bytes: u64,
    pub total_bytes: u64,
}

impl Default for ClusterMemoryLimits {
    fn default() -> Self {
        let user_bytes = 20 << 30;
        Self {
            user_bytes,
            total_bytes: user_bytes * 2,
        }
    }
}

#[derive(Clone)]
pub struct StatementMemoryControl {
    pub limits: Option<ClusterMemoryLimits>,
    pub cancellation: CancellationView,
    pub root: Arc<dyn MemoryRootPort>,
}

/// Keep business completion excluded through the original Root decision.
/// The recipient releases the guard before waking waiters.
pub struct StatementRequestGuard<'a>(pub MutexGuard<'a, Option<StatementMemoryControl>>);

pub trait MemoryRootPort: Send + Sync {
    /// Session key and statement generation for the current observation.
    #[cfg(novarocks_dev_controls)]
    fn statement_token(&self) -> Option<(u64, u64)>;

    fn request(
        &self,
        reason: ClusterMemoryFailure,
        guard: StatementRequestGuard<'_>,
    ) -> Result<Option<CancellationReceipt>, StatementError>;
}
