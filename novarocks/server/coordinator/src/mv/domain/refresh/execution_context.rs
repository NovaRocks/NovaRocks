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

//! Connector-neutral limits applied while planning an MV refresh.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "Retained for staged materialized-view integration and recovery wiring."
)]
pub(crate) struct MvRefreshPruningLimits {
    pub max_touched_groups: usize,
    pub max_affected_partitions: usize,
}

impl Default for MvRefreshPruningLimits {
    fn default() -> Self {
        Self {
            max_touched_groups: 100_000,
            max_affected_partitions: 4_096,
        }
    }
}

impl MvRefreshPruningLimits {
    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn affected_partition_count_exceeds_limit(&self, partition_count: usize) -> bool {
        partition_count > self.max_affected_partitions
    }

    #[allow(
        dead_code,
        reason = "Retained for staged materialized-view integration and recovery wiring."
    )]
    pub(crate) fn touched_group_count_exceeds_limit(&self, touched_group_count: usize) -> bool {
        touched_group_count > self.max_touched_groups
    }
}
