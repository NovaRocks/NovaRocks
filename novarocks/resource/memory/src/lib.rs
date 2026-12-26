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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0406."
    )
)]

//! Allocation attribution for query memory contexts and process services.
//! An owner may close before its last allocation is freed. Pool accounting
//! follows the original generation until that final release.
#[cfg(not(loom))]
pub mod attribution;
pub mod error;
pub mod ids;
#[cfg(all(test, not(loom)))]
#[path = "../tests/common/isolated.rs"]
mod isolated;
pub mod lane;
pub mod observe;
pub mod pressure;
pub mod protection;
mod query_pool;
mod sync;
pub use error::CapacityError;
pub use ids::ExternalRef;
pub use lane::{CoverageGap, LaneShards, ShardSnapshot, ShardsSnapshot};
pub use observe::{AllocatorSnapshot, CountingAllocator, CoverageDescriptor};
pub use query_pool::{
    AttemptMemoryLimit, ExceededMemoryLimit, GrowthError, LocalMemoryManager, MemoryConsumer,
    MemoryConsumerBytes, MemoryContextGuard, MemoryGrowth, MemoryLimitStatus, MemoryPool,
    MemoryTrackingContext, MemoryTrackingObservation, PoolDecreaseWait, PoolMemorySnapshot,
    QueryContext, QueryMemoryError, WorkerMemorySnapshot,
};
