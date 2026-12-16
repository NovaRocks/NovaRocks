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

#![allow(dead_code)]
use novarocks_memory::*;
pub fn manager() -> LocalMemoryManager {
    LocalMemoryManager::for_coordinator(1 << 20)
}
pub fn task() -> MemoryTrackingContext {
    let manager = LocalMemoryManager::for_worker(1 << 22, 0, 1 << 21).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    query
        .open_memory_context(
            &std::sync::Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}
pub fn uncovered() -> LaneShards {
    LaneShards::uncovered(CoverageGap::ObservationExhausted)
}
pub fn reference(owner: &LaneShards) -> lane::RecordRef {
    owner
        .explicit_owner()
        .reference()
        .expect("covered test owner")
}
pub fn contains(owner: &LaneShards, reference: lane::RecordRef) -> bool {
    owner
        .snapshot()
        .records
        .iter()
        .flatten()
        .any(|shard| shard.reference == reference)
}
