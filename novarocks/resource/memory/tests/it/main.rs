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

#![cfg(not(loom))]

mod availability;
mod lane_observation;
mod protection;
mod query_context;
mod scope_growth;
mod settlement_page;

use std::num::NonZeroU64;

use novarocks_memory::{Account, AuthorityConfig, ExternalRef, MemoryAuthority};

const MIB: u64 = 1024 * 1024;

fn authority(capacity: u64) -> MemoryAuthority {
    let mut config = AuthorityConfig::new(capacity, capacity, 0);
    config.max_accounts = 128;
    config.max_active_owners = 64;
    config.metadata_budget_bytes = 256 * 1024;
    MemoryAuthority::new(config).unwrap()
}

fn work(authority: &MemoryAuthority, cap: u64) -> Account {
    authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(cap).unwrap())
        .unwrap()
}
