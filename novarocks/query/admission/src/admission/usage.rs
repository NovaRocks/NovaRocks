// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

/// Cumulative work of the original statement across all its executions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub cpu_ms: u64,
    pub physical_bytes: u64,
}

/// Each counter advances independently. A read may span two instants.
/// Admission samples outside its locks and retains only the reader.
pub trait UsageSource: Send + Sync {
    fn read_usage(&self) -> Usage;

    /// Sum the current balances of distinct installed executions. The lookup
    /// reads a single immutable view, outside the admission lock.
    fn memory_bytes(&self, lookup: &dyn Fn(i64, i64) -> u128) -> u128;
}

/// One applied cluster view. Sampled includes retained successful reports.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MemorySummary {
    pub version: u64,
    pub capacity: u128,
    pub members: usize,
    pub sampled: usize,
    pub retained: usize,
}
