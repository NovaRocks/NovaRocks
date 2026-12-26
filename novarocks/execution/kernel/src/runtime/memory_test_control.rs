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

//! Original Task positions that can yield to a finite development action.
use crate::{exec::pipeline::step::WaitFact, runtime::task::ExecutionResult};
use novarocks_memory::MemoryTrackingContext;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    BeforeBlock(usize),
    AcceptedRoot(u64),
    Input(usize),
}

pub trait TaskMemoryControl: Send + Sync {
    fn before_search_flush(&self, offset: usize, arrived: &dyn Fn(), stopped: &dyn Fn() -> bool);
    fn reach(
        &self,
        position: Position,
        operator: usize,
        memory: &MemoryTrackingContext,
    ) -> ExecutionResult<Option<WaitFact>>;
}
