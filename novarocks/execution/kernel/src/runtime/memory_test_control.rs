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
use crate::exec::chunk::Chunk;
use crate::{exec::pipeline::step::WaitFact, runtime::task::ExecutionResult};
use novarocks_memory::MemoryTrackingContext;
use std::{sync::Arc, time::Instant};

/// Follows just the original nonempty batch. The writer calls the observation
/// on its Driver, outside the channel lock. An alias can only be requested for
/// a full segment whose published payload can no longer be extended.
pub trait RootInputObservation: Send + Sync {
    fn wait(&self) -> ExecutionResult<Option<WaitFact>>;
    fn advancing(&self);
    fn advanced(&self) -> ExecutionResult<()>;
    fn retain_segment(&self) -> bool;
    fn published(&self, at: Instant, sequence: u64, extended: bool, alias: Option<bytes::Bytes>);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    MergeHead,
    BeforeBlock(usize),
    AcceptedRoot(u64),
    Input(usize),
}

pub trait TaskMemoryControl: Send + Sync {
    fn accepted_root(
        &self,
        _input: &Chunk,
        _operator: usize,
        _memory: &MemoryTrackingContext,
        _origin: Instant,
    ) -> ExecutionResult<Option<Arc<dyn RootInputObservation>>> {
        Ok(None)
    }

    fn before_regexp_flush(
        &self,
        phase: novarocks_functions::RegexpPhase,
        offset: usize,
        arrived: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
    );
    fn reach(
        &self,
        position: Position,
        operator: usize,
        memory: &MemoryTrackingContext,
    ) -> ExecutionResult<Option<WaitFact>>;
}
