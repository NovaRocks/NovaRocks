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

//! Linear input custody. An edge never owns receiver materialization state.

use crate::{
    exec::chunk::Chunk,
    runtime::{
        task::{ExecutionFailure, ExecutionResult},
        task_measurements::DataVolume,
    },
};
use std::{fmt, sync::OnceLock};

pub struct RawInput {
    chunk: Chunk,
    /// Counted at most once, though both ends of the edge report it.
    volume: OnceLock<DataVolume>,
}
impl RawInput {
    pub(super) fn new(chunk: Chunk) -> Self {
        Self {
            chunk,
            volume: OnceLock::new(),
        }
    }
    pub fn rows(&self) -> usize {
        self.chunk.len()
    }
    pub(crate) fn volume(&self) -> DataVolume {
        *self.volume.get_or_init(|| DataVolume::of(&self.chunk))
    }
    #[cfg(test)]
    pub(crate) fn for_test(chunk: Chunk) -> Self {
        Self::new(chunk)
    }
    #[cfg(test)]
    pub(crate) fn original_for_test(&self) -> &Chunk {
        &self.chunk
    }
    #[cfg(test)]
    pub(super) fn original(&self) -> &Chunk {
        &self.chunk
    }
    pub(crate) fn into_chunk(self) -> Chunk {
        self.chunk
    }
    /// Only the receiver's acceptance path can transfer this responsibility.
    pub(super) fn accept(self) -> AcceptedInput {
        AcceptedInput { raw: self }
    }
}
impl fmt::Debug for RawInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawInput")
            .field("rows", &self.rows())
            .finish()
    }
}

pub struct AcceptedInput {
    raw: RawInput,
}
impl AcceptedInput {
    /// Preparation runs under the receiver's binding. On failure, the accepted
    /// input is still returned to that receiver's cleanup, never to the edge.
    pub(super) fn prepare(
        self,
        prepare: impl FnOnce(&Chunk) -> ExecutionResult<Chunk>,
    ) -> Result<PreparedInput, InputPreparationFailure> {
        match prepare(&self.raw.chunk) {
            Ok(chunk) => {
                drop(self);
                Ok(PreparedInput { chunk })
            }
            Err(failure) => Err(InputPreparationFailure {
                input: self,
                failure,
            }),
        }
    }
    /// Hand over the batch without hydrating it.
    #[cfg(test)]
    pub(super) fn prepare_original(self) -> PreparedInput {
        PreparedInput {
            chunk: self.raw.into_chunk(),
        }
    }
}

pub struct InputPreparationFailure {
    pub input: AcceptedInput,
    pub failure: ExecutionFailure,
}

pub struct PreparedInput {
    chunk: Chunk,
}
impl PreparedInput {
    pub fn into_chunk(self) -> Chunk {
        self.chunk
    }
    #[cfg(test)]
    pub(crate) fn for_test(chunk: Chunk) -> Self {
        Self { chunk }
    }
    pub fn chunk(&self) -> &Chunk {
        &self.chunk
    }
}

/// A parent operation has accepted this derived branch output. Each child
/// still performs its own admission and installed preparation policy.
pub(crate) fn derived_raw_input(chunk: Chunk) -> RawInput {
    RawInput::new(chunk)
}
