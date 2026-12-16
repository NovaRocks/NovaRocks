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

//! Aggregate frames and diagnostic payloads on the original host.
use crate::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use crate::{AggregateStateAllocator, KernelFailure};
use std::{alloc::Layout, sync::Arc};

/// The typed adapter supplies its actual frame Layout. The returned lease
/// lives outside the Box, so its release follows the Box's own deallocation.
pub(crate) fn reserve_frame_backing(
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    layout: Layout,
) -> Result<OpaqueReservation, KernelFailure> {
    let host = host.ok_or_else(|| {
        crate::kernel_control::invalid(
            "aggregate helper memory requires its actual allocation host",
        )
    })?;
    OpaqueRetainedCharge::try_new(Arc::clone(host))?.reserve_operation(layout.size())
}

/// Each observer's original fixed branches can keep at most three newly
/// cloned/replacement diagnostics live at once. Input and escaping causes
/// retain their original GLOBAL responsibility; this lease is temporary.
pub(crate) fn reserve_observation_backing(
    host: Option<&Arc<dyn AggregateStateAllocator>>,
) -> Result<OpaqueReservation, KernelFailure> {
    let bytes = crate::MAX_ROW_ERROR_MESSAGE_BYTES
        .checked_mul(3)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let host = host.ok_or_else(|| {
        crate::kernel_control::invalid(
            "aggregate helper memory requires its actual allocation host",
        )
    })?;
    OpaqueRetainedCharge::try_new(Arc::clone(host))?.reserve_operation(bytes)
}

#[cfg(test)]
mod tests;
