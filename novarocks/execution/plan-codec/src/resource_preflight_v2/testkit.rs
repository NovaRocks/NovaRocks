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

//! Wire inputs and caller controls shared by preflight and package admission tests.

use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use prost::encoding::{WireType, encode_key, encode_varint};
use std::sync::Mutex;

use super::{
    DecodeProjectionLimits, DecodeResourceProjection, DecodeResourceUsage,
    FragmentDecodeResourceModel, ResourceModelError,
};

pub fn limits() -> DecodeProjectionLimits {
    DecodeProjectionLimits {
        max_input_bytes: 1 << 20,
        max_requested_heap_bytes: 64 << 20,
        max_message_occurrences: 100_000,
        max_scalar_elements: 100_000,
        max_field_occurrences: 100_000,
        max_copied_bytes: 64 << 20,
        max_initialization_bytes: 64 << 20,
        max_wire_depth: 100,
    }
}

pub fn length_delimited(tag: u32, bytes: &[u8]) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_key(tag, WireType::LengthDelimited, &mut raw);
    encode_varint(bytes.len() as u64, &mut raw);
    raw.extend_from_slice(bytes);
    raw
}

pub fn varint(tag: u32, value: u64) -> Vec<u8> {
    let mut raw = Vec::new();
    encode_key(tag, WireType::Varint, &mut raw);
    encode_varint(value, &mut raw);
    raw
}

pub fn wide() -> Vec<u8> {
    // Independent raw oracle: Package.types tag4; TypeTable.carriers tag1.
    let mut table = Vec::new();
    for _ in 0..320 {
        table.extend(length_delimited(1, &[]));
    }
    length_delimited(4, &table)
}

pub fn causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}

#[derive(Default)]
pub struct CallerControl {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    fail: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for CallerControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push((phase, units));
        if let Some((target, cause)) = self.fail.clone()
            && at == target
        {
            return Err(cause);
        }
        Ok(())
    }
}
impl CallerControl {
    pub fn refusing(at: usize, cause: CompileControlError) -> Self {
        Self {
            fail: Some((at, cause)),
            ..Default::default()
        }
    }

    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}

pub fn caller_model() -> FragmentDecodeResourceModel {
    FragmentDecodeResourceModel::try_new(&CallerControl::default()).unwrap()
}

pub fn project_with_snapshots(
    model: &FragmentDecodeResourceModel,
    raw: &[u8],
    limits: DecodeProjectionLimits,
    snapshots: &mut Vec<DecodeResourceUsage>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<DecodeResourceProjection, ResourceModelError> {
    model.preflight_in(
        raw,
        limits,
        &mut |facts| {
            snapshots.push(*facts);
            Ok(())
        },
        work,
    )
}
