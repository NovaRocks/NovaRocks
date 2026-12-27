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

//! Shared inputs for function and aggregate binding tests.

pub mod encode;
pub mod materialize;
pub mod owner;

use super::BindingProjectionLimits;
use crate::physical_type_v2::TypeProjectionLimits;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

pub const FUNCTION_SOURCE: usize = 256 * 1024;
pub const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];

pub struct Setup;
impl PureCompileControl for Setup {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 1024,
        max_type_references: 8192,
        max_request_bytes: 1024 * 1024,
        max_allocation_requests: 1,
        max_coexisting_source_and_request_bytes: 2 * 1024 * 1024,
        max_work: 64 * 1024 * 1024,
    }
}

pub fn type_limits() -> TypeProjectionLimits {
    TypeProjectionLimits {
        max_definitions: 4096,
        max_expanded_nodes: 16384,
        max_string_bytes: 65536,
    }
}
