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

//! Shared inputs for fragment compilation and direct lowering tests.

pub mod assert_rows;
pub mod catalogue;
pub mod cells;
pub mod constants;
pub mod control;
pub mod creator;
pub mod fragment;
pub mod ordering;
pub mod project;
pub mod runtime_filter;
pub mod scan;
pub mod table_function;
pub mod units;
pub mod values;
pub mod window;
pub mod writer;

use crate::LocalCompileOptions;
use novarocks_local_program::KernelAbiVersion;
use novarocks_physical_plan::{
    FragmentPackageAdmission, PlanLimits, PropertyProofProjectionLimits,
};
use std::num::NonZeroUsize;

// Small fragment limits are test inputs, independent of production defaults.
pub fn options() -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: novarocks_functions::ConstantValidation::bounded(
            novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            },
        ),
    }
}
pub const ADMISSION: FragmentPackageAdmission = FragmentPackageAdmission {
    plan_limits: PlanLimits::FROZEN,
    source_retained_bytes: 64 * 1024 * 1024,
    property_projection_limits: PropertyProofProjectionLimits {
        max_request_bytes: 16 * 1024 * 1024,
        max_coexisting_bytes: 256 * 1024 * 1024,
        max_projection_work: 16 * 1024 * 1024,
    },
};
pub mod trace;
