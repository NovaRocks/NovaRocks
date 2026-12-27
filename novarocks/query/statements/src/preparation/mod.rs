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

//! Immutable completed-plan and attempt handoff contracts.

mod access;
pub mod attempt_access;
pub mod attempt_plan_facts;
pub mod attempt_runtime_filter_facts;
pub mod bindings;
pub mod contract;
mod description;
mod fact_source;
mod final_plan;
pub mod fragment_metrics;
pub mod fragment_scheduling;
pub mod frozen;
pub mod package_freeze;
pub mod package_reads;
pub mod package_writes;
pub mod physical_encoding;
mod post_compile;
mod runtime_access;
pub mod submission;

pub use access::{CompilationAccess, ConnectorCreatorMode};
pub use description::*;
pub use fact_source::*;
pub use final_plan::*;
pub use runtime_access::*;
