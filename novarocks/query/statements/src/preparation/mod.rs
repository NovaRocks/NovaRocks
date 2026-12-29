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
pub mod activation;
pub mod artifact;
pub mod attempt_access;
pub mod attempt_plan_facts;
pub mod attempt_runtime_filter_facts;
pub mod bindings;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod completion_fixture;
pub mod computation;
#[cfg(any(test, feature = "test-support"))]
pub mod logical_execution_test_profile;
pub mod profile;
pub mod property_cpu_context;
pub mod reservation;
#[cfg(any(test, feature = "test-support"))]
pub use completion_fixture::test_constant_policy;
pub mod connector_io;
pub mod contract;
pub mod credentials;
pub mod ddl_properties;
mod description;
mod fact_source;
mod final_plan;
pub mod fragment_metrics;
pub mod fragment_scheduling;
pub mod frozen;
pub mod lifecycle_plan;
pub mod manifest_projection;
pub mod package_freeze;
pub mod package_reads;
pub mod package_writes;
pub mod physical_encoding;
pub mod planning;
mod post_compile;
pub mod request;
pub mod required_constant_eval;
mod runtime_access;
pub mod scan_source;
pub mod split_sampling;
pub mod statement_plan;
pub mod statistics;
pub mod submission;
pub mod unified_statistics;
pub mod write_sink;
#[cfg(any(test, feature = "test-support"))]
pub mod writer_fixture;

pub use access::{CompilationAccess, ConnectorCreatorMode};
pub use description::*;
pub use fact_source::*;
pub use final_plan::*;
pub use runtime_access::*;

#[cfg(any(test, feature = "test-support"))]
pub mod testing;

pub mod access_checks;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SystemTableSourcePolicy {
    Query,
    Mutation,
}
