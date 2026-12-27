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

#[cfg(test)]
mod artifact;
#[cfg(test)]
mod assembly;
#[cfg(test)]
pub(crate) mod attempt_initialization;
pub(crate) mod backend_execution_adapter;

pub(crate) mod completion_facts;

#[cfg(test)]
pub(crate) mod connector_read_facts;

#[cfg(test)]
mod dependency_artifact_records;
#[cfg(test)]
mod dependency_artifact_storage;
#[cfg(test)]
pub use novarocks_table_write::execution as dml;
#[cfg(test)]
pub(crate) mod internal_consumer;
#[cfg(test)]
pub(crate) use novarocks_query::internal_result_cpu;
#[cfg(test)]
pub mod kernels;

#[cfg(test)]
mod lifecycle_plan;

#[cfg(test)]
pub(crate) mod logical_execution;
#[cfg(test)]
pub use novarocks_mv::execution as mv_assembly;
#[cfg(test)]
pub use novarocks_mv::execution::write as mv_write;
#[cfg(test)]
pub(crate) use novarocks_query::preparation::logical_execution_test_profile;
#[cfg(test)]
pub use novarocks_table_maintenance::execution as maintenance;

#[cfg(test)]
pub(crate) mod package_freeze;
#[cfg(test)]
pub(crate) mod package_reads;
#[cfg(test)]
#[path = "package_writes/tests.rs"]
mod package_writes;
#[cfg(test)]
pub(crate) mod physical_encoding;
#[cfg(test)]
mod planning;

#[cfg(test)]
pub(crate) mod split_assignment;
#[cfg(test)]
pub(crate) mod split_assignment_round;
#[cfg(test)]
pub(crate) mod static_fragment;
#[cfg(test)]
pub use novarocks_statistics::collection as statistics;
#[cfg(test)]
pub(crate) use novarocks_table_write::write_result;
#[cfg(test)]
pub(crate) use novarocks_table_write::write_session;

#[cfg(test)]
pub mod compiler;
#[cfg(test)]
mod tests;

pub(crate) mod rewrite_adapter;
