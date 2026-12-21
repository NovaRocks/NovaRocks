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
//! Pipeline runtime module exports.
//!
//! Responsibilities:
//! - Exposes builder, driver, executor, scheduling, and operator abstractions for pipeline execution.
//! - Defines the pipeline module surface consumed by higher-level exec services.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

pub mod async_sink;
pub(crate) mod async_writer;
pub mod binding;
pub mod builder;
pub mod chunk_buffer_memory_manager;
pub mod dependency;
pub mod distribution;
pub mod driver;
pub(crate) mod driver_failure;
pub mod executor;
pub mod global_driver_executor;
pub mod input;
mod instance;
mod memory_wait;
mod owned_queue;
pub mod task_context;
#[cfg(test)]
pub(crate) use instance::OperatorInstance;
mod driver_retirement;
pub mod driver_step;
pub mod operator;
mod operator_exit;
pub mod operator_factory;
#[expect(
    clippy::module_inception,
    reason = "The pipeline submodule name is part of the stable execution module layout."
)]
pub mod pipeline;
pub mod schedule;
pub mod shape;
pub mod step;
pub mod writer_failure;

#[cfg(any(test, novarocks_dev_controls))]
pub mod test_driver;

#[cfg(test)]
pub(crate) use memory_wait::PressureTask;
