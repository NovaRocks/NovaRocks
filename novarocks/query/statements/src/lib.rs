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

//! Query application ownership and consumer-facing contracts.
//!
//! Product services depend on this crate. The query application never depends
//! on their implementations; role composition supplies the consumer ports.
// Design: ADR-0144 (docs/adr/ADR-0144-application-domains-follow-stable-ownership-seams.md)

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

pub mod api;
pub mod attempt_handoff;
pub mod attempt_preparation;
pub mod identity;

/// Immutable request state captured exactly once at statement admission.
pub mod admitted_query_context;

/// First-wins statement cancellation shared by query application consumers.
#[cfg(test)]
pub(crate) mod completed_plan_fixture;

pub mod cancellation;

/// Bounded process-local execution of CPU-bound query application work.
pub mod cpu;

/// Stable query and mutation error model, without wire-specific encoding.
pub mod engine_error;
pub mod execution_error;

/// Exact client-session identity and protocol-owned termination contracts.
mod client_query_id;
pub mod completion;
/// Optimizer rule statistics of one statement and of this process.
pub mod optimizer_rules;
/// Session registry and cancellation implementation owned by the query application.
pub mod query_control;
pub mod query_reaper;
pub mod reclaim;

/// Session-derived facts frozen before role-local request assembly.
pub mod request_session;

/// Query-session errors before protocol-specific encoding.
pub mod session_error;
pub use novarocks_statement_context::statement_error;

/// Session-local deadline and terminal-error interpretation.
pub mod session_outcome;

/// Query-session admission requests independent of a wire protocol.
pub mod session;
pub mod session_effects;
pub mod session_value;
pub mod statement_kind;
pub use novarocks_statement_context::statement_usage;

pub mod cluster_memory_observation;
/// Process-local serving admission whose transitions are driven by role composition.
pub mod serving_admission;
/// Session generations, governed statement control, and protocol settlement.
pub mod session_control;
/// The statement's single wait for active workers.
pub mod statement_workers;
pub mod worker_snapshot;
pub mod workload_lifecycle;

pub mod command_result;
pub mod metric_rows;
/// Static system-table registration and statement-scoped snapshot contracts.
pub mod system_tables;
pub mod view;
mod view_iceberg;
mod view_service;

/// SQL source parsing and statement-shape admission owned by the query
/// application before role adapters route a statement to a product consumer.
pub mod sql;

/// Query-scoped acquisition of immutable metadata and optional optimization facts.
pub mod observation;

/// Move-only settlement of governed protocol output and streaming rows.
pub mod protocol_delivery;

pub mod attempt_initialization;
pub mod blocking_io;
pub mod connector_read_facts;
pub mod internal_consumer;
pub mod internal_result_cpu;
pub mod io_admission;
pub mod logical_execution;
pub mod persisted_query_definition;
/// Pure, topology-free preparation and its immutable execution handoff.
pub mod preparation;
pub mod read_io;
pub mod result_retention;
pub mod rewrite_capture;
pub mod schema_creation;
pub mod split_assignment_round;
#[cfg(novarocks_dev_controls)]
pub mod split_open;
pub mod split_source;
pub mod statement_computation;
#[cfg(any(test, novarocks_dev_controls))]
pub mod test_control;
pub mod wake;

// These policies are query-coordination decisions, not worker protocol. The
// hidden visibility supports role-adapter integration while keeping them out
// of the consumer-facing contract.
#[doc(hidden)]
pub mod coordination;

/// High-level lifecycle harness for role-adapter integration tests.
#[cfg(novarocks_dev_controls)]
pub mod test_support;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

mod engine_error_codes;

pub mod filter;

pub mod lifecycle_diagnostics;
#[cfg(novarocks_dev_controls)]
pub mod preparation_diagnostics;

pub mod metadata_capture;

pub mod planning_cpu;

pub mod completion_custody;

pub mod show;

pub mod statement_launcher;

pub mod metadata_cpu;

pub mod read_catalog;

pub mod service;
