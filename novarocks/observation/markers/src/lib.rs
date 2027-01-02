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

//! Shared names and activation requirements of test-consumed log evidence.
//!
//! Constants keep producers and Rust consumers on one vocabulary. Metadata
//! selects observation requests; it never grants a role session or permission.
//! Domain owners still decide when a real event may be emitted. Markers without
//! an observation action retain their existing fixture or control gates.

// Design: ADR-0324 (docs/adr/ADR-0324-separate-observation-markers-from-development-controls.md)
/// An observation requested by the SQL runner and bound by the role owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ObservationAction {
    TaskProtocol,
    RootAcknowledgement,
    NodeExecutionLifecycle,
    ReaderMarker,
    WriterMarker,
    CatalogMaterialization,
    CatalogLifecycle,
    ExchangeSnapshot,
}

impl ObservationAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TaskProtocol => "task-protocol",
            Self::RootAcknowledgement => "root-acknowledgement",
            Self::NodeExecutionLifecycle => "node-execution-lifecycle",
            Self::ReaderMarker => "reader-marker",
            Self::WriterMarker => "writer-marker",
            Self::CatalogMaterialization => "catalog-materialization",
            Self::CatalogLifecycle => "catalog-lifecycle",
            Self::ExchangeSnapshot => "exchange-snapshot",
        }
    }
}

/// The domain that owns the event, independently of its activation requirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarkerFamily {
    NodeExecution,
    Task,
    Reader,
    Writer,
    Catalog,
    Exchange,
    Coordinator,
    Process,
    MaterializedView,
    Fixture,
    Storage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarkerActivation {
    Observation(ObservationAction),
    FaultInjection,
    /// No observation request; the original producer's gates still apply.
    Unconditional,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationMarker {
    pub name: &'static str,
    pub family: MarkerFamily,
    pub activation: MarkerActivation,
    pub keys: &'static [&'static str],
}

macro_rules! marker_registry {
    ($($constant:ident => ($name:literal, $family:ident, $activation:expr, [$($key:literal),*])),* $(,)?) => {
        $(pub const $constant: &str = $name;)*
        static MARKERS: &[ObservationMarker] = &[
            $(ObservationMarker {
                name: $constant,
                family: MarkerFamily::$family,
                activation: $activation,
                keys: &[$($key),*],
            },)*
        ];
    };
}

use MarkerActivation::{FaultInjection, Observation, Unconditional};
use ObservationAction::{
    CatalogLifecycle, CatalogMaterialization, ExchangeSnapshot, NodeExecutionLifecycle,
    ReaderMarker, RootAcknowledgement, TaskProtocol, WriterMarker,
};

// Event names carried inside the ExchangeSnapshot observation marker.
pub const EXCHANGE_WINDOW_OPENED: &str = "receive_window_opened";
pub const EXCHANGE_UNIT_OFFER: &str = "unit_offer";
pub const EXCHANGE_MERGE: &str = "merge_input";
pub const EXCHANGE_MERGE_CLAIM: &str = "merge_claim";
pub const EXCHANGE_CREDIT_ADVANCED: &str = "unit_credit_advanced";
pub const EXCHANGE_UNIT_APPLIED: &str = "unit_applied";
pub const EXCHANGE_DEMAND_GRANTED: &str = "unit_demand_granted";
pub const EXCHANGE_CUSTODY_COMMITTED: &str = "unit_custody_committed";
pub const EXCHANGE_DECODE_BEGIN: &str = "unit_decode_begin";
pub const EXCHANGE_DECODE_EXITED: &str = "unit_decode_exited";
pub const EXCHANGE_QUERY_MEMORY_PER_NODE_PUBLISH_REFUSED: &str =
    "unit_query_memory_per_node_publish_refused";
pub const EXCHANGE_QUERY_MEMORY_REFUSED: &str = "unit_query_memory_refused";
pub const EXCHANGE_SOURCE_HANDOFF: &str = "source_data_handoff";
pub const EXCHANGE_SOURCE_BATCH: &str = "source_batch_published";

// Queue decisions and committed samples for the nominated statement.
pub const QUOTA_QUEUED: &str = "queued";
pub const QUOTA_GRANTED: &str = "granted";
pub const QUOTA_APPLIED: &str = "applied";
pub const QUOTA_RETURNED: &str = "returned";

marker_registry! {
    DETACHED_WORK => ("NOVAROCKS_DETACHED_WORK", Process, Unconditional, ["query_id", "kind", "reason", "waited_ms", "effects"]),
    DETACHED_WORK_EXITED => ("NOVAROCKS_DETACHED_WORK_EXITED", Process, Unconditional, ["query_id", "kind", "outcome"]),
    STATEMENT_WORKER_WAIT_STARTED => ("NOVAROCKS_STATEMENT_WORKER_WAIT_STARTED", Coordinator, Unconditional, ["query_id", "required", "active", "max_wait"]),
    ROLE_FINAL_TIMEOUT => ("NOVAROCKS_ROLE_FINAL_TIMEOUT", Process, Unconditional, ["status"]),
    PROCESS_STOP => ("NOVAROCKS_PROCESS_STOP", Process, Unconditional, ["category", "component", "detail"]),
    NATIVE_OSS_RESPONSE => ("NOVAROCKS_NATIVE_OSS_RESPONSE", Storage, Unconditional, ["host", "method", "signing", "status", "request_id"]),
    WORKER_FIRST_RUNNING_ANNOUNCE => ("NOVAROCKS_WORKER_FIRST_RUNNING_ANNOUNCE", Process, FaultInjection, ["pid"]),
    MANAGEMENT_HTTP_WRITE_EXPIRED => ("NOVAROCKS_MANAGEMENT_HTTP_WRITE_EXPIRED", Process, Unconditional, ["peer_port", "pid"]),
    ROLE_JWKS_REFRESHED => ("NOVAROCKS_ROLE_JWKS_REFRESHED", Process, FaultInjection, ["pid", "attempt", "published", "last_success"]),
    ROLE_LIFECYCLE_HELD => ("NOVAROCKS_ROLE_LIFECYCLE_HELD", Process, FaultInjection, ["pid", "point"]),
    ROLE_TERMINATION_OBSERVED => ("NOVAROCKS_ROLE_TERMINATION_OBSERVED", Process, Unconditional, ["pid"]),
    WORKER_RPC_LISTENERS_CLOSED => ("NOVAROCKS_WORKER_RPC_LISTENERS_CLOSED", Process, Unconditional, ["pid"]),
    WORKER_DRAIN_ACQUIRE_REFUSED => ("NOVAROCKS_WORKER_DRAIN_ACQUIRE_REFUSED", Process, FaultInjection, ["process_id", "operation_id", "cause"]),
    WORKER_DRAIN_HEADER_REFUSED => ("NOVAROCKS_WORKER_DRAIN_HEADER_REFUSED", Process, FaultInjection, ["process_id", "operation_id", "cause"]),
    WORKER_DRAIN_HEADER_DELIVERY => ("NOVAROCKS_WORKER_DRAIN_HEADER_DELIVERY", Process, FaultInjection, ["process_id", "execution_id", "operation_id", "outcome"]),
    TST_G9B3_WORKER_UNKNOWN_AFTER_AP_EXIT => ("NOVAROCKS_TST_G9B3_WORKER_UNKNOWN_AFTER_AP_EXIT", Fixture, FaultInjection, ["activation", "fault"]),
    QUERY_MEMORY_RELEASED => ("NOVAROCKS_QUERY_MEMORY_RELEASED", NodeExecution, Unconditional, ["accounted_bytes", "attempt", "backend", "limit_bytes", "peak_bytes", "query", "query_generation"]),
    CATALOG_INSTALL_FAILED => ("NOVAROCKS_CATALOG_INSTALL_FAILED", Catalog, Observation(CatalogLifecycle), ["execution_id"]),
    CATALOG_INSTALL_STARTED => ("NOVAROCKS_CATALOG_INSTALL_STARTED", Catalog, Observation(CatalogLifecycle), ["catalog_count", "execution_id"]),
    CATALOG_RUNTIME_MATERIALIZED => ("NOVAROCKS_CATALOG_RUNTIME_MATERIALIZED", Catalog, Observation(CatalogMaterialization), ["catalog"]),
    CONNECTOR_PAGE_SOURCE_CLOSE => ("NOVAROCKS_CONNECTOR_PAGE_SOURCE_CLOSE", Reader, Observation(ReaderMarker), ["plan_node", "sequence"]),
    CONNECTOR_PAGE_SOURCE_OPEN => ("NOVAROCKS_CONNECTOR_PAGE_SOURCE_OPEN", Reader, Observation(ReaderMarker), ["plan_node", "sequence"]),
    CONNECTOR_SCAN_OUTPUT_PRESSURE => ("NOVAROCKS_CONNECTOR_SCAN_OUTPUT_PRESSURE", Reader, Observation(ReaderMarker), ["plan_node", "slot", "paused"]),
    CONNECTOR_SCAN_FIRST_CHUNK => ("NOVAROCKS_CONNECTOR_SCAN_FIRST_CHUNK", Reader, Observation(ReaderMarker), ["connector_name", "plan_node", "scheduled_split_sequence_id", "rows"]),
    CONNECTOR_UNIT_READER_CLOSE => ("NOVAROCKS_CONNECTOR_UNIT_READER_CLOSE", Reader, Observation(ReaderMarker), ["batches_delivered", "catalog_name", "catalog_version", "connector_name", "page_index_attempts", "page_index_rows_pruned", "rows_decoded", "scheduled_split_sequence_id"]),
    CONNECTOR_READER_CLOSE_HELD => ("NOVAROCKS_CONNECTOR_READER_CLOSE_HELD", Reader, FaultInjection, ["backend", "execution_id", "plan_node", "split_sequence", "stage", "task", "token"]),
    CONNECTOR_UNIT_READER_OPEN => ("NOVAROCKS_CONNECTOR_UNIT_READER_OPEN", Reader, Observation(ReaderMarker), ["catalog_name", "catalog_version", "connector_name", "scheduled_split_sequence_id"]),
    CONNECTOR_WRITER_OPENED => ("NOVAROCKS_CONNECTOR_WRITER_OPENED", Writer, Observation(WriterMarker), ["driver_id", "execution_id", "plan_node", "role", "task_key", "write_target", "writer_ordinal"]),
    CLUSTER_MEMORY_CONCLUSION => ("NOVAROCKS_CLUSTER_MEMORY_CONCLUSION", Coordinator, Unconditional, ["evidence_hex"]),
    WORKER_MEMORY_CYCLE => ("NOVAROCKS_WORKER_MEMORY_CYCLE", Task, Observation(TaskProtocol), ["evidence_hex"]),
    CLUSTER_MEMORY_ROUND => ("NOVAROCKS_CLUSTER_MEMORY_ROUND", Coordinator, Unconditional, ["evidence_hex"]),
    EXACT_MYSQL_TARGET_BOUND => ("NOVAROCKS_EXACT_MYSQL_TARGET_BOUND", Coordinator, Unconditional, ["connection_generation", "connection_id", "session_connection_id", "session_key", "sql_sha256", "statement_generation"]),
    WRITER_SEALED_FRAGMENT => ("NOVAROCKS_WRITER_SEALED_FRAGMENT", Writer, Observation(ExchangeSnapshot), ["digest", "execution_id", "path_digest", "task"]),
    WRITER_RESULTS_UNIT => ("NOVAROCKS_WRITER_RESULTS_UNIT", Exchange, Observation(ExchangeSnapshot), ["backend", "destination", "digest", "encoded_bytes", "execution_id", "fragment_bytes", "limit", "status", "task"]),
    COORDINATOR_WRITE_ROOT_SEGMENT => ("NOVAROCKS_COORDINATOR_WRITE_ROOT_SEGMENT", Coordinator, Unconditional, ["backend", "bytes", "client_query_id", "execution_id", "sequence"]),
    COORDINATOR_WRITE_FRAGMENT_ARRIVED => ("NOVAROCKS_COORDINATOR_WRITE_FRAGMENT_ARRIVED", Coordinator, Unconditional, ["backend", "client_query_id", "digest", "execution_id", "fragment_bytes", "record_bytes", "start"]),
    EXCHANGE_SNAPSHOT => ("NOVAROCKS_EXCHANGE_SNAPSHOT", Exchange, Observation(ExchangeSnapshot), ["allocated", "attempt", "block_epoch", "blocked_generation", "builder_logical_bytes", "close", "codec_body_copied_bytes", "copied_value_bytes", "current_generation", "credit_end_offset", "previous_credit_end_offset", "head_sequence", "head_offset", "head_bytes", "window_bytes", "selected_occupancy", "granted_before", "queued_before", "start_offset", "custody_through", "decode_ns", "destination", "destination_stage", "destination_task", "destination_task_key", "driver_id", "edge", "empty_polls", "event", "execution_id", "expected_senders", "frozen_generation", "materialized_backing_upper_bytes", "node_id", "query_memory_committed_per_node", "query_memory_limit_per_node", "outcome", "path", "prepare_and_commit_ns", "reason", "query_generation", "requested", "required_growth", "rows", "skipped_rows", "sender_count", "sender_ordinal", "sender_task_key", "sequence", "snapshot", "source", "source_fragment", "source_generation", "source_name", "source_stage", "source_task", "source_task_key", "task_key", "units", "replay_units", "wire_bytes", "wire_copied_bytes", "work_account", "work_committed", "work_limit", "at_ns", "growth_id", "remaining_bytes", "query_high", "query_low", "stage", "task", "operator", "registration_q", "registration_e", "step_growth", "task_restricted", "process", "parks"]),
    EXCHANGE_RECEIVER_HOLD => ("NOVAROCKS_EXCHANGE_RECEIVER_HOLD", Exchange, FaultInjection, ["backend", "destination_task_key", "event", "execution_id", "first", "last", "node_id", "sender_ordinal", "source_task_key"]),
    EXCHANGE_SEND_PRESSURE => ("NOVAROCKS_EXCHANGE_SEND_PRESSURE", Exchange, Observation(ExchangeSnapshot), ["backend", "driver_id", "event", "execution_id", "node_id", "output", "retained_bytes", "stage", "task", "task_key", "watermark_bytes"]),
    EXCHANGE_DELIVERY_ATTEMPT => ("NOVAROCKS_EXCHANGE_DELIVERY_ATTEMPT", Exchange, Observation(ExchangeSnapshot), ["backend","custody","destination_task_key","event","execution_id","first","last","node_id","sender_ordinal","source_task_key","wire_bytes"]),
    EXCHANGE_DELIVERY_RPC => ("NOVAROCKS_EXCHANGE_DELIVERY_RPC", Exchange, Unconditional, ["destination_task_key", "execution_id", "node_id", "queue_ns", "sender_ordinal", "sequence", "service_ns", "source_task_key"]),
    EXCHANGE_CTE_RETAINED => ("NOVAROCKS_EXCHANGE_CTE_RETAINED", Exchange, Observation(ExchangeSnapshot), ["cursor_capacity", "directory_capacity", "edge_id", "event", "execution_id", "lane", "published_rows", "queued_batches", "queued_rows", "reader_lag", "removed_batches", "retained_columns", "segment_slots", "source_stage", "source_task"]),
    EXCHANGE_MULTICAST_DRIVER_ENQUEUED => ("NOVAROCKS_EXCHANGE_MULTICAST_DRIVER_ENQUEUED", Exchange, Observation(ExchangeSnapshot), ["backend", "destination_task", "destination_task_key", "driver_id", "edge_id", "execution_id", "node_id", "rows", "stage", "task", "task_key"]),
    EXCHANGE_GRANT_ONLY_PROBE => ("NOVAROCKS_EXCHANGE_GRANT_ONLY_PROBE", Exchange, Observation(ExchangeSnapshot), ["destination", "destination_stage", "destination_task", "event", "execution_id", "head_bytes", "head_offset", "head_sequence", "node_id", "retained_units", "retained_wire_bytes", "sender_ordinal", "source", "source_stage", "source_task"]),
    COORDINATOR_ROOT_FIRST_READ => ("NOVAROCKS_COORDINATOR_ROOT_FIRST_READ", Coordinator, Unconditional, ["backend", "consumed", "execution_id", "installed_status_version", "stage", "task", "wanted"]),
    RPC_RECEIVE_PROGRESS => ("NOVAROCKS_RPC_RECEIVE_PROGRESS", Task, FaultInjection, ["execution_id", "backend", "bytes", "event", "elapsed_ns", "unix_ms"]),
    GRPC_FETCH_TYPED => ("NOVAROCKS_GRPC_FETCH_TYPED", Task, Observation(TaskProtocol), ["attempt", "backend", "eos", "packet_seq", "payload_bytes", "protocol", "query_hi", "query_lo", "stage", "status", "task"]),
    ICEBERG_OPERATION_IDENTITY => ("NOVAROCKS_ICEBERG_OPERATION_IDENTITY", Catalog, FaultInjection, ["phase", "digest"]),
    ICEBERG_WRITE_PHASE => ("NOVAROCKS_ICEBERG_WRITE_PHASE", Writer, Observation(WriterMarker), ["attempt", "elapsed_ms", "phase", "session_id"]),
    LOOPBACK_S3_REJECTED_REQUEST => ("NOVAROCKS_LOOPBACK_S3_REJECTED_REQUEST", Fixture, Unconditional, ["reason"]),
    MEM_1_M07_BUILD => ("NOVAROCKS_MEM_1_M07_BUILD", Fixture, Unconditional, ["build_identity", "commit", "exact_mysql_write"]),
    MEM_1_M07_CLOSING_PRESSURE_BUILD => ("NOVAROCKS_MEM_1_M07_CLOSING_PRESSURE_BUILD", Fixture, Unconditional, ["build_identity", "closing_pressure", "commit"]),
    MEM_1_M07_CLOSING_PRESSURE_COORDINATOR => ("NOVAROCKS_MEM_1_M07_CLOSING_PRESSURE_COORDINATOR", Fixture, Unconditional, ["coordinator_process_id"]),
    MEM_1_M07_EXACT_MYSQL_COORDINATOR => ("NOVAROCKS_MEM_1_M07_EXACT_MYSQL_COORDINATOR", Fixture, Unconditional, ["coordinator_process_id"]),
    MEM_1_M07_HMS_LISTING_BUILD => ("NOVAROCKS_MEM_1_M07_HMS_LISTING_BUILD", Fixture, Unconditional, ["build_identity", "commit", "hms_listing_observe"]),
    MEM_1_M07_ROOT_OBSERVATION_BUILD => ("NOVAROCKS_MEM_1_M07_ROOT_OBSERVATION_BUILD", Fixture, Unconditional, ["build_identity", "commit", "root_observation"]),
    MEM_1_M07_ROOT_OBSERVATION_COORDINATOR => ("NOVAROCKS_MEM_1_M07_ROOT_OBSERVATION_COORDINATOR", Fixture, Unconditional, ["coordinator_process_id"]),
    MV_ACTION_ACTUAL_EXIT => ("NOVAROCKS_MV_ACTION_ACTUAL_EXIT", MaterializedView, Unconditional, ["backend", "client_query_id", "execution_id", "external_effect", "session_key", "stage", "statement_generation", "status_version", "task"]),
    MV_AGGREGATE_STATE_ADJUDICATED => ("NOVAROCKS_MV_AGGREGATE_STATE_ADJUDICATED", MaterializedView, Unconditional, ["publication_id", "asserted_parent", "candidate_snapshot", "observed_main", "conclusion"]),
    MV_AGGREGATE_REFRESH_PLANNED => ("NOVAROCKS_MV_AGGREGATE_REFRESH_PLANNED", MaterializedView, Unconditional, ["catalog", "namespace", "table", "publication_id", "strategy", "result_snapshot", "state_snapshot", "delta_bytes", "complete_bytes", "partition_bytes"]),
    MV_AGGREGATE_SCOPE_RESOLVED => ("NOVAROCKS_MV_AGGREGATE_SCOPE_RESOLVED", MaterializedView, Unconditional, ["execution_id", "task", "channel", "present"]),
    MV_AGGREGATE_SCOPE_SCAN_SKIPPED => ("NOVAROCKS_MV_AGGREGATE_SCOPE_SCAN_SKIPPED", MaterializedView, Unconditional, ["execution_id", "fragment_id", "plan_node_id"]),
    MV_CONTENT_APPLY_INSERT_DROPPED => ("NOVAROCKS_MV_CONTENT_APPLY_INSERT_DROPPED", MaterializedView, FaultInjection, ["execution_id", "driver_id", "task_key", "token"]),
    MV_DOCUMENT_EXPIRY_PLANNED => ("NOVAROCKS_MV_DOCUMENT_EXPIRY_PLANNED", MaterializedView, FaultInjection, ["token"]),
    MV_NAME_STARTUP_GRACE => ("NOVAROCKS_MV_NAME_STARTUP_GRACE", MaterializedView, Unconditional, ["state", "incarnation", "prior_incarnations", "discovery_complete", "end_reason"]),
    MV_PUBLICATION_CONFIRMED => ("NOVAROCKS_MV_PUBLICATION_CONFIRMED", MaterializedView, FaultInjection, ["action", "phase", "publication_id"]),
    MV_INDEX_EVENT => ("NOVAROCKS_MV_INDEX_EVENT", MaterializedView, FaultInjection, ["event", "session", "launch", "process", "token", "round", "detail"]),
    MV_REFRESH_SNAPSHOT_EXPIRY => ("NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY", MaterializedView, Unconditional, ["client_query_id", "role", "catalog", "namespace", "table", "object_id", "operation_id", "cutoff_ms", "max_snapshots_to_expire", "planned_removed_snapshots", "deleted_files", "failed_files", "elapsed_ms", "conclusion", "error_kind"]),
    MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED => ("NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED", MaterializedView, Unconditional, ["operation_id", "attempt", "reason", "planned_removed_snapshots"]),
    MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION => ("NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION", MaterializedView, Unconditional, ["operation_id", "attempt", "deleted_files", "failed_files"]),
    MV_RECOVERY_PHASE => ("NOVAROCKS_MV_RECOVERY_PHASE", MaterializedView, FaultInjection, ["phase", "token"]),
    PREPARED_FAILURE_EXIT_RELEASED => ("NOVAROCKS_PREPARED_FAILURE_EXIT_RELEASED", Task, FaultInjection, ["backend", "execution_id", "reason", "stage", "task", "token"]),
    ROOT_READ_DECISION => ("NOVAROCKS_ROOT_READ_DECISION", Task, Observation(RootAcknowledgement), ["accepted_consumed","backend","consumed","end_sequence","execution_id","outcome","queued_bytes","stage","task","wanted","watermark_bytes"]),
    COORDINATOR_ROOT_DELIVERED => ("NOVAROCKS_COORDINATOR_ROOT_DELIVERED", Coordinator, Unconditional, ["backend","client_query_id","execution_id","sequence","stage","task"]),
    COORDINATOR_ROOT_READ_RECOVERED => ("NOVAROCKS_COORDINATOR_ROOT_READ_RECOVERED", Coordinator, Unconditional, ["backend","elapsed_ms","execution_id","failures","sequence","stage","task"]),
    ROOT_QUEUE_PROGRESS => ("NOVAROCKS_ROOT_QUEUE_PROGRESS", Task, Observation(RootAcknowledgement), ["execution_id","backend","stage","task","event","sequence","accepted_consumed","at_ns","queued_bytes","watermark_bytes"]),
    ROOT_ACK_ACCEPTED => ("NOVAROCKS_ROOT_ACK_ACCEPTED", Task, Observation(RootAcknowledgement), ["accepted_consumed", "attempt", "requested", "root"]),
    ROOT_OUTPUT_COMPLETED => ("NOVAROCKS_ROOT_OUTPUT_COMPLETED", Task, Observation(TaskProtocol), ["accounted", "backend", "consumed", "end_sequence", "execution_id", "limit", "produced", "query_generation", "queued", "stage", "task"]),
    POSITION_SHARD_DRIVER_FINISHED => ("NOVAROCKS_POSITION_SHARD_DRIVER_FINISHED", Task, Observation(TaskProtocol), ["driver_id", "emitted_rows", "execution_id", "task_key"]),
    POSITION_SHARD_DRIVER_OPENED => ("NOVAROCKS_POSITION_SHARD_DRIVER_OPENED", Task, Observation(TaskProtocol), ["driver_id", "execution_id", "task_key"]),
    REGEXP_COMPILE_BEFORE_FLUSH => ("NOVAROCKS_REGEXP_COMPILE_BEFORE_FLUSH", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_COMPILE_FLUSH_REFUSED => ("NOVAROCKS_REGEXP_COMPILE_FLUSH_REFUSED", Task, Observation(TaskProtocol), ["execution_id", "offset", "pending", "task_key"]),
    REGEXP_COMPILE_PROGRESS => ("NOVAROCKS_REGEXP_COMPILE_PROGRESS", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_COMPILE_STOPPED => ("NOVAROCKS_REGEXP_COMPILE_STOPPED", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_SEARCH_BEFORE_FLUSH => ("NOVAROCKS_REGEXP_SEARCH_BEFORE_FLUSH", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_SEARCH_FLUSH_REFUSED => ("NOVAROCKS_REGEXP_SEARCH_FLUSH_REFUSED", Task, Observation(TaskProtocol), ["execution_id", "offset", "pending", "task_key"]),
    REGEXP_SEARCH_PROGRESS => ("NOVAROCKS_REGEXP_SEARCH_PROGRESS", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_SEARCH_STOPPED => ("NOVAROCKS_REGEXP_SEARCH_STOPPED", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_BACKTRACK_BEFORE_FLUSH => ("NOVAROCKS_REGEXP_BACKTRACK_BEFORE_FLUSH", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_BACKTRACK_FLUSH_REFUSED => ("NOVAROCKS_REGEXP_BACKTRACK_FLUSH_REFUSED", Task, Observation(TaskProtocol), ["execution_id", "offset", "pending", "task_key"]),
    REGEXP_BACKTRACK_PROGRESS => ("NOVAROCKS_REGEXP_BACKTRACK_PROGRESS", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    REGEXP_BACKTRACK_STOPPED => ("NOVAROCKS_REGEXP_BACKTRACK_STOPPED", Task, Observation(TaskProtocol), ["execution_id", "offset", "task_key"]),
    QUERY_PROCESS_NAMESPACE => ("NOVAROCKS_QUERY_PROCESS_NAMESPACE", Coordinator, Unconditional, ["query_process_namespace"]),
    READY => ("NOVAROCKS_READY", Process, Unconditional, ["advertise_host", "control_endpoint", "control_grpc_port", "environment", "grpc_port", "http_port", "node_id", "pid", "process_id", "role", "trino_port"]),
    CONTROL_RPC_ATTEMPT_PANIC => ("NOVAROCKS_CONTROL_RPC_ATTEMPT_PANIC", Coordinator, FaultInjection, ["token", "execution_id", "coordinator", "backend", "operation", "stage", "task"]),
    CONTROL_RPC_CREATE_REFUSAL => ("NOVAROCKS_CONTROL_RPC_CREATE_REFUSAL", Coordinator, FaultInjection, ["token", "execution_id", "backend", "operation", "stage", "task"]),
    CONTROL_RPC_SHORT_DIAL => ("NOVAROCKS_CONTROL_RPC_SHORT_DIAL", Coordinator, FaultInjection, ["token", "execution_id", "backend"]),
    CONTROL_RPC_DIAL_HELD => ("NOVAROCKS_CONTROL_RPC_DIAL_HELD", Coordinator, FaultInjection, ["token", "execution_id", "backend"]),
    CONTROL_RPC_SHORT_READ => ("NOVAROCKS_CONTROL_RPC_SHORT_READ", Coordinator, FaultInjection, ["token", "execution_id", "backend", "method", "records"]),
    FIRST_SPLIT_BATCH_HELD => ("NOVAROCKS_FIRST_SPLIT_BATCH_HELD", Coordinator, FaultInjection, ["token", "execution", "fragment_id", "plan_node_id"]),
    ICEBERG_MANIFEST_SPLIT_OPEN => ("NOVAROCKS_ICEBERG_MANIFEST_SPLIT_OPEN", Coordinator, FaultInjection, ["token", "execution", "fragment_id", "plan_node_id"]),
    RESULT_HANDOFF_TERMINAL_OBSERVED => ("NOVAROCKS_RESULT_HANDOFF_TERMINAL_OBSERVED", Coordinator, Unconditional, ["statement", "token"]),
    RF_MEMBERSHIP_HELD => ("NOVAROCKS_RF_MEMBERSHIP_HELD", Task, FaultInjection, ["execution_id","channel","task","participant","publisher","maximum","action"]),
    RF_MEMBERSHIP_READY => ("NOVAROCKS_RF_MEMBERSHIP_READY", Task, FaultInjection, ["execution_id","channel","binding","task"]),
    RF_MEMBERSHIP_RECEIVED => ("NOVAROCKS_RF_MEMBERSHIP_RECEIVED", Task, FaultInjection, ["execution_id","channel","source","kind"]),
    RF_FEEDBACK_SELECTED => ("NOVAROCKS_RF_FEEDBACK_SELECTED", Coordinator, Unconditional, ["execution_id", "worker", "stage", "task", "channel"]),
    RF_FEEDBACK_ADMITTED => ("NOVAROCKS_RF_FEEDBACK_ADMITTED", Coordinator, Unconditional, ["execution_id", "worker", "stage", "task", "channel", "version", "predicate"]),
    RF_SPLIT_INITIAL_WAIT_RESOLVED => ("NOVAROCKS_RF_SPLIT_INITIAL_WAIT_RESOLVED", Coordinator, Unconditional, ["execution_id", "outcome", "scan"]),
    RUNTIME_FILTER_ROW_GROUP_PRUNED => ("NOVAROCKS_RUNTIME_FILTER_ROW_GROUP_PRUNED", Reader, Observation(ReaderMarker), ["checkpoint", "row_group_ordinal", "scheduled_split_sequence_id"]),
    NODE_EXECUTION_ABORT_APPLIED => ("NOVAROCKS_NODE_EXECUTION_ABORT_APPLIED", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator"]),
    NODE_EXECUTION_RELEASE_ACK_HELD => ("NOVAROCKS_NODE_EXECUTION_RELEASE_ACK_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    NODE_EXECUTION_CLEANUP_HELD => ("NOVAROCKS_NODE_EXECUTION_CLEANUP_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    NODE_EXECUTION_RELEASE_ACK_DROPPED => ("NOVAROCKS_NODE_EXECUTION_RELEASE_ACK_DROPPED", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    TASK_FINAL_COUNTERS_HELD => ("NOVAROCKS_TASK_FINAL_COUNTERS_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    NODE_EXECUTION_RUNTIME_FILTER_SEAL_HELD => ("NOVAROCKS_NODE_EXECUTION_RUNTIME_FILTER_SEAL_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    FINAL_NODE_EXECUTION_READ_HELD => ("NOVAROCKS_FINAL_NODE_EXECUTION_READ_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    NODE_EXECUTION_HEADER_BEFORE_WORKER_HELD => ("NOVAROCKS_NODE_EXECUTION_HEADER_BEFORE_WORKER_HELD", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    NODE_EXECUTION_EARLY_ABORT_ACCEPTED => ("NOVAROCKS_NODE_EXECUTION_EARLY_ABORT_ACCEPTED", NodeExecution, FaultInjection, ["execution_id", "backend_index", "token"]),
    TASK_EXCHANGE_OPEN_ACK => ("NOVAROCKS_TASK_EXCHANGE_OPEN_ACK", Coordinator, FaultInjection, ["execution_id", "backend", "operation_id"]),
    NODE_EXECUTION_CLEANUP_SENT => ("NOVAROCKS_NODE_EXECUTION_CLEANUP_SENT", Coordinator, FaultInjection, ["execution_id", "backend", "kind", "wait_ms"]),
    SUBSCRIPTION_CONNECTION_CLOSED => ("NOVAROCKS_SUBSCRIPTION_CONNECTION_CLOSED", NodeExecution, Observation(TaskProtocol), ["connection_id", "peer", "stage", "detail"]),
    NODE_EXECUTION_SUBSCRIPTION => ("NOVAROCKS_NODE_EXECUTION_SUBSCRIPTION", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "generation", "connection_id", "peer", "event"]),
    NODE_EXECUTION_FIRST_BATCH => ("NOVAROCKS_NODE_EXECUTION_FIRST_BATCH", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "tasks", "accepted", "outcome"]),
    NODE_EXECUTION_FINAL_READ => ("NOVAROCKS_NODE_EXECUTION_FINAL_READ", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "event"]),
    NODE_EXECUTION_HEADER_APPLIED => ("NOVAROCKS_NODE_EXECUTION_HEADER_APPLIED", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator"]),
    NODE_EXECUTION_HEADER_CONFLICT => ("NOVAROCKS_NODE_EXECUTION_HEADER_CONFLICT", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator"]),
    NODE_EXECUTION_HEADER_IDEMPOTENT => ("NOVAROCKS_NODE_EXECUTION_HEADER_IDEMPOTENT", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator"]),
    NODE_EXECUTION_ABANDONED => ("NOVAROCKS_NODE_EXECUTION_ABANDONED", NodeExecution, Observation(NodeExecutionLifecycle), ["backend", "close_epoch", "execution_id", "coordinator"]),
    NODE_EXECUTION_TERMINATION_COMPLETED => ("NOVAROCKS_NODE_EXECUTION_TERMINATION_COMPLETED", NodeExecution, Observation(NodeExecutionLifecycle), ["backend", "cause", "close_epoch", "execution_id", "coordinator"]),
    TASK_CONSTANT_IPC_RECORD => ("NOVAROCKS_TASK_CONSTANT_IPC_RECORD", Task, Observation(TaskProtocol), ["backend", "body_bytes", "execution_id", "fragment", "pool_id", "retained_bytes", "rows", "stage", "task"]),
    COORDINATOR_FROZEN_LIMIT => ("NOVAROCKS_COORDINATOR_FROZEN_LIMIT", Coordinator, Unconditional, ["delivery", "destination_fragment", "destination_node", "edge", "fragment", "node_id", "offset", "phase", "plan_version", "root", "row_limit", "sequence", "token"]),
    TASK_PREPARED_LIMIT => ("NOVAROCKS_TASK_PREPARED_LIMIT", Task, Observation(TaskProtocol), ["backend", "edge", "execution_id", "fragment", "input_node", "node_id", "offset", "phase", "plan_version", "root", "row_limit", "scope", "sequence", "stage", "task"]),
    TASK_VALUES_BACKING => ("NOVAROCKS_TASK_VALUES_BACKING", Task, Observation(TaskProtocol), ["backend", "backing", "columns", "execution_id", "fragment", "node_id", "retained_bytes", "rows", "stage", "task"]),
    TASK_VALUES_SOURCE => ("NOVAROCKS_TASK_VALUES_SOURCE", Task, Observation(TaskProtocol), ["backend", "column", "execution_id", "first_ordinal", "fragment", "length", "node_id", "pool_id", "stage", "task"]),
    TASK_VALUES_CAST_SOURCE => ("NOVAROCKS_TASK_VALUES_CAST_SOURCE", Task, Observation(TaskProtocol), ["backend", "column", "execution_id", "first_ordinal", "fragment", "length", "node_id", "pool_id", "stage", "task"]),
    TASK_CREATE_ACK_DROPPED => ("NOVAROCKS_TASK_CREATE_ACK_DROPPED", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    TASK_CREATE_APPLIED => ("NOVAROCKS_TASK_CREATE_APPLIED", Task, Observation(TaskProtocol), ["backend", "execution_id", "stage", "task"]),
    TASK_CREATE_BEFORE_WORKER_HELD => ("NOVAROCKS_TASK_CREATE_BEFORE_WORKER_HELD", Task, FaultInjection, ["backend_index", "execution_id", "outbound_edges", "process_id", "stage", "task", "token"]),
    TASK_CREATE_IDEMPOTENT => ("NOVAROCKS_TASK_CREATE_IDEMPOTENT", Task, Observation(TaskProtocol), ["backend", "execution_id", "stage", "task"]),
    TASK_CREATE_RECEIPT_FOREIGN_TASK => ("NOVAROCKS_TASK_CREATE_RECEIPT_FOREIGN_TASK", Task, FaultInjection, ["backend_index", "execution_id", "foreign_task", "stage", "task", "token"]),
    TASK_CREATE_REJECTED_AFTER_APPLY => ("NOVAROCKS_TASK_CREATE_REJECTED_AFTER_APPLY", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    TASK_DYNAMIC_FILTER_ADVERTISED => ("NOVAROCKS_TASK_DYNAMIC_FILTER_ADVERTISED", Reader, Observation(ReaderMarker), ["channel", "execution_id", "stage", "task", "version"]),
    NODE_WRITER_PANIC => ("NOVAROCKS_NODE_WRITER_PANIC", NodeExecution, FaultInjection, ["node_execution", "operation"]),
    NODE_RESOURCES_RETIRED => ("NOVAROCKS_NODE_RESOURCES_RETIRED", NodeExecution, Unconditional, ["query_high", "query_low", "attempt", "backend"]),
    REJECTED_REQUEST_DISPOSED => ("NOVAROCKS_REJECTED_REQUEST_DISPOSED", NodeExecution, Unconditional, ["node_execution", "operation", "kind", "job"]),
    REJECTED_REQUEST_JOINED => ("NOVAROCKS_REJECTED_REQUEST_JOINED", NodeExecution, Unconditional, ["node_execution", "operation", "kind", "job"]),
    NODE_EXECUTION_HEADER_ACK_DROPPED => ("NOVAROCKS_NODE_EXECUTION_HEADER_ACK_DROPPED", NodeExecution, FaultInjection, ["backend_index", "execution_id", "token"]),
    NODE_EXECUTION_HEADER_OBSERVED => ("NOVAROCKS_NODE_EXECUTION_HEADER_OBSERVED", NodeExecution, FaultInjection, ["backend_index", "execution_id", "process_id", "token"]),
    TASK_EXECUTION_FAILURE_AFTER_VISIBLE_PREFIX_ACCEPTED => ("NOVAROCKS_TASK_EXECUTION_FAILURE_AFTER_VISIBLE_PREFIX_ACCEPTED", Task, FaultInjection, ["accepted_consumed", "backend", "execution_id", "stage", "task", "token"]),
    TASK_EXECUTION_FAILURE_INJECTED => ("NOVAROCKS_TASK_EXECUTION_FAILURE_INJECTED", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    FAILED_TASK_FINAL_COUNTERS_HELD => ("NOVAROCKS_FAILED_TASK_FINAL_COUNTERS_HELD", Task, FaultInjection, ["backend", "execution_id", "stage", "task", "token", "version"]),
    TASK_DRIVER_GROUP_STOPPED => ("NOVAROCKS_TASK_DRIVER_GROUP_STOPPED", Task, Observation(TaskProtocol), ["execution_id", "stage", "task", "backend", "drivers"]),
    TASK_USAGE_SAMPLED => ("NOVAROCKS_TASK_USAGE_SAMPLED", Task, Observation(TaskProtocol), ["backend", "execution_id", "stage", "task", "source", "version", "cpu_ns", "input_bytes", "written_bytes", "network_bytes", "processed_rows", "total_drivers", "queued_drivers", "running_drivers", "blocked_drivers", "completed_drivers", "memory_waiting", "user_memory", "scheduled_ns", "read_ns", "input_rows", "network_rows", "processed_bytes", "output_rows", "output_bytes", "written_rows", "logical_written_bytes"]),
    TASK_USAGE_ACCEPTED => ("NOVAROCKS_TASK_USAGE_ACCEPTED", Coordinator, Observation(TaskProtocol), ["backend", "execution_id", "stage", "task", "source", "version", "cpu_ns", "input_bytes", "written_bytes", "network_bytes", "processed_rows", "total_drivers", "queued_drivers", "running_drivers", "blocked_drivers", "completed_drivers", "memory_waiting", "user_memory", "scheduled_ns", "read_ns", "input_rows", "network_rows", "processed_bytes", "output_rows", "output_bytes", "written_rows", "logical_written_bytes", "token", "session_key", "statement_generation", "cpu_ms", "total_bytes", "batch", "selected"]),
    STATEMENT_USAGE_RETURNED => ("NOVAROCKS_STATEMENT_USAGE_RETURNED", Coordinator, Observation(TaskProtocol), ["token", "session_key", "statement_generation", "cpu_ms", "total_bytes"]),
    ADMISSION_MEMORY => ("NOVAROCKS_ADMISSION_MEMORY", Coordinator, Observation(TaskProtocol), ["token", "session_key", "statement_generation", "event"]),
    ADMISSION_QUOTA => ("NOVAROCKS_ADMISSION_QUOTA", Coordinator, Observation(TaskProtocol), ["token", "session_key", "statement_generation", "request_id", "sequence", "event", "at_ns", "boundary_seconds", "depth", "running", "queued", "hard_concurrency", "effective_concurrency", "cpu_blocked", "scan_blocked", "concurrency_full", "spent_cpu_ms", "spent_bytes", "soft_cpu_ms", "hard_cpu_ms", "hard_bytes", "cpu_rate", "scan_rate", "cpu_ms", "total_bytes", "previous_cpu_ms", "previous_bytes", "delta_cpu_ms", "delta_bytes"]),
    TASK_FINAL_COUNTERS_OBSERVED => ("NOVAROCKS_TASK_FINAL_COUNTERS_OBSERVED", Task, Unconditional, ["backend", "execution_id", "stage", "task", "version"]),
    TASK_PREPARED_CLIENT_ROOT => ("NOVAROCKS_TASK_PREPARED_CLIENT_ROOT", Task, Observation(TaskProtocol), ["backend", "execution_id", "stage", "task"]),
    TASK_RPC_INTERVAL => ("NOVAROCKS_TASK_RPC_INTERVAL", Task, Observation(TaskProtocol), ["backend", "execution_id", "method", "start_ns", "end_ns"]),
    SORT_SEGMENTS_RETAINED => ("NOVAROCKS_SORT_SEGMENTS_RETAINED", Task, Observation(TaskProtocol), ["execution_id", "rows", "segments", "task_key"]),
    TASK_OPERATOR_LANE => ("NOVAROCKS_TASK_OPERATOR_LANE", Task, Observation(TaskProtocol), ["backend", "dop", "driver", "execution_id", "input_rows", "node", "operator", "ordinal", "output_rows", "pipeline", "stage", "task"]),
    TASK_PREPARED_DOP => ("NOVAROCKS_TASK_PREPARED_DOP", Task, Observation(TaskProtocol), ["backend", "dop", "execution_id", "stage", "task", "task_key"]),
    NODE_EXECUTION_RELEASE_APPLIED => ("NOVAROCKS_NODE_EXECUTION_RELEASE_APPLIED", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator"]),
    NODE_EXECUTION_RUNTIME_FILTERS_SEALED => ("NOVAROCKS_NODE_EXECUTION_RUNTIME_FILTERS_SEALED", NodeExecution, Observation(TaskProtocol), ["backend", "execution_id", "coordinator", "runtime_filter"]),
    TASK_RUNTIME_FILTER_FEEDBACK_CONTRACT_DIGEST_CORRUPT => ("NOVAROCKS_TASK_RUNTIME_FILTER_FEEDBACK_CONTRACT_DIGEST_CORRUPT", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    TASK_RUNTIME_FILTER_FEEDBACK_FOREIGN_ATTEMPT => ("NOVAROCKS_TASK_RUNTIME_FILTER_FEEDBACK_FOREIGN_ATTEMPT", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    TASK_RUNTIME_FILTER_FEEDBACK_UNAVAILABLE => ("NOVAROCKS_TASK_RUNTIME_FILTER_FEEDBACK_UNAVAILABLE", Task, FaultInjection, ["backend_index", "execution_id", "stage", "task", "token"]),
    ICEBERG_EQUALITY_INDEX => ("NOVAROCKS_ICEBERG_EQUALITY_INDEX", Reader, Observation(ReaderMarker), ["execution_id", "attempt", "task", "plan_node", "group", "decode", "phase", "ready", "blocks", "payload"]),
    TASK_SPLIT_QUEUE_OFFER => ("NOVAROCKS_TASK_SPLIT_QUEUE_OFFER", Reader, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items"]),
    TASK_SPLIT_QUEUE_DEQUEUE => ("NOVAROCKS_TASK_SPLIT_QUEUE_DEQUEUE", Reader, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items"]),
    TASK_SPLIT_QUEUE_CLOSE => ("NOVAROCKS_TASK_SPLIT_QUEUE_CLOSE", Reader, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items"]),
    TASK_SPLIT_PLACEMENT => ("NOVAROCKS_TASK_SPLIT_PLACEMENT", Coordinator, Observation(ReaderMarker), ["token", "execution_id", "backend", "stage", "task", "attempt", "plan_node", "fragment", "ordinal", "catalog", "range_key", "next", "chosen", "targets"]),
    TASK_SPLIT_WINDOW_SEND => ("NOVAROCKS_TASK_SPLIT_WINDOW_SEND", Coordinator, Observation(ReaderMarker), ["token", "execution_id", "backend", "stage", "task", "attempt", "plan_node", "quote_bytes", "retained_bytes", "suffix", "used_weight"]),
    TASK_SPLIT_WINDOW_WIRE => ("NOVAROCKS_TASK_SPLIT_WINDOW_WIRE", Coordinator, Observation(ReaderMarker), ["token", "execution_id", "backend", "stage", "task", "attempt", "plan_node", "operation", "fingerprint", "request_bytes"]),
    TASK_MEMORY_HOLD => ("NOVAROCKS_TASK_MEMORY_HOLD", Task, FaultInjection, ["token", "process", "execution_id", "stage", "task", "operator", "phase", "point", "bytes", "q", "f", "e", "query_bytes", "query_growth", "task_bytes", "pending", "restricted", "backing", "backing_bytes", "sequence", "extended", "at_ns"]),
    TASK_SPLIT_CONSUMPTION_HOLD => ("NOVAROCKS_TASK_SPLIT_CONSUMPTION_HOLD", Task, FaultInjection, ["token", "stage", "task", "plan_node", "phase"]),
    TASK_SPLIT_WINDOW_PAUSE => ("NOVAROCKS_TASK_SPLIT_WINDOW_PAUSE", Coordinator, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items", "used_weight", "pending_items", "pending_bytes", "suffix"]),
    TASK_SPLIT_WINDOW_ADOPT => ("NOVAROCKS_TASK_SPLIT_WINDOW_ADOPT", Coordinator, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items"]),
    TASK_SPLIT_WINDOW_RESUME => ("NOVAROCKS_TASK_SPLIT_WINDOW_RESUME", Coordinator, Observation(ReaderMarker), ["task", "attempt", "plan_node", "queued_bytes", "queued_items", "used_weight", "pending_items", "pending_bytes", "suffix"]),
    TASK_SPLIT_ASSIGNMENT_ACCEPTED => ("NOVAROCKS_TASK_SPLIT_ASSIGNMENT_ACCEPTED", Reader, Observation(ReaderMarker), ["accepted_through", "duplicate", "enqueued", "execution_id", "plan_node", "task_key"]),
    TASK_SPLIT_ASSIGNMENT_DUPLICATE => ("NOVAROCKS_TASK_SPLIT_ASSIGNMENT_DUPLICATE", Reader, Observation(ReaderMarker), ["duplicate", "duplicate_splits_skipped", "execution_id", "plan_node", "task_key"]),
    TASK_SPLIT_NO_MORE => ("NOVAROCKS_TASK_SPLIT_NO_MORE", Reader, Observation(ReaderMarker), ["execution_id", "plan_node", "task_key"]),
    TASK_STATUS_FOREIGN_PROCESS => ("NOVAROCKS_TASK_STATUS_FOREIGN_PROCESS", Task, FaultInjection, ["backend", "backend_index", "execution_id", "foreign_backend", "stage", "task", "token"]),
    TASK_STATUS_SUBSCRIPTION_RECOVERED => ("NOVAROCKS_TASK_STATUS_SUBSCRIPTION_RECOVERED", Task, FaultInjection, ["backend_index", "execution_id", "token", "dropped_generation", "generation"]),
    TASK_STATUS_SUBSCRIPTION_DROPPED => ("NOVAROCKS_TASK_STATUS_SUBSCRIPTION_DROPPED", Task, FaultInjection, ["backend_index", "execution_id", "token"]),
    TASK_TERMINAL_RETAINED => ("NOVAROCKS_TASK_TERMINAL_RETAINED", Task, Observation(TaskProtocol), ["backend", "execution_id", "stage", "state", "task"]),
    TASK_UPDATE_TERMINAL_ACK_DROPPED => ("NOVAROCKS_TASK_UPDATE_TERMINAL_ACK_DROPPED", Task, FaultInjection, ["backend_index", "execution_id", "token"]),
    WRITER_DIAGNOSTIC => ("NOVAROCKS_WRITER_DIAGNOSTIC", Writer, Observation(ExchangeSnapshot), ["aborting", "attempt", "block_epoch", "builder_bytes", "closing", "consumer", "contributors", "core_next", "counts", "current_generation", "cursor", "dest_node", "driver_id", "emitted", "end_sent", "event", "exiting", "expected", "failed", "finish_counted", "finished", "finishing", "frozen_generation", "generation", "generations", "input_slots", "last_driver", "node", "peak_bytes", "query_memory_limit_per_node", "output_claimed", "pending_chunks", "pending_payloads", "query_generation", "reason", "receiver_occupied", "reduction", "remaining", "remaining_drivers", "retained_rows", "retained_text", "sender_state", "service", "sink", "slot", "source", "summary_end", "summary_wait", "task", "task_key", "work_account", "work_limit", "writer_end", "writer_pending"]),
}

pub fn markers() -> &'static [ObservationMarker] {
    MARKERS
}

pub fn lookup(name: &str) -> Option<&'static ObservationMarker> {
    markers().iter().find(|marker| marker.name == name)
}
