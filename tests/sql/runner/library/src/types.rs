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

use crate::sql_error_codes::SqlErrorPhase;
use crate::suite_manifest::SuiteManifest;
pub use novarocks_dev_controls::QueryLifecycleFaultKind;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLifecycleFaultDirective {
    pub kind: QueryLifecycleFaultKind,
    pub be_index: usize,
}

/// A runner-owned BE process fault released only after the coordinator reaches a
/// stable lifecycle barrier. The phase trigger is deliberately separate from
/// the BE action: the coordinator owns the phase marker while the harness owns
/// process lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KillBeAtLifecyclePhaseDirective {
    pub be_index: usize,
    pub phase: QueryLifecyclePhase,
}

/// A runner-owned BE process kill released once a runner-owned BE log shows a
/// new matching line.
///
/// Protocol-neutral by construction: the case names the execution point it
/// wants the process to disappear at, rather than a coordinator phase whose
/// marker belongs to one protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KillBeAfterBeLogDirective {
    pub be_index: usize,
    pub pattern: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryLifecycleStructuredAssertion {
    /// Runtime Filter facts are asserted from the typed query-terminal
    /// projection supplied by the cluster harness, never from profile text.
    pub runtime_filter_availability: Option<RuntimeFilterAvailabilityExpectation>,
    pub runtime_filter_details: Vec<RuntimeFilterDetailExpectation>,
    pub runtime_filter_totals_at_least: Vec<RuntimeFilterTotalAtLeastExpectation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterAvailabilityExpectation {
    Available,
}

impl RuntimeFilterAvailabilityExpectation {
    pub fn parse(value: &str) -> Option<Self> {
        (value == "available").then_some(Self::Available)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterDetailExpectation {
    CompletedChannel,
    AcceptedProducer,
    SentAckedTransport,
    DeliveredConsumer,
    DeliveredAppliedConsumer,
}

impl RuntimeFilterDetailExpectation {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "completed-channel" => Some(Self::CompletedChannel),
            "accepted-producer" => Some(Self::AcceptedProducer),
            "sent-acked-transport" => Some(Self::SentAckedTransport),
            "delivered-consumer" => Some(Self::DeliveredConsumer),
            "delivered-applied-consumer" => Some(Self::DeliveredAppliedConsumer),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CompletedChannel => "completed-channel",
            Self::AcceptedProducer => "accepted-producer",
            Self::SentAckedTransport => "sent-acked-transport",
            Self::DeliveredConsumer => "delivered-consumer",
            Self::DeliveredAppliedConsumer => "delivered-applied-consumer",
        }
    }

    pub const fn valid_names() -> &'static str {
        "completed-channel, accepted-producer, sent-acked-transport, delivered-consumer, delivered-applied-consumer"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterTotalMetric {
    ChannelCount,
    ChannelCompletedCount,
    ProducerStreamCount,
    ProducerAcceptedCount,
    TransportRouteCount,
    TransportSentCount,
    TransportAckedCount,
    ConsumerCount,
    ConsumerRowEvaluations,
    ConsumerInputRows,
    ConsumerOutputRows,
}

impl RuntimeFilterTotalMetric {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "channel_count" => Some(Self::ChannelCount),
            "channel_completed_count" => Some(Self::ChannelCompletedCount),
            "producer_stream_count" => Some(Self::ProducerStreamCount),
            "producer_accepted_count" => Some(Self::ProducerAcceptedCount),
            "transport_route_count" => Some(Self::TransportRouteCount),
            "transport_sent_count" => Some(Self::TransportSentCount),
            "transport_acked_count" => Some(Self::TransportAckedCount),
            "consumer_count" => Some(Self::ConsumerCount),
            "consumer_row_evaluations" => Some(Self::ConsumerRowEvaluations),
            "consumer_input_rows" => Some(Self::ConsumerInputRows),
            "consumer_output_rows" => Some(Self::ConsumerOutputRows),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChannelCount => "channel_count",
            Self::ChannelCompletedCount => "channel_completed_count",
            Self::ProducerStreamCount => "producer_stream_count",
            Self::ProducerAcceptedCount => "producer_accepted_count",
            Self::TransportRouteCount => "transport_route_count",
            Self::TransportSentCount => "transport_sent_count",
            Self::TransportAckedCount => "transport_acked_count",
            Self::ConsumerCount => "consumer_count",
            Self::ConsumerRowEvaluations => "consumer_row_evaluations",
            Self::ConsumerInputRows => "consumer_input_rows",
            Self::ConsumerOutputRows => "consumer_output_rows",
        }
    }

    pub const fn valid_names() -> &'static str {
        "channel_count, channel_completed_count, producer_stream_count, producer_accepted_count, transport_route_count, transport_sent_count, transport_acked_count, consumer_count, consumer_row_evaluations, consumer_input_rows, consumer_output_rows"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterTotalAtLeastExpectation {
    pub metric: RuntimeFilterTotalMetric,
    pub value: u64,
}

#[derive(Debug, Clone)]
pub struct SuiteConfig {
    pub name: String,
    pub sql_dir: PathBuf,
    pub result_dir: Option<PathBuf>,
    pub sql_glob: String,
    pub default_catalog: String,
    pub auto_case_db: bool,
    pub verify_default: bool,
    pub init_sql: Option<PathBuf>,
    pub cleanup_sql: Option<PathBuf>,
    pub manifest: SuiteManifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ImvStatelessLevel {
    Baseline,
    Package,
    Provenance,
}

impl ImvStatelessLevel {
    /// Render as the string form expected by the server-side
    /// `novarocks_imv_stateless_rebuild` procedure's `level` argument, and
    /// returned (case-insensitively) as its `AvailableLevel` result column.
    pub fn as_sql(&self) -> &'static str {
        match self {
            ImvStatelessLevel::Baseline => "baseline",
            ImvStatelessLevel::Package => "package",
            ImvStatelessLevel::Provenance => "provenance",
        }
    }
}

/// One `novarocks_mv_resume_management` declaration, made the way an operator
/// makes it.
///
/// The challenge and the isolated incarnation are only knowable at run time,
/// from the status this process just issued, so a case cannot spell them out.
/// The directive reads them back and then runs the real command; it invents
/// nothing the operator would not have typed.
#[derive(Debug, Clone)]
pub struct MvResumeManagementDirective {
    pub mv: String,
    pub catalog: String,
    pub database: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImvStatelessDirective {
    pub mv: String,
    pub level: ImvStatelessLevel,
    /// Catalog that hosts the `system.novarocks_imv_stateless_rebuild`
    /// procedure and the target MV. Defaults to `ice` when unset, so
    /// Cases that use their fixture's default catalog can omit it (e.g.
    /// `mv_ice_${uuid0}`) must set it explicitly.
    pub catalog: Option<String>,
}

/// Exact protocol fields from one submitted SQL statement, independent of its message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrinoErrorExpectation {
    pub name: String,
    pub error_type: String,
    /// One-based terminal statement ordinal. Omitted for a single statement.
    pub statement_ordinal: Option<NonZeroUsize>,
}

impl TrinoErrorExpectation {
    pub(crate) fn statement_count(&self) -> usize {
        self.statement_ordinal.unwrap_or(NonZeroUsize::MIN).get()
    }

    pub(crate) fn validate_statement_count(&self, count: usize) -> anyhow::Result<()> {
        if let Some(ordinal) = self.statement_ordinal {
            anyhow::ensure!(
                count == ordinal.get(),
                "@expect_trino_error ordinal {ordinal} must identify the last executable SQL statement (found {count})"
            );
        } else {
            anyhow::ensure!(
                count == 1,
                "@expect_trino_error requires exactly one executable SQL statement"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum UpdateCountExpectation {
    Counted(u64),
    NoCount,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergViewFixtureEndpoint {
    Rest,
    RestMv,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergViewFixtureSample {
    TrinoMv,
    SparkMv,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergViewFixtureTarget {
    pub catalog: Option<String>,
    pub namespace: String,
    pub view: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergViewFixtureDirective {
    pub endpoint: IcebergViewFixtureEndpoint,
    pub target: IcebergViewFixtureTarget,
    pub sample: IcebergViewFixtureSample,
    pub storage_table: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IcebergViewFixtureAssertion {
    InstalledOnStepOrOnlyFixture,
    Named(IcebergViewFixtureTarget),
}

#[derive(Debug, Default, Clone)]
pub struct QueryMeta {
    pub order_sensitive: Option<bool>,
    pub float_epsilon: Option<f64>,
    pub db: Option<String>,
    pub expect_error: Option<String>,
    pub expect_trino_error: Option<TrinoErrorExpectation>,
    pub expect_update_count: Option<UpdateCountExpectation>,
    pub expect_error_code: Option<String>,
    pub expect_sql_code: Option<String>,
    pub expect_sql_phase: Option<SqlErrorPhase>,
    pub expect_error_at: Option<SqlErrorLocation>,
    pub expect_error_tier: Option<SqlErrorTier>,
    /// Declarative NovaRocks-only syntax label. It is consumed only by the
    /// extension-manifest listing path and never changes execution behavior.
    pub nova_extension: Option<String>,
    pub query_stats_contract: Option<crate::query_stats_contract::QueryStatsContract>,
    pub statement_stats: Vec<crate::statement_stats_directive::StatementStatsDirective>,
    pub statement_detail: Vec<crate::statement_detail_directive::StatementDetailDirective>,
    pub result_contains: Vec<String>,
    pub result_contains_any: Vec<String>,
    pub result_not_contains: Vec<String>,
    /// Exact `column=value` cells selecting the rows a step owns.
    ///
    /// A substring of the whole output cannot say which row produced it, so
    /// on a shared server a row left by another case satisfies it just as
    /// well. A row assertion first binds to the rows this case is
    /// responsible for, then asserts on those rows only.
    pub result_rows_where: Vec<(String, String)>,
    /// Exact number of rows `result_rows_where` must select.
    pub result_rows_count: Option<usize>,
    /// Exact `column=value` cells every selected row must carry.
    pub result_rows_expect: Vec<(String, String)>,
    pub explain_contains: Vec<String>,
    pub explain_not_contains: Vec<String>,
    pub normalize_explain_timing: bool,
    pub tags: Vec<String>,
    pub skip_result_check: bool,
    /// A teardown step, run even after an earlier step failed.
    ///
    /// A case that fails part way through has still created whatever it
    /// created, and in a suite where every case attaches its own catalog onto
    /// one shared warehouse, what it leaves behind is adopted by the next
    /// case's attachment and fails that case too. So a marked step runs on the
    /// way out regardless; it cannot rescue the verdict, and its own failure
    /// is reported without changing it.
    pub cleanup: bool,
    pub retry_count: Option<usize>,
    pub retry_interval_ms: Option<u64>,
    pub kill_be_index: Option<usize>,
    pub heartbeat_delay_ms: Option<u64>,
    pub restart_be_delay_ms: Option<u64>,
    /// Restart the runner-owned coordinator after this statement has succeeded.
    /// This is intentionally a post-statement control-plane failure, not a
    /// query-lifecycle injection, so durable background work can be recovered.
    pub restart_fe_after_step: bool,
    /// Kill the original runner-owned coordinator after this statement completes,
    /// observe its exit, and launch its successor.
    pub kill_fe_after_step: bool,
    /// One runner-owned, coordinator-only connector-cleanup fault token.
    pub cleanup_fault: Option<String>,
    /// One bounded runner-owned fault for the next matching standard Iceberg
    /// REST publication request. The SQL case never names an operation id.
    pub publication_catalog_fault: Option<PublicationCatalogFaultDirective>,
    /// Optional exact REST target, resolved with this case's original namespace mapping.
    pub publication_catalog_fault_target: Option<PublicationCatalogFaultTarget>,
    /// Optional arm cut; absence retains the original before-statement timing.
    pub publication_catalog_fault_timing: Option<PublicationCatalogFaultTiming>,
    /// Exact REST table and actor for a server-side post-requirements hold.
    pub publication_service_hold: Option<PublicationServiceHoldDirective>,
    /// One cross-engine shell command executed after a runner proxy or real
    /// REST service publication hold has been reached. This stays separate
    /// from the primary SQL so the runner establishes exact OCC order without
    /// sleeps.
    pub publication_catalog_concurrent_shell: Option<String>,
    /// Kill and restart FE after an MV lake publication is known committed but
    /// before the Accelerator projector can CAS its local projection.
    pub kill_fe_after_mv_known_committed_before_projector_cas: bool,
    /// Replace one BE process after its task-protocol `EstablishParticipation`
    /// has been applied.
    pub restart_be_after_establish_participation_index: Option<usize>,
    /// Execute KILL QUERY after a new matching line is observed in a runner-owned BE log.
    pub cancel_query_after_be_log_contains: Option<String>,
    /// Kill one BE after a new matching line is observed in a runner-owned BE
    /// log.
    pub kill_be_after_be_log_contains: Option<KillBeAfterBeLogDirective>,
    /// Kill and restart FE after a new matching line is observed in a
    /// runner-owned BE log.
    ///
    /// Protocol-neutral for the same reason as
    /// `cancel_query_after_be_log_contains`: the case names the point it wants
    /// the coordinator to die at, instead of a phase whose marker belongs to
    /// one protocol.
    pub kill_fe_after_be_log_contains: Option<String>,
    /// Inject a second valid-but-different participant snapshot at FE ingress
    /// before ACK, proving same-identity conflicts fail closed.
    pub terminal_snapshot_conflict_be_index: Option<usize>,
    /// One RFO-8R2 owner-local lifecycle fault. The first field names the
    /// stable arm and the second scopes it to one runner-owned BE.
    pub query_lifecycle_fault: Option<QueryLifecycleFaultDirective>,
    /// All explicitly configured RFO-8R2 owner-local lifecycle faults. The
    /// legacy scalar remains for existing programmatic callers and for the
    /// primary BE-log token, while parsed SQL directives populate this list.
    pub query_lifecycle_faults: Vec<QueryLifecycleFaultDirective>,
    /// Keep the selected ACK-drop input unconsumed until its exact live replay.
    pub task_update_replay_barrier: Option<bool>,
    /// Typed outcome/source assertion for RFO-8R2 resilience cases. It is
    /// intentionally separate from `expect_error` and log assertions.
    pub query_lifecycle_structured_assertion: Option<QueryLifecycleStructuredAssertion>,
    pub kill_query_at_lifecycle_phase: Option<QueryLifecyclePhase>,
    /// Kill one BE only after FE has retained an immutable participant outcome
    /// for the requested lifecycle phase.
    pub kill_be_at_lifecycle_phase: Option<KillBeAtLifecyclePhaseDirective>,
    /// Before this step, resolve a REST-catalog table and write one real,
    /// deliberately unreferenced MinIO object below its data directory.
    pub iceberg_orphan_fixture: Option<String>,
    /// After this step, assert that the fixture object for `iceberg_orphan_fixture`
    /// is absent. This keeps the object-store assertion outside SQL result text.
    pub iceberg_orphan_fixture_absent: bool,
    /// Install an independent Iceberg REST view before executing the step.
    pub iceberg_view_fixture: Option<IcebergViewFixtureDirective>,
    /// Check the original view version and storage-table after the step.
    pub iceberg_view_fixture_unchanged: Option<IcebergViewFixtureAssertion>,
    /// After the step SQL executes (verify mode), assert the named MV's
    /// incremental contents equal a full recompute derived by running the MV's
    /// persisted definition (from `system.metadata.materialized_views`) directly
    /// against its base tables. Value is the MV name, qualified by the step/case db.
    pub imv_equivalence_check: Option<String>,
    /// After the step SQL executes (verify mode), assert that the named MV
    /// can be rebuilt statelessly at the requested fidelity level (default
    /// `Package`) — i.e. its lake-metadata is sufficient to reproduce
    /// current contents without relying on in-process incremental state.
    pub imv_stateless_rebuild: Option<ImvStatelessDirective>,
    /// Test-only destructive Accelerator wipe followed immediately by a
    /// runner-owned cold FE restart. This is intentionally distinct from the
    /// in-process `full` stateless rebuild check.
    pub imv_accelerator_wipe_restart: Option<ImvStatelessDirective>,
    /// Retire a target's management barrier the way an operator does: read the
    /// status this process issues, then declare the incarnation it names
    /// isolated. It asserts the barrier was there, so a case cannot pass by
    /// resuming a target nothing had closed.
    pub mv_resume_management: Option<MvResumeManagementDirective>,
    /// Inspect the isolated REST target after publication and prove that every
    /// retained publication resolves B/D/L in current properties; count carried
    /// slot snapshots separately and reject document sidecar objects.
    pub mv_rest_document_graph: Option<String>,
    /// Explicit finite logical attempt ordinals authorized for Execution observation.
    /// None preserves the single first-actual observation grant. These slots
    /// neither authorize faults nor change the query's recovery policy/budget.
    pub execution_observation_attempts: Option<Vec<u64>>,
    /// Require a substring to occur in at least one runner-owned BE log.
    pub be_log_contains: Vec<String>,
    /// Reject a substring if it occurs in any runner-owned BE log after this step began.
    pub be_log_not_contains: Vec<String>,
    /// Require the total non-overlapping substring count across all BE logs.
    pub be_log_count_at_least: Vec<(String, usize)>,
    /// Require a substring to appear in at least this many distinct BE logs.
    pub be_log_be_count_at_least: Vec<(String, usize)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlErrorLocation {
    pub line: usize,
    pub column: usize,
}

impl SqlErrorLocation {
    pub fn parse(value: &str) -> Option<Self> {
        let (line, column) = value.split_once(':')?;
        let line = line.parse::<usize>().ok()?;
        let column = column.parse::<usize>().ok()?;
        (line > 0 && column > 0).then_some(Self { line, column })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlErrorTier {
    Drift,
    Target,
}

impl SqlErrorTier {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "drift" => Some(Self::Drift),
            "target" => Some(Self::Target),
            _ => None,
        }
    }
}

pub use novarocks_cluster_harness::QueryLifecyclePhase;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationCatalogAction {
    StageCreate,
    TableCommit,
    NamespaceList,
    TableLoad,
}

impl PublicationCatalogAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StageCreate => "stage-create",
            Self::TableCommit => "table-commit",
            Self::NamespaceList => "namespace-list",
            Self::TableLoad => "table-load",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationCatalogFault {
    BeforeDispatch,
    /// Answer the matching REST request with HTTP 403 without forwarding it,
    /// so the server definitely rejected it before any side effect.
    BeforeDispatchForbidden,
    /// Hold before forwarding the matching REST request, run the SQL case's
    /// cross-engine companion, then forward the original request. This freezes
    /// the NovaRocks attempt before the companion advances the Iceberg table.
    BeforeDispatchHoldForConcurrentShell,
    /// Hold before the matching request is forwarded to the REST server, so
    /// the server cannot have started requirement validation. The concurrent
    /// actor then advances the table before the original request is released.
    BeforeRequirementCheckHoldForConcurrentShell,
    AfterCommitBeforeResponse,
    /// Lose the successful response and withhold exact readback until release.
    AfterCommitBeforeResponseHideTableLoad,
    /// Hold the downstream-successful response until the runner has killed
    /// the coordinator while the issuing statement is still in flight.
    AfterCommitHoldForCoordinatorKill,
    /// Fail exactly one standard namespace enumeration read.
    IncompleteDiscovery,
    /// Return malformed bytes for exactly one standard table package read.
    CorruptPackage,
}

impl PublicationCatalogFault {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeDispatch => "before-dispatch",
            Self::BeforeDispatchForbidden => "before-dispatch-forbidden",
            Self::BeforeDispatchHoldForConcurrentShell => {
                "before-dispatch-hold-for-concurrent-shell"
            }
            Self::BeforeRequirementCheckHoldForConcurrentShell => {
                "before-requirement-check-hold-for-concurrent-shell"
            }
            Self::AfterCommitBeforeResponse => "after-commit-before-response",
            Self::AfterCommitBeforeResponseHideTableLoad => {
                "after-commit-before-response-hide-table-load"
            }
            Self::AfterCommitHoldForCoordinatorKill => "after-commit-hold-for-coordinator-kill",
            Self::IncompleteDiscovery => "incomplete-discovery",
            Self::CorruptPackage => "corrupt-package",
        }
    }

    pub const fn requires_inflight_coordinator_kill(self) -> bool {
        matches!(self, Self::AfterCommitHoldForCoordinatorKill)
    }

    pub const fn requires_concurrent_shell(self) -> bool {
        matches!(
            self,
            Self::BeforeDispatchHoldForConcurrentShell
                | Self::BeforeRequirementCheckHoldForConcurrentShell
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationCatalogFaultDirective {
    pub action: PublicationCatalogAction,
    pub fault: PublicationCatalogFault,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationCatalogFaultTarget {
    Table { namespace: String, table: String },
    MaterializedViewStorage(IcebergViewFixtureTarget),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationCatalogFaultTiming {
    BeforeStatement,
    AfterCoordinatorExit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationServiceActor {
    Sql,
    Shell,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationServiceHoldDirective {
    pub table: String,
    pub actor: PublicationServiceActor,
}

impl QueryMeta {
    pub fn sql_error_tier(&self) -> SqlErrorTier {
        self.expect_error_tier.unwrap_or(SqlErrorTier::Drift)
    }

    pub fn has_error_expectation(&self) -> bool {
        self.expect_trino_error.is_some()
            || self.expect_error.is_some()
            || self.expect_error_code.is_some()
            || self.has_sql_error_assertion()
    }

    pub fn has_sql_error_assertion(&self) -> bool {
        self.expect_sql_code.is_some()
            || self.expect_sql_phase.is_some()
            || self.expect_error_at.is_some()
    }

    pub fn has_be_log_directives(&self) -> bool {
        !self.be_log_contains.is_empty()
            || !self.be_log_not_contains.is_empty()
            || !self.be_log_count_at_least.is_empty()
            || !self.be_log_be_count_at_least.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct SqlStep {
    pub query_number: usize,
    pub sql: String,
    pub meta: QueryMeta,
}

#[derive(Debug, Clone)]
pub struct SqlCase {
    pub expected_variables: HashMap<String, String>,
    pub namespace_rewrites: std::collections::BTreeMap<String, String>,
    pub auto_db: String,
    pub source_file: PathBuf,
    pub case_id: String,
    pub steps: Vec<SqlStep>,
    /// Resolved per-case database names detected from `${case_db}` / `${case_db_N}` placeholders.
    /// Index 0 is the primary (`${case_db}`), subsequent entries are `${case_db_2}`, etc.
    /// Empty when the case does not use per-case database isolation.
    pub case_dbs: Vec<String>,
    /// When true, this case must run sequentially (not in parallel with other cases).
    /// Set by file-level `@sequential = true` metadata or a legacy `-- name: ... @sequential` tag.
    pub sequential: bool,
}

#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub time_zone: String,
    pub host: String,
    pub port: String,
    pub user: String,
    pub catalog: Option<String>,
    pub db: Option<String>,
}

#[derive(Debug, Clone)]
pub struct QueryExecution {
    pub shell_result: Option<crate::golden::Block>,
    pub typed_results: Vec<novarocks_test_trino_client::StatementResult>,
    pub result_statements: Vec<String>,
    pub header: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub text_output: String,
    pub elapsed: Duration,
}

/// One invocation owns every actual attempt. The first three fields are its
/// final summary; prior failures remain in the fourth field after a retry.
#[derive(Debug, Clone)]
pub struct SqlExecutionOutcome(
    pub bool,
    pub Option<QueryExecution>,
    pub String,
    pub Vec<SqlExecutionAttempt>,
);

#[derive(Debug, Clone)]
pub struct SqlExecutionAttempt {
    pub ordinal: usize,
    pub statement_count: usize,
    pub statements: Vec<SqlStatementOutcome>,
    pub local_failures: Vec<String>,
    pub execution: Option<QueryExecution>,
    pub message: String,
    pub succeeded: bool,
}

#[derive(Debug, Clone)]
pub struct SqlStatementOutcome {
    pub ordinal: usize,
    pub sql: String,
    /// A POST was attempted; a missing query id does not prove no remote work.
    pub submission_started: bool,
    pub query_id: Option<String>,
    pub(crate) detail: Option<novarocks_test_trino_client::StatementDetailHandle>,
    pub(crate) terminal_at: Option<u64>,
    pub completed: bool,
    pub result: Option<novarocks_test_trino_client::StatementResult>,
    pub failures: Vec<SqlExecutionFailure>,
}

impl SqlStatementOutcome {
    pub(crate) fn terminal_stats(
        &self,
    ) -> Option<&novarocks_test_trino_client::TerminalStatementStats> {
        self.result
            .as_ref()
            .and_then(|result| result.terminal_stats.as_ref())
            .or_else(|| match self.failures.first()? {
                SqlExecutionFailure::Client(
                    novarocks_test_trino_client::StatementFailure::Trino(error),
                ) => error.terminal_stats.as_deref(),
                _ => None,
            })
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub enum SqlExecutionFailure {
    Client(novarocks_test_trino_client::StatementFailure),
    Local(String),
}

impl SqlExecutionOutcome {
    pub(crate) fn from_attempt(attempt: SqlExecutionAttempt) -> Self {
        Self(
            attempt.succeeded,
            attempt.execution.clone(),
            attempt.message.clone(),
            vec![attempt],
        )
    }

    pub(crate) fn into_summary(self) -> (bool, Option<QueryExecution>, String) {
        (self.0, self.1, self.2)
    }

    pub(crate) fn summary(&self) -> (bool, Option<QueryExecution>, String) {
        (self.0, self.1.clone(), self.2.clone())
    }

    pub(crate) fn final_failures(&self) -> Vec<&SqlExecutionFailure> {
        self.3
            .last()
            .into_iter()
            .flat_map(|attempt| &attempt.statements)
            .flat_map(|statement| &statement.failures)
            .collect()
    }

    pub(crate) fn failure_is_statement(&self) -> bool {
        !self.0
            && self
                .3
                .last()
                .is_some_and(|attempt| attempt.local_failures.is_empty())
            && !self.final_failures().is_empty()
            && self.final_failures().iter().all(|failure| {
                matches!(
                    failure,
                    SqlExecutionFailure::Client(
                        novarocks_test_trino_client::StatementFailure::Trino(_)
                    )
                )
            })
    }

    pub(crate) fn failure_is_only_transport(&self) -> bool {
        !self.0
            && self
                .3
                .last()
                .is_some_and(|attempt| attempt.local_failures.is_empty())
            && matches!(
                self.final_failures().as_slice(),
                [SqlExecutionFailure::Client(
                    novarocks_test_trino_client::StatementFailure::Transport(_)
                )]
            )
    }

    pub(crate) fn evidence(&self) -> serde_json::Value {
        use sha2::Digest;
        serde_json::json!({"succeeded":self.0,"attempts":self.3.iter().map(|attempt| {
            serde_json::json!({"ordinal":attempt.ordinal,"statement_count":attempt.statement_count,
                "succeeded":attempt.succeeded,"local_failures":attempt.local_failures,
                "statements":attempt.statements.iter().map(|statement| serde_json::json!({
                    "ordinal":statement.ordinal,"statement_sha256":format!("{:x}", sha2::Sha256::digest(statement.sql.as_bytes())),
                    "submission_started":statement.submission_started,"query_id":statement.query_id,
                    "completed":statement.completed,"has_result":statement.result.is_some(),
                    "failures":statement.failures})).collect::<Vec<_>>()})
        }).collect::<Vec<_>>()})
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoldenSection {
    pub source: crate::golden::Section,
    pub expanded: crate::golden::Section,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResultSet {
    pub golden: Option<GoldenSection>,
    pub header: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct SuiteHook {
    pub path: PathBuf,
    pub sql: String,
    pub catalog: Option<String>,
    pub db: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct RunnerConfig {
    pub(crate) fixture_names: Option<std::sync::Arc<crate::fixture_context::RunNames>>,
    pub path: Option<PathBuf>,
    pub values: HashMap<String, String>,
    pub cluster: HashMap<String, String>,
    pub(crate) exclusive_fixture: HashMap<String, String>,
    pub(crate) prepared_datasets: BTreeMap<String, BTreeMap<String, PathBuf>>,
    pub(crate) reference_inputs: novarocks_cluster_harness::reference_inputs::ReferenceInputsConfig,
}
