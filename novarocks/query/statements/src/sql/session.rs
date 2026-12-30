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

//! Query-application session state and admitted property projections.
use crate::session_effects::SessionEffects;
use crate::session_error::QueryServiceError;
use crate::session_value::{SessionTimeZone, SessionValue, StatementSessionError};
use crate::statement_workers::WorkerWaitPolicy;
use novarocks_catalog_types::naming::{DEFAULT_CATALOG, DEFAULT_DATABASE};
use novarocks_query_admission::PlanningTimeLimit;
use novarocks_result_types::ClientPresentationFamily;
use novarocks_scalar_types::{StatementTimeEnvironment, TemporalLocale};
use novarocks_sql::compiler::SessionOptimizerSettings;
use novarocks_sql::sql_mode::{SqlSemanticSettings, StatementSessionEnvironment};
use std::{fmt, sync::Arc, time::Duration};
mod property_error;
pub mod registry;
pub use property_error::session_property_error;
use registry::{
    SessionCatalogPropertyPort, SessionPropertyBaseline, SessionPropertyInputs,
    SessionPropertyRegistry,
};

fn temporal_locale(language: &str) -> TemporalLocale {
    use TemporalLocale::*;
    [
        ("en", English),
        ("en-US", English),
        ("zh", Chinese),
        ("zh-CN", Chinese),
        ("zh-Hans", Chinese),
        ("zh-Hans-CN", Chinese),
        ("fr", French),
        ("fr-FR", French),
    ]
    .into_iter()
    .find_map(|(tag, locale)| tag.eq_ignore_ascii_case(language).then_some(locale))
    .unwrap_or(Unsupported)
}

/// The connection owns input values and the derived execution projection.
/// Runtime settings never author an explicit property override.
#[derive(Clone, Default)]
pub struct SessionSqlState {
    identity: Option<novarocks_connector_types::ConnectorIdentity>,
    current_catalog: Option<String>,
    current_schema: Option<String>,
    execution_settings: SessionExecutionSettings,
    optimizer_settings: SessionOptimizerSettings,
    sql_semantics: SqlSemanticSettings,
    property_inputs: SessionPropertyInputs,
    presentation: Option<ClientPresentationFamily>,
    time_zone: Option<SessionTimeZone>,
    locale: Option<TemporalLocale>,
    time_zone_override: Option<SessionTimeZone>,
    forced_time_zone: Option<SessionTimeZone>,
    property_baseline: Option<Arc<SessionPropertyBaseline>>,
}
impl SessionSqlState {
    pub fn current_catalog(&self) -> Option<&str> {
        self.explicit_catalog()
            .filter(|name| *name != DEFAULT_CATALOG)
    }
    pub fn explicit_catalog(&self) -> Option<&str> {
        self.current_catalog.as_deref()
    }
    pub fn current_database(&self) -> &str {
        self.current_schema.as_deref().unwrap_or(DEFAULT_DATABASE)
    }
    pub fn explicit_database(&self) -> Option<&str> {
        self.current_schema.as_deref()
    }
    pub fn sql_semantics(&self) -> &SqlSemanticSettings {
        &self.sql_semantics
    }

    /// Retain the effective identity already checked by the coordinator session boundary.
    pub fn with_client_identity(
        mut self,
        identity: novarocks_connector_types::ConnectorIdentity,
    ) -> Self {
        self.identity = Some(identity);
        self
    }

    pub fn connector_identity(&self) -> Option<&novarocks_connector_types::ConnectorIdentity> {
        self.identity.as_ref()
    }

    fn statement_session(&self) -> Option<StatementSessionEnvironment> {
        self.identity.as_ref().map(|identity| {
            StatementSessionEnvironment::new(
                identity.clone(),
                self.current_catalog.clone(),
                self.current_schema.clone(),
            )
        })
    }

    /// Project the caller's frozen facts for computations before attempt admission.
    pub fn statement_sql_semantics(
        &self,
        admitted: StatementTimeEnvironment,
    ) -> SqlSemanticSettings {
        self.sql_semantics
            .clone()
            .with_statement_session(self.statement_session())
            .with_statement_time(self.statement_time(admitted))
    }
    pub fn execution_settings(&self) -> &SessionExecutionSettings {
        &self.execution_settings
    }
    pub fn presentation(&self) -> Option<&ClientPresentationFamily> {
        self.presentation.as_ref()
    }
    pub fn time_zone(&self) -> Option<&SessionTimeZone> {
        self.time_zone.as_ref()
    }
    pub fn effective_time_zone(&self, default: SessionTimeZone) -> SessionTimeZone {
        self.forced_time_zone
            .or(self.time_zone_override)
            .or(self.time_zone)
            .unwrap_or(default)
    }
    /// Preserve the original statement instant while resolving the effective
    /// zone of this session projection, including a statement-local override.
    pub fn statement_time(&self, admitted: StatementTimeEnvironment) -> StatementTimeEnvironment {
        StatementTimeEnvironment {
            start: admitted.start,
            zone: self.effective_time_zone(admitted.zone),
            locale: self.locale.unwrap_or(admitted.locale),
        }
    }

    pub(crate) fn set_connector_origin(
        &mut self,
        origin: novarocks_connector_api::connector::read_stack::ConnectorSession,
    ) {
        self.property_inputs.origin = Some(Arc::new(origin));
    }
    pub fn property_inputs(&self) -> &SessionPropertyInputs {
        &self.property_inputs
    }
    pub fn from_session_value(
        value: SessionValue,
        registry: &SessionPropertyRegistry,
        catalogs: &dyn SessionCatalogPropertyPort,
    ) -> Result<Self, StatementSessionError> {
        let inputs = registry
            .prepare_header_inputs(&value.properties, catalogs)
            .map_err(session_property_error)?;
        let mut state = Self {
            locale: value.language().map(temporal_locale),
            current_catalog: value.catalog,
            current_schema: value.schema,
            presentation: Some(value.presentation),
            time_zone: value.time_zone,
            ..registry.new_session_sql_state()
        };
        inputs
            .project_into(&mut state)
            .map_err(session_property_error)?;
        state.property_inputs = inputs;
        Ok(state)
    }
    /// Names are client input until the role's original catalog owner admits them.
    pub fn assign_session_names(&mut self, catalog: Option<String>, schema: String) {
        self.current_catalog = catalog;
        self.current_schema = Some(schema);
    }
    pub fn set_resolved_database_context(&mut self, catalog: Option<String>, database: String) {
        self.assign_session_names(catalog, database);
    }
    /// System input helper: catalog facts must use whole-header admission.
    pub fn apply_session_property_text(
        &mut self,
        registry: &SessionPropertyRegistry,
        name: &str,
        text: &str,
    ) -> Result<(), StatementSessionError> {
        let property = registry
            .prepare_system_header(name, text)
            .map_err(session_property_error)?;
        self.apply_effects(&SessionEffects::property(property))?;
        Ok(())
    }
    /// Explicit input text. Declaration defaults are exposed by registry metadata.
    pub fn render_session_property(&self, name: &str) -> Option<String> {
        self.property_inputs
            .raw_system_value(name)
            .map(str::to_owned)
    }
    /// Prepare on the caller's CPU owner, then publish this whole state once.
    pub fn apply_effects(&mut self, effects: &SessionEffects) -> Result<(), QueryServiceError> {
        *self = self.stage_effects(effects)?;
        Ok(())
    }

    fn stage_effects(&self, effects: &SessionEffects) -> Result<Self, QueryServiceError> {
        let mut staged = self.clone();
        if let Some(names) = &effects.catalog_schema {
            if let Some(catalog) = &names.catalog {
                staged.current_catalog = Some(catalog.clone());
            }
            staged.current_schema = Some(names.schema.clone());
        }
        for property in &effects.properties {
            property
                .project_into(&mut staged)
                .map_err(session_property_error)?;
            staged.property_inputs.insert(property.clone());
        }
        let mut rebuild_system_settings = false;
        for property in &effects.reset_properties {
            rebuild_system_settings |= staged.property_inputs.remove_sql_override(property);
        }
        if rebuild_system_settings {
            let defaults = Self::with_property_baseline(staged.property_baseline.clone());
            staged.execution_settings = defaults.execution_settings;
            staged.optimizer_settings = defaults.optimizer_settings;
            staged.sql_semantics = defaults.sql_semantics;
            staged.time_zone_override = None;
            let inputs = std::mem::take(&mut staged.property_inputs);
            inputs
                .project_into(&mut staged)
                .map_err(session_property_error)?;
            staged.property_inputs = inputs;
        }
        Ok(staged)
    }

    fn with_property_baseline(baseline: Option<Arc<SessionPropertyBaseline>>) -> Self {
        let mut state = Self::default();
        if let Some(configured) = &baseline {
            configured.project_into(&mut state);
        }
        state.property_baseline = baseline;
        state
    }
    pub fn into_query_attempt_inputs(
        self,
    ) -> (
        Option<String>,
        String,
        SessionExecutionSettings,
        SessionOptimizerSettings,
        SqlSemanticSettings,
        SessionPropertyInputs,
    ) {
        let statement_session = self.statement_session();
        (
            self.current_catalog.filter(|name| name != DEFAULT_CATALOG),
            self.current_schema
                .unwrap_or_else(|| DEFAULT_DATABASE.into()),
            self.execution_settings,
            self.optimizer_settings,
            self.sql_semantics.with_statement_session(statement_session),
            self.property_inputs,
        )
    }
}

/// The plan detail requested by the session. Execution profiling is a
/// separate admitted statement operation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExplainDetail {
    #[default]
    Normal,
    Verbose,
    Contract,
    Logical,
    LogicalVerbose,
}
impl ExplainDetail {
    fn from_sql_value(value: &str) -> Option<Self> {
        [
            Self::Normal,
            Self::Verbose,
            Self::Contract,
            Self::Logical,
            Self::LogicalVerbose,
        ]
        .into_iter()
        .find(|detail| detail.sql_value() == value)
    }

    pub const fn sql_value(self) -> &'static str {
        match self {
            Self::Normal => "NORMAL",
            Self::Verbose => "VERBOSE",
            Self::Contract => "CONTRACT",
            Self::Logical => "LOGICAL",
            Self::LogicalVerbose => "LOGICAL_VERBOSE",
        }
    }
}

pub use novarocks_coordination::memory::ClusterMemoryLimits;

/// Connection-local settings that SQL admission has validated.
///
/// This type deliberately contains no protocol DTO. MySQL and role
/// adapters project this state into their own validated wire contracts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionExecutionSettings {
    explain_detail: ExplainDetail,
    query_max_run_time: Option<Duration>,
    query_max_planning_time: Option<PlanningTimeLimit>,
    worker_wait: WorkerWaitPolicy,
    query_mem_limit_bytes: Option<i64>,
    cluster_memory: ClusterMemoryLimits,

    task_concurrency: Option<i32>,
    max_drivers_per_task: Option<i32>,
    coordinator_task_concurrency: Option<i32>,
    enable_scan_datacache: bool,
    enable_populate_datacache: bool,
    runtime_filter_scan_wait_time_ms: Option<i64>,
    runtime_filter_wait_timeout_ms: Option<i32>,
}

impl Default for SessionExecutionSettings {
    fn default() -> Self {
        Self {
            explain_detail: ExplainDetail::default(),
            query_max_run_time: None,
            query_max_planning_time: None,
            worker_wait: WorkerWaitPolicy::default(),
            query_mem_limit_bytes: None,
            cluster_memory: ClusterMemoryLimits::default(),
            task_concurrency: None,
            max_drivers_per_task: None,
            coordinator_task_concurrency: None,
            enable_scan_datacache: true,
            enable_populate_datacache: true,
            runtime_filter_scan_wait_time_ms: None,
            runtime_filter_wait_timeout_ms: None,
        }
    }
}

impl SessionExecutionSettings {
    pub const fn explain_detail(&self) -> ExplainDetail {
        self.explain_detail
    }

    pub const fn query_mem_limit_bytes(&self) -> Option<i64> {
        self.query_mem_limit_bytes
    }

    pub const fn cluster_memory_limits(&self) -> ClusterMemoryLimits {
        self.cluster_memory
    }

    pub fn set_query_mem_limit_bytes(&mut self, bytes: i64) -> Result<(), SessionSettingError> {
        if bytes < 0 {
            return Err(SessionSettingError::NegativeQueryMemoryLimit);
        }
        self.query_mem_limit_bytes = Some(bytes);
        Ok(())
    }
    pub const fn query_max_run_time(&self) -> Option<Duration> {
        self.query_max_run_time
    }

    pub fn set_query_max_run_time(&mut self, duration: Duration) {
        self.query_max_run_time = Some(duration);
    }

    pub const fn query_max_planning_time(&self) -> Option<&PlanningTimeLimit> {
        self.query_max_planning_time.as_ref()
    }

    pub fn set_query_max_planning_time(&mut self, limit: PlanningTimeLimit) {
        self.query_max_planning_time = Some(limit);
    }

    pub const fn worker_wait(&self) -> &WorkerWaitPolicy {
        &self.worker_wait
    }

    /// Only the explicit request applies to ordinary tasks across workers.
    pub const fn task_concurrency(&self) -> Option<i32> {
        self.task_concurrency
    }

    pub const fn max_drivers_per_task(&self) -> Option<i32> {
        self.max_drivers_per_task
    }

    pub const fn coordinator_task_concurrency(&self) -> Option<i32> {
        self.coordinator_task_concurrency
    }

    pub const fn enable_scan_datacache(&self) -> bool {
        self.enable_scan_datacache
    }

    pub fn set_enable_scan_datacache(&mut self, enabled: bool) {
        self.enable_scan_datacache = enabled;
    }

    pub const fn enable_populate_datacache(&self) -> bool {
        self.enable_populate_datacache
    }

    pub fn set_enable_populate_datacache(&mut self, enabled: bool) {
        self.enable_populate_datacache = enabled;
    }

    pub const fn runtime_filter_scan_wait_time_ms(&self) -> Option<i64> {
        self.runtime_filter_scan_wait_time_ms
    }

    pub fn set_runtime_filter_scan_wait_time_ms(
        &mut self,
        value: i64,
    ) -> Result<(), SessionSettingError> {
        if value < 0 {
            return Err(SessionSettingError::NegativeRuntimeFilterScanWaitTime);
        }
        self.runtime_filter_scan_wait_time_ms = Some(value);
        Ok(())
    }

    pub const fn runtime_filter_wait_timeout_ms(&self) -> Option<i32> {
        self.runtime_filter_wait_timeout_ms
    }

    pub fn set_runtime_filter_wait_timeout_ms(
        &mut self,
        value: i32,
    ) -> Result<(), SessionSettingError> {
        if value < 0 {
            return Err(SessionSettingError::NegativeRuntimeFilterWaitTimeout);
        }
        self.runtime_filter_wait_timeout_ms = Some(value);
        Ok(())
    }
}

/// A closed validation failure for one SQL-session setting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionSettingError {
    NegativeQueryMemoryLimit,
    NegativeRuntimeFilterScanWaitTime,
    NegativeRuntimeFilterWaitTimeout,
}

impl fmt::Display for SessionSettingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NegativeQueryMemoryLimit => {
                formatter.write_str("query_max_memory_per_node must be non-negative")
            }
            Self::NegativeRuntimeFilterScanWaitTime => {
                formatter.write_str("runtime_filter_scan_wait_time must be non-negative")
            }
            Self::NegativeRuntimeFilterWaitTimeout => {
                formatter.write_str("global_runtime_filter_wait_timeout must be non-negative")
            }
        }
    }
}

impl std::error::Error for SessionSettingError {}

#[cfg(test)]
mod tests {
    use super::{SessionExecutionSettings, SessionSettingError, SessionSqlState};
    use novarocks_catalog_types::naming::DEFAULT_DATABASE;
    use std::time::Duration;
    #[test]
    fn default_sql_session_state_is_neutral_and_empty() {
        let state = SessionSqlState::default();
        assert_eq!(state.current_catalog(), None);
        assert_eq!(state.current_database(), DEFAULT_DATABASE);
        assert_eq!(state.presentation(), None);
        assert_eq!(
            state.execution_settings(),
            &SessionExecutionSettings::default()
        );
    }

    #[test]
    fn preserves_session_values_before_wire_projection() {
        let mut settings = SessionExecutionSettings::default();
        settings.set_query_max_run_time(Duration::from_secs(17));
        settings.task_concurrency = Some(4);
        settings.max_drivers_per_task = Some(3);
        settings
            .set_runtime_filter_scan_wait_time_ms(0)
            .expect("zero is valid");

        assert_eq!(settings.query_max_run_time(), Some(Duration::from_secs(17)));
        assert_eq!(settings.task_concurrency(), Some(4));
        assert_eq!(settings.max_drivers_per_task(), Some(3));
        assert_eq!(settings.runtime_filter_scan_wait_time_ms(), Some(0));
    }

    #[test]
    fn preserves_boolean_switches() {
        let mut settings = SessionExecutionSettings::default();
        assert!(settings.enable_scan_datacache());
        assert!(settings.enable_populate_datacache());
        settings.set_enable_scan_datacache(false);
        assert!(!settings.enable_scan_datacache());
        assert!(settings.enable_populate_datacache());
        settings.set_enable_populate_datacache(false);
        assert!(!settings.enable_populate_datacache());
        settings.set_enable_scan_datacache(true);
        assert!(!settings.enable_populate_datacache());
        settings.set_enable_populate_datacache(true);

        assert!(settings.enable_scan_datacache());
        assert!(settings.enable_populate_datacache());
    }

    #[test]
    fn rejects_negative_runtime_filter_settings() {
        let mut settings = SessionExecutionSettings::default();
        assert_eq!(
            settings.set_runtime_filter_scan_wait_time_ms(-1),
            Err(SessionSettingError::NegativeRuntimeFilterScanWaitTime)
        );
        assert_eq!(
            settings.set_runtime_filter_wait_timeout_ms(-1),
            Err(SessionSettingError::NegativeRuntimeFilterWaitTimeout)
        );
    }
}
