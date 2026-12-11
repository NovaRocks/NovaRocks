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

//! Worker-owned catalog materialization and retention state.
//!
//! This module deliberately has no RPC, provider discovery, or query-lifecycle
//! ownership.  Its caller supplies the immutable `CatalogProperties` frozen by
//! the coordinator, and its only liveness input is the set of admitted query
//! execution ids.  A later integration layer owns converting provider-specific
//! materialization failures into protocol responses.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::CatalogManagerConfig;
use novarocks_connector_api::connector::{
    ConnectorExecutionRoleBinding, ConnectorExecutionRoleBindingFactory,
    ConnectorMaterializationError, ConnectorMaterializationErrorClass,
    ConnectorMaterializationRetryDisposition, NormalizedCatalogProperties,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogProperties, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
};
use novarocks_execution_types::QueryExecutionId;

mod dev_memory;
pub use dev_memory::{DevMemoryCatalogDefinitions, DevMemoryCatalogSetError};

/// Immutable role-local definitions used by both membership and Task admission.
pub struct StaticCatalogDefinitions<T> {
    by_name: BTreeMap<ConnectorInstanceId, (CatalogVersion, T)>,
}

impl<T> StaticCatalogDefinitions<T> {
    pub fn try_new(
        prepared: impl IntoIterator<Item = (CatalogHandle, T)>,
    ) -> Result<Self, StaticCatalogDefinitionError> {
        use std::collections::btree_map::Entry;
        let mut by_name = BTreeMap::new();
        for (catalog, definition) in prepared {
            match by_name.entry(catalog.catalog_name().clone()) {
                Entry::Vacant(entry) => {
                    entry.insert((catalog.version(), definition));
                }
                Entry::Occupied(entry) => {
                    return Err(StaticCatalogDefinitionError::DuplicateName(
                        entry.key().clone(),
                    ));
                }
            }
        }
        Ok(Self { by_name })
    }

    pub fn handles(&self) -> impl ExactSizeIterator<Item = CatalogHandle> + '_ {
        self.by_name
            .iter()
            .map(|(name, (version, _))| CatalogHandle::new(name.clone(), *version))
    }

    pub fn get(&self, handle: &CatalogHandle) -> Result<&T, StaticCatalogDefinitionError> {
        let (local_version, definition) = self
            .by_name
            .get(handle.catalog_name())
            .ok_or_else(|| StaticCatalogDefinitionError::Missing(handle.clone()))?;
        if *local_version != handle.version() {
            return Err(StaticCatalogDefinitionError::VersionMismatch {
                required: handle.clone(),
                local_version: *local_version,
            });
        }
        Ok(definition)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StaticCatalogDefinitionError {
    UnavailableMode,
    DuplicateName(ConnectorInstanceId),
    Missing(CatalogHandle),
    VersionMismatch {
        required: CatalogHandle,
        local_version: CatalogVersion,
    },
}

impl fmt::Display for StaticCatalogDefinitionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableMode => {
                formatter.write_str("backend has no static catalog installation")
            }
            Self::DuplicateName(name) => write!(
                formatter,
                "duplicate static catalog definition for {}",
                name.as_str()
            ),
            Self::Missing(required) => write!(
                formatter,
                "no static catalog is installed for {}@{}",
                required.catalog_name().as_str(),
                required.version().short_hex()
            ),
            Self::VersionMismatch {
                required,
                local_version,
            } => write!(
                formatter,
                "static catalog {} requires version {}, local version is {}",
                required.catalog_name().as_str(),
                required.version().short_hex(),
                local_version.short_hex()
            ),
        }
    }
}

impl std::error::Error for StaticCatalogDefinitionError {}

/// Startup-sealed execution-role factories keyed by the closed catalog family.
/// Each selected factory constructs the entire immutable BE capability binding
/// in one local, bounded operation.
#[derive(Clone)]
pub struct ConnectorExecutionRoleBindingFactorySet {
    factories: Arc<BTreeMap<ConnectorProviderId, Arc<dyn ConnectorExecutionRoleBindingFactory>>>,
}

impl ConnectorExecutionRoleBindingFactorySet {
    pub fn try_new(
        factories: impl IntoIterator<Item = Arc<dyn ConnectorExecutionRoleBindingFactory>>,
    ) -> Result<Self, CatalogManagerError> {
        let mut sealed = BTreeMap::new();
        for factory in factories {
            let provider_id = factory.provider_id();
            if sealed.insert(provider_id, factory).is_some() {
                return Err(CatalogManagerError::InvalidConfiguration(
                    "duplicate connector execution role binding factory provider kind",
                ));
            }
        }
        Ok(Self {
            factories: Arc::new(sealed),
        })
    }

    pub fn bind(
        &self,
        properties: &CatalogProperties,
        #[cfg(novarocks_dev_controls)] observation: Option<
            Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        >,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        let normalized =
            NormalizedCatalogProperties::try_new(properties.clone()).map_err(|detail| {
                ConnectorMaterializationError::new(
                    ConnectorMaterializationErrorClass::InvalidDefinition,
                    ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
                    detail,
                )
            })?;
        let Some(factory) = self.factories.get(normalized.provider_id()) else {
            return Err(ConnectorMaterializationError::new(
                ConnectorMaterializationErrorClass::InvalidDefinition,
                ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
                "connector execution role provider is not installed",
            ));
        };
        let binding = factory.bind(&normalized)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = observation {
            observer.observe(&format!(
                "{} catalog={:?}",
                novarocks_failpoint::observation_marker::CATALOG_RUNTIME_MATERIALIZED,
                properties.handle()
            ));
        }
        Ok(binding)
    }
}

/// A stable, provider-neutral failure returned by the materialization owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogManagerError {
    InvalidConfiguration(&'static str),
    ConflictingProperties { handle: CatalogHandle },
    MaterializationFailed(Arc<ConnectorMaterializationError>),
    NotReadyAfterInstall,
}

impl CatalogManagerError {
    pub fn materialization_failed(message: impl Into<Arc<str>>) -> Self {
        Self::from_materialization(ConnectorMaterializationError::new(
            ConnectorMaterializationErrorClass::Internal,
            ConnectorMaterializationRetryDisposition::Transient,
            message.into().as_ref(),
        ))
    }

    pub fn from_materialization(error: ConnectorMaterializationError) -> Self {
        Self::MaterializationFailed(Arc::new(error))
    }

    pub fn class(&self) -> Option<ConnectorMaterializationErrorClass> {
        match self {
            Self::MaterializationFailed(source) => Some(source.class()),
            Self::InvalidConfiguration(_)
            | Self::ConflictingProperties { .. }
            | Self::NotReadyAfterInstall => None,
        }
    }

    pub fn disposition(&self) -> Option<ConnectorMaterializationRetryDisposition> {
        match self {
            Self::MaterializationFailed(source) => Some(source.disposition()),
            Self::InvalidConfiguration(_)
            | Self::ConflictingProperties { .. }
            | Self::NotReadyAfterInstall => None,
        }
    }
}

impl fmt::Display for CatalogManagerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration(message) => formatter.write_str(message),
            Self::ConflictingProperties { handle } => write!(
                formatter,
                "catalog handle {} has conflicting materialization properties",
                handle.catalog_name().as_str()
            ),
            Self::MaterializationFailed(source) => {
                write!(formatter, "catalog materialization failed: {source}")
            }
            Self::NotReadyAfterInstall => {
                formatter.write_str("catalog install did not complete Ready")
            }
        }
    }
}

impl std::error::Error for CatalogManagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MaterializationFailed(source) => Some(source.as_ref()),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for CatalogManagerError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        let reason = match self {
            Self::MaterializationFailed(source) => return source.failure_fact(),
            Self::InvalidConfiguration(_) => R::CatalogConfiguration,
            Self::ConflictingProperties { .. } => R::CatalogPropertiesConflict,
            Self::NotReadyAfterInstall => R::CatalogNotReadyAfterInstall,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}

/// Result of reconciling backend retention against a coordinator reachability
/// snapshot.  A rejection is atomic: no catalog was evicted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogPruneResult {
    Pruned {
        handles: BTreeSet<CatalogHandle>,
    },
    Rejected {
        missing_live_handles: BTreeSet<CatalogHandle>,
    },
}

impl CatalogPruneResult {
    pub fn pruned_handles(&self) -> Option<&BTreeSet<CatalogHandle>> {
        match self {
            Self::Pruned { handles } => Some(handles),
            Self::Rejected { .. } => None,
        }
    }

    pub fn missing_live_handles(&self) -> Option<&BTreeSet<CatalogHandle>> {
        match self {
            Self::Pruned { .. } => None,
            Self::Rejected {
                missing_live_handles,
            } => Some(missing_live_handles),
        }
    }
}

/// Handle-keyed BE-local materializations.  Multiple versions of one catalog
/// name coexist; only an exact `CatalogHandle` can resolve a runtime.
#[derive(Clone)]
// Design: ADR-0130 (docs/adr/ADR-0130-connector-role-binding-generation-ownership.md)
pub struct CatalogManager<T> {
    state: Arc<Mutex<CatalogManagerState<T>>>,
    config: CatalogManagerConfig,
    provider_changed: Arc<Condvar>,
    static_catalogs: Option<Arc<StaticCatalogDefinitions<Arc<T>>>>,
}

/// A bounded, provider-neutral view of catalog leases held by admitted
/// queries. Retained warm runtimes are deliberately excluded: cache retention
/// is not an execution authority.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CatalogPinSnapshot {
    pub query_pins: usize,
    pub handle_pins: usize,
}

struct CatalogManagerState<T> {
    entries: BTreeMap<CatalogHandle, Arc<CatalogCell<T>>>,
    query_reachability: BTreeMap<QueryExecutionId, BTreeSet<CatalogHandle>>,
    next_registration_token: u64,
    provider_binds: BTreeMap<ConnectorProviderId, ProviderBindState>,
}

#[derive(Default)]
struct ProviderBindState {
    active: usize,
    last_started: Option<Instant>,
}

struct CatalogCell<T> {
    properties: CatalogProperties,
    state: Mutex<CatalogCellState<T>>,
    changed: Condvar,
}

enum CatalogCellState<T> {
    Materializing,
    Ready {
        runtime: Arc<T>,
        registration_token: CatalogInstallStamp,
    },
    FailedSuppressed {
        error: CatalogManagerError,
        attempts: u32,
        retry_after: Option<Instant>,
        last_used: Instant,
    },
}

/// BE-private registration identity.  It is never supplied by FE input or
/// carried on the wire: it only proves an eviction still targets the exact
/// local installation that was selected earlier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CatalogInstallStamp(u64);

#[derive(Clone)]
struct ReadyCandidate<T> {
    handle: CatalogHandle,
    cell: Arc<CatalogCell<T>>,
    registration_token: CatalogInstallStamp,
}

impl<T> CatalogCell<T> {
    fn materializing(properties: CatalogProperties) -> Self {
        Self {
            properties,
            state: Mutex::new(CatalogCellState::Materializing),
            changed: Condvar::new(),
        }
    }

    fn wait_for_result(&self, active: &impl Fn() -> bool) -> Result<Arc<T>, CatalogManagerError> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            match &*state {
                CatalogCellState::Materializing => {
                    if !active() {
                        return Err(cancelled_catalog_install_error());
                    }
                    let (next, _) = self
                        .changed
                        .wait_timeout(state, Duration::from_millis(10))
                        .unwrap_or_else(|error| error.into_inner());
                    state = next;
                }
                CatalogCellState::Ready { runtime, .. } => return Ok(Arc::clone(runtime)),
                CatalogCellState::FailedSuppressed { error, .. } => return Err(error.clone()),
            }
        }
    }

    fn complete(
        &self,
        result: Result<T, CatalogManagerError>,
        registration_token: Option<CatalogInstallStamp>,
        attempts: u32,
        retry_after: Option<Instant>,
    ) -> Result<Arc<T>, CatalogManagerError> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let result = match result {
            Ok(runtime) => {
                let registration_token = registration_token
                    .expect("successful catalog materialization requires a registration token");
                let runtime = Arc::new(runtime);
                *state = CatalogCellState::Ready {
                    runtime: Arc::clone(&runtime),
                    registration_token,
                };
                Ok(runtime)
            }
            Err(error) => {
                *state = CatalogCellState::FailedSuppressed {
                    error: error.clone(),
                    attempts,
                    retry_after,
                    last_used: Instant::now(),
                };
                Err(error)
            }
        };
        self.changed.notify_all();
        result
    }

    fn ready_candidate(self: &Arc<Self>, handle: &CatalogHandle) -> Option<ReadyCandidate<T>> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let CatalogCellState::Ready {
            registration_token, ..
        } = &*state
        else {
            return None;
        };
        Some(ReadyCandidate {
            handle: handle.clone(),
            cell: Arc::clone(self),
            registration_token: *registration_token,
        })
    }
}

impl<T> CatalogManager<T> {
    pub fn try_new(config: CatalogManagerConfig) -> Result<Self, CatalogManagerError> {
        if config.max_retained_catalogs == 0 {
            return Err(CatalogManagerError::InvalidConfiguration(
                "catalog manager must retain at least one catalog",
            ));
        }
        if config.max_failed_catalogs == 0 {
            return Err(CatalogManagerError::InvalidConfiguration(
                "catalog manager must retain at least one suppressed failure",
            ));
        }
        if config.failed_retention.is_zero() || config.provider_max_concurrent_binds == 0 {
            return Err(CatalogManagerError::InvalidConfiguration(
                "catalog manager suppression and provider bind limits must be positive",
            ));
        }
        Ok(Self {
            state: Arc::new(Mutex::new(CatalogManagerState {
                entries: BTreeMap::new(),
                query_reachability: BTreeMap::new(),
                next_registration_token: 0,
                provider_binds: BTreeMap::new(),
            })),
            config,
            provider_changed: Arc::new(Condvar::new()),
            static_catalogs: None,
        })
    }

    /// Installs the complete local inventory while the manager is still private.
    pub fn with_static_catalogs(mut self, catalogs: StaticCatalogDefinitions<Arc<T>>) -> Self {
        self.static_catalogs = Some(Arc::new(catalogs));
        self
    }

    /// Admit a whole requested set against the installed inventory before
    /// recording any leases. This path never constructs a provider runtime.
    pub fn acquire_static_catalogs(
        &self,
        query: QueryExecutionId,
        required: &[CatalogHandle],
    ) -> Result<(), StaticCatalogDefinitionError> {
        let catalogs = self
            .static_catalogs
            .as_ref()
            .ok_or(StaticCatalogDefinitionError::UnavailableMode)?;
        for handle in required {
            catalogs.get(handle)?;
        }
        if !required.is_empty() {
            self.state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .query_reachability
                .entry(query)
                .or_default()
                .extend(required.iter().cloned());
        }
        Ok(())
    }

    /// Materialize one exact catalog, lease it to `query`, and return the
    /// shared local runtime.  Pending installation and query reachability are
    /// intentionally separate: only a completed Ready binding acquires a
    /// query lease.  A suppressed failure therefore cannot become a decode
    /// authority while it protects a provider from an Init storm.
    pub fn ensure(
        &self,
        query: QueryExecutionId,
        properties: CatalogProperties,
        materialize: impl FnOnce(&CatalogProperties) -> Result<T, CatalogManagerError>,
    ) -> Result<Arc<T>, CatalogManagerError> {
        self.ensure_while(query, properties, || true, materialize)
    }

    pub fn ensure_while(
        &self,
        query: QueryExecutionId,
        properties: CatalogProperties,
        active: impl Fn() -> bool,
        materialize: impl FnOnce(&CatalogProperties) -> Result<T, CatalogManagerError>,
    ) -> Result<Arc<T>, CatalogManagerError> {
        let handle = properties.handle().clone();
        let (cell, installer, attempts) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(cell) = state.entries.get(&handle).cloned() {
                if cell.properties != properties {
                    return Err(CatalogManagerError::ConflictingProperties { handle });
                }
                let mut cell_state = cell.state.lock().unwrap_or_else(|error| error.into_inner());
                match &mut *cell_state {
                    CatalogCellState::Ready { runtime, .. } => {
                        let runtime = Arc::clone(runtime);
                        drop(cell_state);
                        state
                            .query_reachability
                            .entry(query)
                            .or_default()
                            .insert(handle);
                        return Ok(runtime);
                    }
                    CatalogCellState::Materializing => {
                        drop(cell_state);
                        (cell, false, 0)
                    }
                    CatalogCellState::FailedSuppressed {
                        error,
                        attempts,
                        retry_after,
                        last_used,
                    } => {
                        *last_used = Instant::now();
                        let retryable = error.disposition()
                            == Some(ConnectorMaterializationRetryDisposition::Transient)
                            && retry_after.is_some_and(|deadline| Instant::now() >= deadline);
                        if !retryable {
                            return Err(error.clone());
                        }
                        let next_attempt = attempts.saturating_add(1);
                        *cell_state = CatalogCellState::Materializing;
                        drop(cell_state);
                        (cell, true, next_attempt)
                    }
                }
            } else {
                let cell = Arc::new(CatalogCell::materializing(properties));
                state.entries.insert(handle.clone(), Arc::clone(&cell));
                (cell, true, 1)
            }
        };

        if !installer {
            let runtime = cell.wait_for_result(&active)?;
            if !active() {
                return Err(cancelled_catalog_install_error());
            }
            self.pin_ready(query, &handle, &cell)?;
            return Ok(runtime);
        }

        let provider = cell.properties.provider_id().clone();
        let materialized = match self.acquire_provider_bind(provider.clone(), &active) {
            Ok(()) => {
                let result = if active() {
                    materialize(&cell.properties)
                } else {
                    Err(cancelled_catalog_install_error())
                };
                self.release_provider_bind(provider);
                result
            }
            // The cell is already visible to other queries. Complete it even
            // when cancellation wins while waiting for the provider limiter,
            // otherwise followers can wait forever on Materializing.
            Err(error) => Err(error),
        };
        let materialized = if active() {
            materialized
        } else {
            Err(cancelled_catalog_install_error())
        };
        let registration_token = materialized
            .as_ref()
            .ok()
            .map(|_| self.allocate_registration_token());
        let retry_after = materialized.as_ref().err().and_then(|error| {
            (error.disposition() == Some(ConnectorMaterializationRetryDisposition::Transient))
                .then(|| Instant::now() + self.config.transient_retry_cooldown)
        });
        let result = cell.complete(materialized, registration_token, attempts, retry_after);
        if let Ok(runtime) = result {
            if !active() {
                return Err(cancelled_catalog_install_error());
            }
            self.pin_ready(query, &handle, &cell)?;
            return Ok(runtime);
        }
        {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            trim_failed_entries(
                &mut state,
                self.config.max_failed_catalogs,
                self.config.failed_retention,
                Instant::now(),
            );
        }
        result
    }

    /// Atomically lease a complete catalog set when every exact runtime is
    /// already Ready.  A caller that receives `false` must use `ensure` for
    /// the ordinary cold/single-flight path; it receives no partial lease.
    pub fn try_acquire_ready_catalogs(
        &self,
        query: QueryExecutionId,
        catalogs: &[CatalogProperties],
    ) -> Result<bool, CatalogManagerError> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let mut cells = Vec::with_capacity(catalogs.len());
        for properties in catalogs {
            let handle = properties.handle().clone();
            let Some(cell) = state.entries.get(&handle).cloned() else {
                return Ok(false);
            };
            if cell.properties != *properties {
                return Err(CatalogManagerError::ConflictingProperties { handle });
            }
            cells.push(cell);
        }
        if cells.iter().any(|cell| {
            !matches!(
                &*cell.state.lock().unwrap_or_else(|error| error.into_inner()),
                CatalogCellState::Ready { .. }
            )
        }) {
            return Ok(false);
        }
        state.query_reachability.entry(query).or_default().extend(
            catalogs
                .iter()
                .map(|properties| properties.handle().clone()),
        );
        Ok(true)
    }

    /// Release every catalog lease held by a terminal query.  The configured
    /// retention bound is then enforced without evicting a still-reachable
    /// catalog or a materialization that is still in progress.
    pub fn release_query(&self, query: QueryExecutionId) -> BTreeSet<CatalogHandle> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.query_reachability.remove(&query);
        let (removed, retired) = trim_unreachable_ready_entries(
            &mut state,
            self.config.max_retained_catalogs,
            &BTreeSet::new(),
        );
        trim_failed_entries(
            &mut state,
            self.config.max_failed_catalogs,
            self.config.failed_retention,
            Instant::now(),
        );
        // The original canonical nodes remain held by this call after map
        // removal. Their provider destructors may run only outside the shared
        // metadata lock; no queue or replacement runtime is created here.
        drop(state);
        drop(retired);
        removed
    }

    /// Reconcile retained entries with the coordinator's complete view of live
    /// query reachability.  Omitting a BE-live handle rejects the whole prune
    /// request before mutation; this prevents stale control traffic from
    /// tearing down a runtime needed by an admitted query.
    pub fn prune_unreachable(&self, reachable: &BTreeSet<CatalogHandle>) -> CatalogPruneResult {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let locally_live = all_query_handles(&state.query_reachability);
        let missing_live_handles = locally_live
            .difference(reachable)
            .cloned()
            .collect::<BTreeSet<_>>();
        if !missing_live_handles.is_empty() {
            return CatalogPruneResult::Rejected {
                missing_live_handles,
            };
        }
        remove_unreachable_failed_entries(&mut state, reachable);
        let (handles, retired) = trim_unreachable_ready_entries(&mut state, 0, reachable);
        drop(state);
        drop(retired);
        CatalogPruneResult::Pruned { handles }
    }

    pub fn resolve(&self, handle: &CatalogHandle) -> Option<Arc<T>> {
        let cell = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entries
            .get(handle)
            .cloned()?;
        let state = cell.state.lock().unwrap_or_else(|error| error.into_inner());
        match &*state {
            CatalogCellState::Ready { runtime, .. } => Some(Arc::clone(runtime)),
            CatalogCellState::Materializing | CatalogCellState::FailedSuppressed { .. } => None,
        }
    }

    /// Resolve a runtime only when the exact handle remains leased by the
    /// admitted query. Decode uses this rather than the retained-cache lookup,
    /// so retention can never become an authority path.
    pub fn resolve_for_query(
        &self,
        query: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Option<Arc<T>> {
        let cell = {
            let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            let handles = state.query_reachability.get(&query)?;
            if !handles.contains(handle) {
                return None;
            }
            if let Some(runtime) = self
                .static_catalogs
                .as_ref()
                .and_then(|catalogs| catalogs.get(handle).ok())
            {
                return Some(Arc::clone(runtime));
            }
            state.entries.get(handle).cloned()
        }?;
        let state = cell.state.lock().unwrap_or_else(|error| error.into_inner());
        match &*state {
            CatalogCellState::Ready { runtime, .. } => Some(Arc::clone(runtime)),
            CatalogCellState::Materializing | CatalogCellState::FailedSuppressed { .. } => None,
        }
    }

    pub fn retained_handles(&self) -> BTreeSet<CatalogHandle> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entries
            .keys()
            .cloned()
            .collect()
    }

    pub fn query_handles(&self, query: QueryExecutionId) -> BTreeSet<CatalogHandle> {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .query_reachability
            .get(&query)
            .cloned()
            .unwrap_or_default()
    }

    /// Return lease cardinalities without exposing the query-to-handle map.
    /// Metrics consume this snapshot after the manager lock is released.
    pub fn pin_snapshot(&self) -> CatalogPinSnapshot {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        CatalogPinSnapshot {
            query_pins: state.query_reachability.len(),
            handle_pins: state.query_reachability.values().map(BTreeSet::len).sum(),
        }
    }

    fn pin_ready(
        &self,
        query: QueryExecutionId,
        handle: &CatalogHandle,
        cell: &Arc<CatalogCell<T>>,
    ) -> Result<(), CatalogManagerError> {
        let cell_state = cell.state.lock().unwrap_or_else(|error| error.into_inner());
        if !matches!(&*cell_state, CatalogCellState::Ready { .. }) {
            return Err(CatalogManagerError::NotReadyAfterInstall);
        }
        drop(cell_state);
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .query_reachability
            .entry(query)
            .or_default()
            .insert(handle.clone());
        Ok(())
    }

    fn acquire_provider_bind(
        &self,
        provider: ConnectorProviderId,
        active: &impl Fn() -> bool,
    ) -> Result<(), CatalogManagerError> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if !active() {
                return Err(cancelled_catalog_install_error());
            }
            let provider_state = state.provider_binds.entry(provider.clone()).or_default();
            let rate_ready = provider_state
                .last_started
                .is_none_or(|last| last.elapsed() >= self.config.provider_min_bind_interval);
            if provider_state.active < self.config.provider_max_concurrent_binds && rate_ready {
                provider_state.active += 1;
                provider_state.last_started = Some(Instant::now());
                return Ok(());
            }
            let (next, _) = self
                .provider_changed
                .wait_timeout(state, Duration::from_millis(10))
                .unwrap_or_else(|error| error.into_inner());
            state = next;
        }
    }

    fn release_provider_bind(&self, provider: ConnectorProviderId) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let provider_state = state
            .provider_binds
            .get_mut(&provider)
            .expect("acquired provider bind state must exist");
        provider_state.active = provider_state.active.saturating_sub(1);
        self.provider_changed.notify_all();
    }

    fn allocate_registration_token(&self) -> CatalogInstallStamp {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.next_registration_token = state
            .next_registration_token
            .checked_add(1)
            .expect("catalog registration token exhausted");
        CatalogInstallStamp(state.next_registration_token)
    }
}

impl<T> Default for CatalogManager<T> {
    fn default() -> Self {
        Self::try_new(CatalogManagerConfig::default()).expect("default catalog manager is valid")
    }
}

fn all_query_handles(
    query_reachability: &BTreeMap<QueryExecutionId, BTreeSet<CatalogHandle>>,
) -> BTreeSet<CatalogHandle> {
    query_reachability
        .values()
        .flat_map(|handles| handles.iter().cloned())
        .collect()
}

fn cancelled_catalog_install_error() -> CatalogManagerError {
    CatalogManagerError::from_materialization(ConnectorMaterializationError::cancelled())
}

fn trim_failed_entries<T>(
    state: &mut CatalogManagerState<T>,
    retain_at_most: usize,
    retention: Duration,
    now: Instant,
) {
    let mut failed = state
        .entries
        .iter()
        .filter_map(|(handle, cell)| {
            let cell_state = cell.state.lock().unwrap_or_else(|error| error.into_inner());
            let CatalogCellState::FailedSuppressed { last_used, .. } = &*cell_state else {
                return None;
            };
            Some((handle.clone(), *last_used))
        })
        .collect::<Vec<_>>();
    failed.sort_by_key(|(_, last_used)| *last_used);
    let expired = failed
        .iter()
        .filter(|(_, last_used)| now.duration_since(*last_used) >= retention)
        .map(|(handle, _)| handle.clone())
        .collect::<BTreeSet<_>>();
    let overflow = failed.len().saturating_sub(retain_at_most);
    let evicted = failed
        .into_iter()
        .take(overflow)
        .map(|(handle, _)| handle)
        .collect::<BTreeSet<_>>();
    for handle in expired.union(&evicted) {
        let removable = state.entries.get(handle).is_some_and(|cell| {
            matches!(
                &*cell.state.lock().unwrap_or_else(|error| error.into_inner()),
                CatalogCellState::FailedSuppressed { .. }
            )
        });
        if removable {
            state.entries.remove(handle);
        }
    }
}

fn remove_unreachable_failed_entries<T>(
    state: &mut CatalogManagerState<T>,
    reachable: &BTreeSet<CatalogHandle>,
) {
    state.entries.retain(|handle, cell| {
        reachable.contains(handle)
            || !matches!(
                &*cell.state.lock().unwrap_or_else(|error| error.into_inner()),
                CatalogCellState::FailedSuppressed { .. }
            )
    });
}

fn trim_unreachable_ready_entries<T>(
    state: &mut CatalogManagerState<T>,
    retain_at_most: usize,
    protected: &BTreeSet<CatalogHandle>,
) -> (BTreeSet<CatalogHandle>, Vec<ReadyCandidate<T>>) {
    let live = all_query_handles(&state.query_reachability);
    let candidates = state
        .entries
        .iter()
        .filter_map(|(handle, cell)| {
            if live.contains(handle) || protected.contains(handle) {
                return None;
            }
            cell.ready_candidate(handle)
        })
        .collect::<Vec<_>>();
    let excess = state.entries.len().saturating_sub(retain_at_most);
    let remove_count = if retain_at_most == 0 {
        candidates.len()
    } else {
        candidates.len().min(excess)
    };
    let mut removed = BTreeSet::new();
    for candidate in candidates.iter().take(remove_count) {
        if remove_ready_candidate_if_current(state, candidate) {
            removed.insert(candidate.handle.clone());
        }
    }
    // Even a removed map entry still has this exact original Arc. Return all
    // candidates so their final Drops cannot occur inside the caller's lock.
    (removed, candidates)
}

/// A stale candidate is harmless: the current map entry must still be the
/// same allocation and must retain the registration token observed at
/// candidate creation.  This closes an ABA gap when a handle is pruned and
/// subsequently materialized again before a delayed cleanup runs.
fn remove_ready_candidate_if_current<T>(
    state: &mut CatalogManagerState<T>,
    candidate: &ReadyCandidate<T>,
) -> bool {
    let Some(current) = state.entries.get(&candidate.handle) else {
        return false;
    };
    if !Arc::ptr_eq(current, &candidate.cell) {
        return false;
    }
    let current_state = current
        .state
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let is_current_registration = matches!(
        &*current_state,
        CatalogCellState::Ready {
            registration_token,
            ..
        } if *registration_token == candidate.registration_token
    );
    drop(current_state);
    if !is_current_registration {
        return false;
    }
    state.entries.remove(&candidate.handle);
    true
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    use novarocks_connector_api::connector::{
        ConnectorExecutionRoleBinding, ConnectorExecutionRoleBindingFactory,
        ConnectorMaterializationError, ConnectorMaterializationErrorClass,
        ConnectorMaterializationRetryDisposition, NormalizedCatalogProperties,
    };
    use novarocks_connector_types::{
        CatalogHandle, CatalogProperties, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    use super::{
        CatalogManager, CatalogManagerError, CatalogPruneResult,
        ConnectorExecutionRoleBindingFactorySet, StaticCatalogDefinitionError,
        StaticCatalogDefinitions, remove_ready_candidate_if_current,
    };
    use crate::CatalogManagerConfig;

    fn query(value: i64) -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(7, value), AttemptId::new(1).expect("attempt"))
            .expect("query execution id")
    }

    fn properties(version: u8) -> CatalogProperties {
        let handle = CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical("catalog.analytics").expect("catalog id"),
            CatalogVersion::from_bytes([version; 32]),
        );
        CatalogProperties::new(
            handle,
            ConnectorProviderId::parse("iceberg").expect("static provider ID"),
            1,
            vec![],
            vec![],
        )
        .expect("catalog properties")
    }

    struct UnsupportedFactory {
        provider_id: ConnectorProviderId,
    }

    impl ConnectorExecutionRoleBindingFactory for UnsupportedFactory {
        fn provider_id(&self) -> ConnectorProviderId {
            self.provider_id.clone()
        }

        fn bind(
            &self,
            properties: &NormalizedCatalogProperties,
        ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
            ConnectorExecutionRoleBinding::try_new(properties.clone(), None, None)
                .map_err(Into::into)
        }
    }

    #[test]
    fn static_catalog_definitions_manifest_and_lookup_use_the_same_exact_handles() {
        let handle = |name, byte| {
            CatalogHandle::new(
                ConnectorInstanceId::try_from_canonical(name).unwrap(),
                CatalogVersion::from_bytes([byte; 32]),
            )
        };
        let first = handle(" café.catalog ", 1);
        let second = handle("orders", 2);
        let exact = StaticCatalogDefinitions::try_new([
            (second.clone(), "orders-settings"),
            (first.clone(), "cafe-settings"),
        ])
        .unwrap();

        assert_eq!(
            exact.handles().collect::<Vec<_>>(),
            [first.clone(), second.clone()],
        );
        assert_eq!(exact.get(&first), Ok(&"cafe-settings"));

        let wrong = handle("orders", 3);
        assert_eq!(
            exact.get(&wrong),
            Err(StaticCatalogDefinitionError::VersionMismatch {
                required: wrong.clone(),
                local_version: second.version(),
            }),
        );
        let missing = handle("missing", 2);
        assert_eq!(
            exact.get(&missing),
            Err(StaticCatalogDefinitionError::Missing(missing.clone())),
        );
        let duplicate = StaticCatalogDefinitions::try_new([(second.clone(), ()), (wrong, ())]);
        assert_eq!(
            duplicate.err(),
            Some(StaticCatalogDefinitionError::DuplicateName(
                second.catalog_name().clone(),
            )),
        );
    }

    #[test]
    fn static_catalogs_are_never_pruned_and_require_a_complete_exact_lease() {
        let exact = properties(1).handle().clone();
        let wrong = properties(2).handle().clone();
        let runtime = Arc::new("local binding");
        let local =
            StaticCatalogDefinitions::try_new([(exact.clone(), Arc::clone(&runtime))]).unwrap();
        let manager = CatalogManager::try_new(CatalogManagerConfig::default())
            .unwrap()
            .with_static_catalogs(local);
        let query = query(1);
        assert!(matches!(
            manager.acquire_static_catalogs(query, &[exact.clone(), wrong]),
            Err(StaticCatalogDefinitionError::VersionMismatch { .. })
        ));
        assert!(manager.resolve_for_query(query, &exact).is_none());
        manager
            .acquire_static_catalogs(query, std::slice::from_ref(&exact))
            .unwrap();
        assert!(Arc::ptr_eq(
            &manager.resolve_for_query(query, &exact).unwrap(),
            &runtime
        ));
        assert!(manager.release_query(query).is_empty());
        assert!(manager.resolve_for_query(query, &exact).is_none());
        assert_eq!(
            manager.prune_unreachable(&BTreeSet::new()),
            CatalogPruneResult::Pruned {
                handles: BTreeSet::new()
            }
        );
        manager
            .acquire_static_catalogs(query, std::slice::from_ref(&exact))
            .unwrap();
        assert!(Arc::ptr_eq(
            &manager.resolve_for_query(query, &exact).unwrap(),
            &runtime
        ));
    }

    #[test]
    fn materialization_source_survives_catalog_manager_and_host_projection() {
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_execution_types::failure::{
            FailureClass, FailureEvidence, FailureProjection,
        };
        use std::error::Error;
        let connector = ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "a provider-owned rejection",
        );
        let fact = connector.failure_fact();
        let error = CatalogManagerError::from_materialization(ConnectorMaterializationError::from(
            connector,
        ));
        assert_eq!(error.failure_fact(), fact);
        let materialization = error
            .source()
            .unwrap()
            .downcast_ref::<ConnectorMaterializationError>()
            .unwrap();
        assert_eq!(
            materialization
                .source()
                .unwrap()
                .downcast_ref::<ConnectorError>()
                .unwrap()
                .kind(),
            ConnectorErrorKind::ResourceExhausted
        );
        let host = crate::HostRejection::from_domain(
            novarocks_execution_types::task_execution::status::TaskFailureCategory::ResourceExhausted,
            error,
        );
        assert_eq!(host.failure_fact(), fact);
        assert_eq!(host.failure_fact().class(), FailureClass::Resource);
        assert!(!host.detail().as_str().contains("provider-owned"));
        let failure = host.into_failure();
        let catalog = failure
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<CatalogManagerError>()
            .unwrap();
        assert_eq!(catalog.failure_fact(), fact);
        assert_eq!(
            super::cancelled_catalog_install_error()
                .failure_fact()
                .evidence(),
            FailureEvidence::StopObservation
        );
        assert_eq!(
            CatalogManagerError::NotReadyAfterInstall
                .failure_fact()
                .class(),
            FailureClass::Invariant
        );
    }

    #[test]
    fn execution_role_factory_set_rejects_duplicate_provider_id_before_admission() {
        assert!(matches!(
            ConnectorExecutionRoleBindingFactorySet::try_new([
                Arc::new(UnsupportedFactory {
                    provider_id: ConnectorProviderId::parse("iceberg").expect("static provider ID"),
                }) as Arc<dyn ConnectorExecutionRoleBindingFactory>,
                Arc::new(UnsupportedFactory {
                    provider_id: ConnectorProviderId::parse("iceberg").expect("static provider ID"),
                }) as Arc<dyn ConnectorExecutionRoleBindingFactory>,
            ]),
            Err(CatalogManagerError::InvalidConfiguration(
                "duplicate connector execution role binding factory provider kind"
            ))
        ));
    }

    #[test]
    fn concurrent_ensure_deduplicates_materialization_and_shares_runtime() {
        let manager = Arc::new(CatalogManager::<usize>::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let first_manager = Arc::clone(&manager);
        let first_calls = Arc::clone(&calls);
        let first_entered = Arc::clone(&entered);
        let first_release = Arc::clone(&release);
        let first = thread::spawn(move || {
            first_manager.ensure(query(1), properties(1), |_| {
                first_calls.fetch_add(1, Ordering::SeqCst);
                first_entered.wait();
                first_release.wait();
                Ok(42)
            })
        });
        entered.wait();
        let second_manager = Arc::clone(&manager);
        let second_calls = Arc::clone(&calls);
        let second = thread::spawn(move || {
            second_manager.ensure(query(2), properties(1), |_| {
                second_calls.fetch_add(1, Ordering::SeqCst);
                Ok(7)
            })
        });
        release.wait();
        assert_eq!(*first.join().expect("first ensure").expect("runtime"), 42);
        assert_eq!(*second.join().expect("second ensure").expect("runtime"), 42);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn failed_materialization_is_suppressed_but_never_query_reachable() {
        let manager = CatalogManager::<usize>::default();
        let catalog = properties(3);
        let handle = catalog.handle().clone();
        let error = manager
            .ensure(query(1), catalog, |_| {
                Err(CatalogManagerError::materialization_failed(
                    "credentials unavailable",
                ))
            })
            .expect_err("materialization must fail");
        assert_eq!(
            error,
            CatalogManagerError::materialization_failed("credentials unavailable")
        );
        assert!(manager.resolve(&handle).is_none());
        assert!(manager.retained_handles().contains(&handle));
        assert!(manager.query_handles(query(1)).is_empty());
    }

    #[test]
    fn retained_runtime_does_not_bypass_the_query_catalog_lease() {
        let manager = CatalogManager::<usize>::default();
        let catalog = properties(1);
        let handle = catalog.handle().clone();
        manager
            .ensure(query(1), catalog, |_| Ok(7))
            .expect("materialize runtime");
        assert_eq!(
            *manager
                .resolve_for_query(query(1), &handle)
                .expect("query owns exact handle"),
            7
        );
        manager.release_query(query(1));
        assert!(
            manager.resolve(&handle).is_some(),
            "retention keeps the runtime"
        );
        assert!(
            manager.resolve_for_query(query(1), &handle).is_none(),
            "retention must not grant decode authority after terminal release"
        );
    }

    #[test]
    fn cooldown_suppresses_repeated_transient_bind_attempts() {
        let manager = CatalogManager::<usize>::try_new(CatalogManagerConfig {
            transient_retry_cooldown: Duration::from_secs(60),
            ..CatalogManagerConfig::default()
        })
        .expect("valid manager");
        let catalog = properties(3);
        let calls = AtomicUsize::new(0);
        manager
            .ensure(query(1), catalog.clone(), |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(CatalogManagerError::materialization_failed(
                    "transient failure",
                ))
            })
            .expect_err("first materialization fails");
        assert!(
            manager
                .ensure(query(2), catalog.clone(), |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(9)
                })
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(manager.resolve(catalog.handle()).is_none());
    }

    #[test]
    fn expired_transient_suppression_allows_one_fresh_installer_and_success_clears_failure() {
        let manager = CatalogManager::<usize>::try_new(CatalogManagerConfig {
            transient_retry_cooldown: Duration::ZERO,
            ..CatalogManagerConfig::default()
        })
        .expect("valid manager");
        let catalog = properties(3);
        manager
            .ensure(query(1), catalog.clone(), |_| {
                Err(CatalogManagerError::materialization_failed(
                    "transient failure",
                ))
            })
            .expect_err("first bind fails");
        assert_eq!(
            *manager
                .ensure(query(2), catalog.clone(), |_| Ok(9))
                .expect("expired suppression permits one fresh bind"),
            9
        );
        assert_eq!(
            *manager.resolve(catalog.handle()).expect("Ready runtime"),
            9
        );
        assert_eq!(manager.query_handles(query(1)).len(), 0);
        assert_eq!(manager.query_handles(query(2)).len(), 1);
    }

    #[test]
    fn permanent_failure_waits_for_a_new_exact_handle() {
        let manager = CatalogManager::<usize>::default();
        let calls = AtomicUsize::new(0);
        let permanent =
            CatalogManagerError::from_materialization(ConnectorMaterializationError::new(
                ConnectorMaterializationErrorClass::InvalidDefinition,
                ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
                "invalid catalog definition",
            ));
        manager
            .ensure(query(1), properties(3), |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(permanent.clone())
            })
            .expect_err("permanent bind fails");
        assert!(
            manager
                .ensure(query(2), properties(3), |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(9)
                })
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *manager
                .ensure(query(3), properties(4), |_| Ok(11))
                .expect("new exact handle is independent"),
            11
        );
    }

    #[test]
    fn provider_limiter_serializes_many_exact_keys() {
        let manager = Arc::new(
            CatalogManager::<usize>::try_new(CatalogManagerConfig {
                provider_max_concurrent_binds: 1,
                ..CatalogManagerConfig::default()
            })
            .expect("valid manager"),
        );
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let run = |query, catalog: CatalogProperties| {
            let manager = Arc::clone(&manager);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            thread::spawn(move || {
                manager.ensure(query, catalog, |_| {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(25));
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(1)
                })
            })
        };
        let first = run(query(1), properties(1));
        let second = run(query(2), properties(2));
        first.join().expect("first bind").expect("first Ready");
        second.join().expect("second bind").expect("second Ready");
        assert_eq!(peak.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cancelled_provider_limiter_waiter_completes_cell_for_a_later_retry() {
        let manager = Arc::new(
            CatalogManager::<usize>::try_new(CatalogManagerConfig {
                provider_max_concurrent_binds: 1,
                transient_retry_cooldown: Duration::ZERO,
                ..CatalogManagerConfig::default()
            })
            .expect("valid manager"),
        );
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let first_manager = Arc::clone(&manager);
        let first_entered = Arc::clone(&entered);
        let first_release = Arc::clone(&release);
        let first = thread::spawn(move || {
            first_manager.ensure(query(1), properties(1), |_| {
                first_entered.wait();
                first_release.wait();
                Ok(1)
            })
        });
        entered.wait();

        let cancelled = manager.ensure_while(query(2), properties(2), || false, |_| Ok(2));
        assert!(cancelled.is_err(), "cancelled limiter waiter must fail");
        let retry_manager = Arc::clone(&manager);
        let retry = thread::spawn(move || retry_manager.ensure(query(3), properties(2), |_| Ok(3)));
        release.wait();
        first
            .join()
            .expect("first limited bind thread")
            .expect("first limited bind completes");
        assert_eq!(
            *retry
                .join()
                .expect("retry bind thread")
                .expect("the cancelled cell must be retryable"),
            3
        );
    }

    #[test]
    fn failed_suppression_capacity_evicts_lru_without_creating_query_leases() {
        let manager = CatalogManager::<usize>::try_new(CatalogManagerConfig {
            max_failed_catalogs: 1,
            transient_retry_cooldown: Duration::from_secs(60),
            ..CatalogManagerConfig::default()
        })
        .expect("valid manager");
        for (query_id, catalog) in [(1, properties(1)), (2, properties(2))] {
            manager
                .ensure(query(query_id), catalog, |_| {
                    Err(CatalogManagerError::materialization_failed(
                        "transient failure",
                    ))
                })
                .expect_err("suppressed failure");
        }
        assert_eq!(manager.retained_handles().len(), 1);
        assert!(manager.query_handles(query(1)).is_empty());
        assert!(manager.query_handles(query(2)).is_empty());
    }

    #[test]
    fn failed_suppression_ttl_expires_without_turning_failure_into_a_lease() {
        let manager = CatalogManager::<usize>::try_new(CatalogManagerConfig {
            failed_retention: Duration::from_millis(1),
            transient_retry_cooldown: Duration::from_secs(60),
            ..CatalogManagerConfig::default()
        })
        .expect("valid manager");
        let catalog = properties(1);
        let handle = catalog.handle().clone();
        manager
            .ensure(query(1), catalog, |_| {
                Err(CatalogManagerError::materialization_failed(
                    "transient failure",
                ))
            })
            .expect_err("suppressed failure");
        thread::sleep(Duration::from_millis(2));
        manager.release_query(query(1));
        assert!(!manager.retained_handles().contains(&handle));
        assert!(manager.query_handles(query(1)).is_empty());
    }

    #[test]
    fn prune_retires_failed_suppression_for_an_absent_exact_handle() {
        let manager = CatalogManager::<usize>::default();
        let catalog = properties(1);
        let handle = catalog.handle().clone();
        manager
            .ensure(query(1), catalog, |_| {
                Err(CatalogManagerError::materialization_failed(
                    "transient failure",
                ))
            })
            .expect_err("suppressed failure");
        assert!(manager.retained_handles().contains(&handle));
        assert_eq!(
            manager.prune_unreachable(&BTreeSet::new()),
            CatalogPruneResult::Pruned {
                handles: BTreeSet::new(),
            }
        );
        assert!(!manager.retained_handles().contains(&handle));
    }

    #[test]
    fn cancelled_install_never_calls_provider_or_leases_pending_handle() {
        let manager = CatalogManager::<usize>::default();
        let calls = AtomicUsize::new(0);
        let catalog = properties(1);
        let handle = catalog.handle().clone();
        assert!(
            manager
                .ensure_while(
                    query(1),
                    catalog,
                    || false,
                    |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(1)
                    }
                )
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(manager.query_handles(query(1)).is_empty());
        assert!(manager.resolve(&handle).is_none());
    }

    #[test]
    fn stale_prune_candidate_cannot_remove_a_reinstalled_handle() {
        let manager = CatalogManager::<usize>::default();
        let catalog = properties(4);
        let handle = catalog.handle().clone();
        manager
            .ensure(query(1), catalog.clone(), |_| Ok(1))
            .expect("first runtime");
        let stale_candidate = {
            let state = manager.state.lock().expect("manager state");
            state
                .entries
                .get(&handle)
                .expect("first entry")
                .ready_candidate(&handle)
                .expect("first entry is registered")
        };
        manager.release_query(query(1));
        manager.prune_unreachable(&BTreeSet::new());
        assert!(manager.resolve(&handle).is_none());

        manager
            .ensure(query(2), catalog, |_| Ok(2))
            .expect("second runtime");
        let removed = {
            let mut state = manager.state.lock().expect("manager state");
            remove_ready_candidate_if_current(&mut state, &stale_candidate)
        };
        assert!(!removed);
        assert_eq!(*manager.resolve(&handle).expect("new runtime remains"), 2);
    }

    #[test]
    fn old_and_new_catalog_versions_coexist_while_queries_hold_leases() {
        let manager = CatalogManager::<usize>::default();
        let old = properties(1);
        let new = properties(2);
        manager
            .ensure(query(1), old.clone(), |_| Ok(1))
            .expect("old runtime");
        manager
            .ensure(query(2), new.clone(), |_| Ok(2))
            .expect("new runtime");
        assert_eq!(*manager.resolve(old.handle()).expect("old resolves"), 1);
        assert_eq!(*manager.resolve(new.handle()).expect("new resolves"), 2);
        assert_eq!(manager.release_query(query(1)), BTreeSet::new());
        assert!(manager.resolve(old.handle()).is_some());
        assert!(manager.resolve(new.handle()).is_some());
    }

    #[test]
    fn pin_snapshot_counts_queries_and_exact_catalog_handles() {
        let manager = CatalogManager::<usize>::default();
        let first = properties(1);
        let second = properties(2);

        manager
            .ensure(query(1), first, |_| Ok(1))
            .expect("first catalog is leased to query one");
        manager
            .ensure(query(1), second.clone(), |_| Ok(2))
            .expect("second catalog is leased to query one");
        manager
            .ensure(query(2), second, |_| Ok(2))
            .expect("second catalog is leased to query two");

        assert_eq!(
            manager.pin_snapshot(),
            super::CatalogPinSnapshot {
                query_pins: 2,
                handle_pins: 3,
            }
        );

        manager.release_query(query(1));
        assert_eq!(
            manager.pin_snapshot(),
            super::CatalogPinSnapshot {
                query_pins: 1,
                handle_pins: 1,
            }
        );
    }

    #[test]
    fn prune_rejects_stale_reachability_without_evicting_live_catalogs() {
        let manager = CatalogManager::<usize>::default();
        let catalog = properties(1);
        let handle = catalog.handle().clone();
        manager
            .ensure(query(1), catalog, |_| Ok(1))
            .expect("runtime");
        let result = manager.prune_unreachable(&BTreeSet::new());
        assert_eq!(
            result,
            CatalogPruneResult::Rejected {
                missing_live_handles: BTreeSet::from([handle.clone()]),
            }
        );
        assert_eq!(*manager.resolve(&handle).expect("still retained"), 1);
    }

    #[test]
    fn prune_removes_unreachable_ready_entries_but_not_live_or_in_progress_entries() {
        let manager = Arc::new(CatalogManager::<usize>::default());
        let ready = properties(1);
        let ready_handle = ready.handle().clone();
        manager
            .ensure(query(1), ready, |_| Ok(1))
            .expect("ready runtime");
        manager.release_query(query(1));

        let loading = properties(2);
        let loading_handle = loading.handle().clone();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let loader_manager = Arc::clone(&manager);
        let loader_entered = Arc::clone(&entered);
        let loader_release = Arc::clone(&release);
        let thread = thread::spawn(move || {
            loader_manager.ensure(query(2), loading, |_| {
                loader_entered.wait();
                loader_release.wait();
                Ok(2)
            })
        });
        entered.wait();
        let result = manager.prune_unreachable(&BTreeSet::from([loading_handle.clone()]));
        assert_eq!(
            result,
            CatalogPruneResult::Pruned {
                handles: BTreeSet::from([ready_handle.clone()]),
            }
        );
        assert!(manager.resolve(&ready_handle).is_none());
        assert!(manager.retained_handles().contains(&loading_handle));
        release.wait();
        thread
            .join()
            .expect("loading ensure")
            .expect("loaded runtime");
    }

    #[test]
    fn release_enforces_bounded_retention_after_queries_finish() {
        let manager = CatalogManager::<usize>::try_new(CatalogManagerConfig {
            max_retained_catalogs: 1,
            ..CatalogManagerConfig::default()
        })
        .expect("valid manager");
        let first = properties(1);
        let second = properties(2);
        manager
            .ensure(query(1), first.clone(), |_| Ok(1))
            .expect("first runtime");
        manager
            .ensure(query(2), second.clone(), |_| Ok(2))
            .expect("second runtime");
        manager.release_query(query(1));
        assert!(manager.resolve(first.handle()).is_none());
        assert!(manager.resolve(second.handle()).is_some());
        manager.release_query(query(2));
        assert_eq!(manager.retained_handles().len(), 1);
        assert!(manager.resolve(first.handle()).is_none());
        assert_eq!(
            *manager
                .resolve(second.handle())
                .expect("newest stays by key order"),
            2
        );
    }

    #[test]
    fn zero_retention_limit_is_rejected() {
        assert!(matches!(
            CatalogManager::<()>::try_new(CatalogManagerConfig {
                max_retained_catalogs: 0,
                ..CatalogManagerConfig::default()
            }),
            Err(CatalogManagerError::InvalidConfiguration(
                "catalog manager must retain at least one catalog"
            ))
        ));
    }

    struct BlockingRuntimeDrop {
        entered: Option<std::sync::mpsc::Sender<()>>,
        resume: Option<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
    }
    impl Drop for BlockingRuntimeDrop {
        fn drop(&mut self) {
            if let Some(entered) = &self.entered {
                entered.send(()).expect("observe actual final runtime Drop");
                self.resume
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .recv()
                    .expect("release the original runtime destructor");
            }
        }
    }
    // Correctness only: an opaque final destructor may stall, but it cannot
    // retain the manager's metadata lock. Always release and join both real
    // threads before asserting, including the old implementation's failure.
    fn check_runtime_drop_does_not_block_other_queries(prune: bool) {
        use std::sync::{Mutex, mpsc};
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerConfig {
                max_retained_catalogs: 1,
                ..CatalogManagerConfig::default()
            })
            .unwrap(),
        );
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let runtime = manager
            .ensure(query(1), properties(1), |_| {
                Ok(BlockingRuntimeDrop {
                    entered: Some(entered_tx),
                    resume: Some(Mutex::new(resume_rx)),
                })
            })
            .unwrap();
        drop(runtime);
        if prune {
            // Retention keeps the original, now unleased entry until prune.
            assert!(manager.release_query(query(1)).is_empty());
        } else {
            // A second live catalog makes the first release exceed the real
            // configured bound without a special zero-retention test mode.
            drop(
                manager
                    .ensure(query(2), properties(2), |_| {
                        Ok(BlockingRuntimeDrop {
                            entered: None,
                            resume: None,
                        })
                    })
                    .unwrap(),
            );
        }
        let releasing = manager.clone();
        let cleanup = thread::spawn(move || {
            if prune {
                match releasing.prune_unreachable(&BTreeSet::new()) {
                    CatalogPruneResult::Pruned { handles } => handles,
                    other => panic!("the original query is no longer live: {other:?}"),
                }
            } else {
                releasing.release_query(query(1))
            }
        });
        let entered = entered_rx.recv_timeout(Duration::from_secs(5));
        let observing = manager.clone();
        let (observed_tx, observed_rx) = mpsc::channel();
        let observer = thread::spawn(move || {
            let snapshot = observing.pin_snapshot();
            observed_tx.send(snapshot).unwrap();
        });
        let observed_while_drop_blocked = observed_rx.recv_timeout(Duration::from_secs(5));
        // Cleanup is deliberately unconditional even if either observation
        // failed. A test timeout is never permission to leave a live worker.
        let resumed = resume_tx.send(());
        let removed = cleanup.join();
        let observed_exit = observer.join();
        assert!(
            entered.is_ok(),
            "the last opaque runtime holder actually entered Drop"
        );
        assert!(resumed.is_ok());
        assert_eq!(
            removed.unwrap(),
            BTreeSet::from([properties(1).handle().clone()])
        );
        observed_exit.unwrap();
        let snapshot = observed_while_drop_blocked.expect(
            "another query's metadata access must progress while a provider destructor is stalled",
        );
        assert_eq!(snapshot.query_pins, usize::from(!prune));
    }
    #[test]
    fn release_final_runtime_drop_does_not_hold_the_manager_lock() {
        check_runtime_drop_does_not_block_other_queries(false);
    }
    #[test]
    fn prune_final_runtime_drop_does_not_hold_the_manager_lock() {
        check_runtime_drop_does_not_block_other_queries(true);
    }
}
