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

use novarocks_connector_types::ConnectorRangeScope;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use novarocks_secret::SecretValue;

use super::read_stack::{ConnectorWorkDelivery, ConnectorWorkObservation};
use super::{
    CatalogHandle, CatalogProperties, ConnectorError, ConnectorErrorKind,
    ConnectorVendedCredentialLeaseCollectionPort, ConnectorVendedCredentialLeaseSink,
    CredentialLeaseId, CredentialSetBinding, CredentialSetId, StorageAccessDomainId,
    StorageCredentialScope,
};
use novarocks_resource_api::stop::{StopSource, StopToken};

/// A clonable operation owner may expose liveness to connector I/O without
/// exposing authorization, request resources or a mutable lifecycle handle.
pub trait ConnectorOperationControl: Send + Sync {
    fn check_active(&self) -> Result<(), ConnectorError>;
}

/// The host-owned, monotonic deadline for query work in one process.
#[derive(Clone, Debug)]
pub struct ConnectorDeadline(Arc<Mutex<DeadlineState>>);

#[derive(Debug)]
struct DeadlineState {
    at: Instant,
    changed: Option<StopSource>,
}

impl ConnectorDeadline {
    pub fn new(deadline: Instant) -> Self {
        Self(Arc::new(Mutex::new(DeadlineState {
            at: deadline,
            changed: None,
        })))
    }

    pub fn current(&self) -> Instant {
        self.0.lock().expect("connector deadline lock").at
    }

    pub fn shorten(&self, candidate: Instant) -> bool {
        let changed = {
            let mut state = self.0.lock().expect("connector deadline lock");
            if candidate >= state.at {
                return false;
            }
            state.at = candidate;
            state.changed.take()
        };
        if let Some(changed) = changed {
            changed.request_stop();
        }
        true
    }

    async fn shortened_since(&self, observed: Instant) {
        loop {
            let change = {
                let mut state = self.0.lock().expect("connector deadline lock");
                if state.at < observed {
                    return;
                }
                state.changed.get_or_insert_with(StopSource::new).view()
            };
            change.stopped().await;
        }
    }
}

impl PartialEq for ConnectorDeadline {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[derive(Clone)]
struct OperationDeadline {
    cap: Instant,
    query: Option<ConnectorDeadline>,
}

impl OperationDeadline {
    fn fixed(cap: Instant) -> Self {
        Self { cap, query: None }
    }

    fn current(&self) -> Instant {
        self.query
            .as_ref()
            .map_or(self.cap, |query| self.cap.min(query.current()))
    }
}

/// A read-only, allocation-free clone of an existing operation's control.
/// It shares the original stop view and absolute deadline.
/// It carries no storage/credential projection, capacity, or activity lease.
#[derive(Clone)]
pub struct ConnectorOperationControlView {
    deadline: OperationDeadline,
    stop: StopToken,
}
const OPERATION_CANCELLED_DETAIL: &str = "connector operation was cancelled";
const OPERATION_DEADLINE_DETAIL: &str = "connector operation deadline elapsed";

impl ConnectorOperationControlView {
    pub fn deadline(&self) -> Instant {
        self.deadline.current()
    }

    /// The caller owns its timer and re-arms it when this original deadline shortens.
    pub async fn deadline_shortened_since(&self, observed: Instant) {
        match &self.deadline.query {
            Some(query) => query.shortened_since(observed).await,
            None => std::future::pending().await,
        }
    }
    /// One failed check creates one String from one of these closed literals.
    /// This excludes the inline ConnectorError and grants no capacity.
    pub const fn failure_backing_bytes() -> usize {
        if OPERATION_CANCELLED_DETAIL.len() > OPERATION_DEADLINE_DETAIL.len() {
            OPERATION_CANCELLED_DETAIL.len()
        } else {
            OPERATION_DEADLINE_DETAIL.len()
        }
    }
}
impl ConnectorOperationControl for ConnectorOperationControlView {
    fn check_active(&self) -> Result<(), ConnectorError> {
        check_operation_control(self.deadline(), &self.stop)
    }
}

fn check_operation_control(deadline: Instant, stop: &StopToken) -> Result<(), ConnectorError> {
    if stop.is_stopped() {
        return Err(ConnectorError::observed_cancellation(
            OPERATION_CANCELLED_DETAIL,
        ));
    }
    if Instant::now() >= deadline {
        return Err(ConnectorError::observed_deadline(OPERATION_DEADLINE_DETAIL));
    }
    Ok(())
}

/// Runtime-only identity for fair scan I/O scheduling. This does not belong in
/// a connector handle or a frozen plan: placement and attempt identity are
/// known only when the backend binds the scan node.
/// One non-wire, attempt-local sidecar shared by every clone of an admitted
/// request context. Connectors may retain private frozen planning state here,
/// but the sidecar itself has no serialization or Debug path and is released
/// with the final owning request context.
#[derive(Clone, Default)]
pub struct ConnectorRequestScope {
    extensions: Arc<Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>>,
}

impl ConnectorRequestScope {
    /// Requested fixed header of the same attempt-local sidecar. Extension
    /// entries/payloads remain their actual creators' admitted backing.
    pub fn fixed_backing_layout() -> Result<
        std::alloc::Layout,
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
    > {
        novarocks_scalar_types::owned_resources::layout::arc_layout(std::alloc::Layout::new::<
            Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
        >())
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Return the one connector-private extension of type `T` for this attempt.
    /// Construction runs while holding only this short in-memory registry lock;
    /// extensions must not perform I/O in their constructors.
    pub fn extension_or_insert_with<T>(&self, make: impl FnOnce() -> T) -> Arc<T>
    where
        T: Any + Send + Sync,
    {
        let mut extensions = self
            .extensions
            .lock()
            .expect("connector request scope lock");
        if let Some(existing) = extensions.get(&TypeId::of::<T>()) {
            return Arc::clone(existing)
                .downcast::<T>()
                .expect("connector request scope extension type");
        }
        let extension = Arc::new(make());
        extensions.insert(
            TypeId::of::<T>(),
            Arc::clone(&extension) as Arc<dyn Any + Send + Sync>,
        );
        extension
    }
}

/// A non-secret target presented to the query-scoped storage capability.
///
/// The table binding chooses the set. The actual unmodified file location
/// selects one scope inside it, never a credential from another table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageAccessRequest {
    owner: CatalogHandle,
    set_id: CredentialSetId,
    location: Arc<str>,
}

impl StorageAccessRequest {
    pub fn try_new(
        owner: CatalogHandle,
        set_id: CredentialSetId,
        location: impl AsRef<str>,
    ) -> Result<Self, ConnectorError> {
        let location = location.as_ref();
        if location.starts_with("s3n://") {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "s3n file access is not supported",
            ));
        }
        let (authority, path) = location
            .strip_prefix("s3://")
            .or_else(|| location.strip_prefix("s3a://"))
            .and_then(|rest| rest.split_once('/'))
            .ok_or_else(invalid_storage_route)?;
        if authority.is_empty()
            || authority.contains(['@', ':'])
            || path.is_empty()
            || location.contains(['?', '#', '\\'])
            || location.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(invalid_storage_route());
        }
        Ok(Self {
            owner,
            set_id,
            location: Arc::from(location),
        })
    }

    pub const fn set_id(&self) -> CredentialSetId {
        self.set_id
    }

    pub fn owner(&self) -> &CatalogHandle {
        &self.owner
    }

    pub fn location(&self) -> &str {
        &self.location
    }
}

/// Process-local, query-attempt-bound storage access authority.
///
/// The RPC wire never contains this trait object. A request context receives
/// it only after the BE has admitted the exact query attempt and captured its
/// lifecycle lease state.
pub trait ConnectorStorageResolver: Send + Sync {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError>;
}

/// Material one consumer was handed rather than acquired.
///
/// It exists only where the resolver and the consumer are the same process:
/// the coordinator resolves against leases its own connector already produced.
/// A consumer on another node is never seeded — material does not travel — so
/// this is absent there and the authority acquires for itself (CAD-1 D1).
#[derive(Clone)]
pub struct VendedS3SeedMaterial {
    not_after_unix_ms: Option<i64>,
    access_key_id: SecretValue,
    secret_access_key: SecretValue,
    session_token: SecretValue,
}

impl VendedS3SeedMaterial {
    pub const fn new(
        not_after_unix_ms: Option<i64>,
        access_key_id: SecretValue,
        secret_access_key: SecretValue,
        session_token: SecretValue,
    ) -> Self {
        Self {
            not_after_unix_ms,
            access_key_id,
            secret_access_key,
            session_token,
        }
    }

    pub const fn not_after_unix_ms(&self) -> Option<i64> {
        self.not_after_unix_ms
    }

    pub const fn access_key_id(&self) -> &SecretValue {
        &self.access_key_id
    }

    pub const fn secret_access_key(&self) -> &SecretValue {
        &self.secret_access_key
    }

    pub const fn session_token(&self) -> &SecretValue {
        &self.session_token
    }
}

impl fmt::Debug for VendedS3SeedMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VendedS3SeedMaterial")
            .field("not_after_unix_ms", &self.not_after_unix_ms)
            .field("material", &"[REDACTED]")
            .finish()
    }
}

/// One successful vended S3 selection.
///
/// It names a scope and how to acquire for it. Material rides along only when
/// the resolver is in the consumer's own process, and is redacted from Debug.
#[derive(Clone)]
pub struct ResolvedVendedS3Access {
    acquisition_scope: Option<ConnectorRequestScope>,
    storage_access_domain_id: StorageAccessDomainId,
    lease_id: CredentialLeaseId,
    epoch: u64,
    binding: CredentialSetBinding,
    matched_prefix: StorageCredentialScope,
    /// How this consumer acquires for itself, if authorized.
    renewal_path: Option<crate::connector::CredentialRenewalPath>,
    /// Present only when the resolver is in the consumer's own process.
    seed_grant: Option<super::VendedS3SeedGrantId>,
    seed: Option<VendedS3SeedMaterial>,
    /// The provider capability this consumer already holds, when the resolver
    /// and the consumer share a process.
    ///
    /// The coordinator planned the query, so the catalog client that observed
    /// the response is here; it renews through that rather than by
    /// authenticating an announced path. An execution node never has one --
    /// it is a capability, not a value, and capabilities do not travel
    /// (CAD-1 D1).
    provider: Option<super::VendedS3InProcessAcquisition>,
}

impl ResolvedVendedS3Access {
    pub fn new(
        storage_access_domain_id: StorageAccessDomainId,
        lease_id: CredentialLeaseId,
        epoch: u64,
        binding: CredentialSetBinding,
        matched_prefix: StorageCredentialScope,
        renewal_path: Option<crate::connector::CredentialRenewalPath>,
        seed_grant: Option<super::VendedS3SeedGrantId>,
        seed: Option<VendedS3SeedMaterial>,
    ) -> Self {
        Self {
            storage_access_domain_id,
            lease_id,
            epoch,
            binding,
            matched_prefix,
            renewal_path,
            seed_grant,
            seed,
            provider: None,
            acquisition_scope: None,
        }
    }

    /// A worker retains its first acquisition for the lifetime of the
    /// announcement when the catalog has disabled automatic renewal.
    pub fn with_acquisition_scope(mut self, scope: ConnectorRequestScope) -> Self {
        self.acquisition_scope = Some(scope);
        self
    }

    pub fn acquisition_scope(&self) -> Option<&ConnectorRequestScope> {
        self.acquisition_scope.as_ref()
    }

    /// Attach the in-process provider capability this consumer already holds.
    ///
    /// Only a resolver running in the consumer's own process may call this.
    pub fn with_provider(mut self, provider: super::VendedS3InProcessAcquisition) -> Self {
        self.provider = Some(provider);
        self
    }

    pub const fn storage_access_domain_id(&self) -> StorageAccessDomainId {
        self.storage_access_domain_id
    }

    pub const fn lease_id(&self) -> CredentialLeaseId {
        self.lease_id
    }

    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    pub const fn binding(&self) -> CredentialSetBinding {
        self.binding
    }

    pub const fn set_id(&self) -> CredentialSetId {
        self.binding.set_id
    }

    pub const fn refresh_enabled(&self) -> bool {
        self.binding.refresh_enabled
    }

    pub fn matched_prefix(&self) -> &StorageCredentialScope {
        &self.matched_prefix
    }

    /// The acquisition path for this selection, when one was advertised.
    ///
    /// Initial acquisition is independent of the refresh policy.
    pub fn renewal_path(&self) -> Option<&crate::connector::CredentialRenewalPath> {
        self.renewal_path.as_ref()
    }

    /// The original local seed authorization, retained even after its material
    /// expires. This identity grants no signing or acquisition capability.
    pub const fn seed_grant(&self) -> Option<super::VendedS3SeedGrantId> {
        self.seed_grant
    }

    /// Usable material handed over with this selection, when present.
    pub const fn seed(&self) -> Option<&VendedS3SeedMaterial> {
        self.seed.as_ref()
    }

    /// The in-process provider capability, when this consumer holds one.
    pub fn provider(&self) -> Option<&super::VendedS3InProcessAcquisition> {
        self.provider.as_ref()
    }
}

impl fmt::Debug for ResolvedVendedS3Access {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedVendedS3Access")
            .field("storage_access_domain_id", &self.storage_access_domain_id)
            .field("lease_id", &self.lease_id)
            .field("epoch", &self.epoch)
            .field("matched_prefix", &self.matched_prefix)
            .field("seed", &self.seed)
            .field("provider", &self.provider.is_some())
            .finish()
    }
}

/// The host-owned origin of this connector operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorRequestInitiation {
    Statement,
    Background,
}

/// The original statement supplies this capability independently of its
/// current I/O scope, stop token and evidence budget.
pub trait ConnectorPublicationAuthority: Send + Sync {
    fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>>;
}

/// One business operation. A delete may authorize multiple ordered batches.
/// A definitive observation replaces pending evidence for this operation only.
pub trait ConnectorPublicationOperation: Send + Sync {
    fn authorize(&self) -> bool;
    fn observe(
        &self,
        disposition: Option<super::LakePublicationDisposition>,
        confirmed_deletion: bool,
        finished: bool,
    );
}

#[derive(Clone)]
enum PublicationScope {
    Independent,
    Statement(Option<Arc<dyn ConnectorPublicationAuthority>>),
    OriginalCleanup(
        novarocks_connector_types::ConnectorMutationOperationId,
        Arc<super::ConnectorCatalogMutationOperation>,
    ),
}

#[derive(Clone)]
pub struct ConnectorPublication(Option<Arc<dyn ConnectorPublicationOperation>>);

impl ConnectorPublication {
    /// Claim the next call immediately before handing off to the transport.
    pub fn authorize(&self) -> Result<(), ConnectorError> {
        if self
            .0
            .as_ref()
            .is_some_and(|operation| !operation.authorize())
        {
            return Err(ConnectorError::observed_cancellation(
                "Statement publication is closed",
            ));
        }
        Ok(())
    }

    pub fn observe(
        &self,
        disposition: Option<super::LakePublicationDisposition>,
        confirmed_deletion: bool,
        finished: bool,
    ) {
        if let Some(operation) = &self.0 {
            operation.observe(disposition, confirmed_deletion, finished);
        }
    }
}

type SessionProjection = dyn Fn(
        &novarocks_connector_types::LocalConnectorBindingKey,
        novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> super::read_stack::ConnectorCatalogSession
    + Send
    + Sync;

#[derive(Clone)]
pub struct ConnectorRequestContext {
    query_credentials: novarocks_connector_types::QueryCredentials,
    catalog_credentials: Option<novarocks_connector_types::CatalogCredentials>,
    statement_session: Option<Arc<super::read_stack::ConnectorSession>>,
    catalog_overrides: Option<Arc<SessionProjection>>,
    publication: PublicationScope,
    // Design: ADR-0156. Operation control and authorized access do not imply
    // task memory admission; the BE factory receives that separately.
    deadline: OperationDeadline,
    // A restriction inherited from an already-positive necessary finalization.
    // It grants no dispatch, source or capacity. Independent cleanup retains
    // this restriction for later publications without shortening its own phase.
    necessary_finalization_deadline_cap: Option<Instant>,
    stop: StopToken,
    storage_resolver: Option<Arc<dyn ConnectorStorageResolver>>,
    credential_set_id: Option<CredentialSetId>,
    vended_credential_lease_sink: Option<Arc<dyn ConnectorVendedCredentialLeaseSink>>,
    vended_credential_lease_collection: Option<ConnectorVendedCredentialLeaseCollectionPort>,
    request_scope: ConnectorRequestScope,
    execution_source: Option<ConnectorScanBinding>,
    physical_read_bytes: Option<super::ConnectorIoBytes>,
    io_admission: Option<std::sync::Weak<dyn super::ConnectorIoAdmissionPort>>,
    metadata_cpu: Option<Arc<dyn super::ConnectorMetadataCpuPort>>,
    io_phase: Option<super::ConnectorIoPermit>,
    io_weak_phase: Option<super::ConnectorIoWeakPhase>,
    reuse_original_table_preparation: bool,
    fresh_catalog_observation_required: bool,
    identity: novarocks_connector_types::OperationIdentity,
    definer: Option<novarocks_connector_types::ConnectorIdentity>,
}

/// The original Task scope and memory entrypoints for a single scan.
#[derive(Clone)]
pub struct ConnectorScanBinding {
    range_scope: ConnectorRangeScope,
    observation: ConnectorWorkObservation,
    delivery: ConnectorWorkDelivery,
}

impl ConnectorScanBinding {
    pub fn new(
        range_scope: ConnectorRangeScope,
        observation: ConnectorWorkObservation,
        delivery: ConnectorWorkDelivery,
    ) -> Self {
        Self {
            range_scope,
            observation,
            delivery,
        }
    }

    pub const fn range_scope(&self) -> ConnectorRangeScope {
        self.range_scope
    }

    pub const fn observation(&self) -> &ConnectorWorkObservation {
        &self.observation
    }

    pub const fn delivery(&self) -> &ConnectorWorkDelivery {
        &self.delivery
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(range_scope: ConnectorRangeScope) -> Self {
        Self::new(range_scope, Default::default(), Default::default())
    }
}

/// Connector context for metadata observation and scan negotiation.
///
/// Planning never owns an execution-attempt credential collector.  Connectors
/// may use the host-installed FE metadata access capability, but they cannot
/// contribute credentials to a future BE attempt through this context.
#[derive(Clone)]
pub struct ConnectorPlanningContext {
    request: ConnectorRequestContext,
}

impl ConnectorPlanningContext {
    pub fn try_from_request(request: ConnectorRequestContext) -> Result<Self, ConnectorError> {
        if request.storage_resolver.is_some()
            || request.credential_set_id.is_some()
            || request.vended_credential_lease_sink.is_some()
            || request.vended_credential_lease_collection.is_some()
            || request.execution_source.is_some()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Connector planning context cannot own attempt storage or credential capabilities",
            ));
        }
        Ok(Self { request })
    }

    pub const fn request(&self) -> &ConnectorRequestContext {
        &self.request
    }
}

/// Connector context for instantiating one execution attempt from frozen scan
/// semantics.  Attempt-only SPI accepts this type instead of a planning
/// context, so a connector cannot use reacquisition to renegotiate metadata,
/// projection, predicates, limits, or snapshots.
#[derive(Clone)]
pub struct ConnectorAttemptContext {
    request: ConnectorRequestContext,
}

impl ConnectorAttemptContext {
    pub fn from_admitted_request(mut request: ConnectorRequestContext) -> Self {
        // An FE metadata author is not an execution-attempt capability.
        request.metadata_cpu = None;
        Self { request }
    }

    pub const fn request(&self) -> &ConnectorRequestContext {
        &self.request
    }
}

impl ConnectorRequestContext {
    pub fn with_query_credentials(
        mut self,
        credentials: novarocks_connector_types::QueryCredentials,
    ) -> Self {
        self.query_credentials = credentials;
        self
    }

    pub fn with_catalog_credentials(
        mut self,
        credentials: Option<novarocks_connector_types::CatalogCredentials>,
    ) -> Self {
        self.catalog_credentials = credentials;
        self
    }

    /// A definer rebuilds the reader even when it has the same name as the caller.
    pub fn catalog_credentials(&self) -> Option<&novarocks_connector_types::CatalogCredentials> {
        if self.is_definer() || self.access_identity().is_none() {
            return None;
        }
        self.catalog_credentials.as_ref()
    }

    pub fn login_override(
        &self,
        handle: &CatalogHandle,
    ) -> Option<&novarocks_connector_types::LoginOverride> {
        self.query_credentials.get(handle)
    }

    pub fn with_statement_session(
        mut self,
        session: super::read_stack::ConnectorSession,
        overrides: Arc<SessionProjection>,
    ) -> Self {
        self.statement_session = Some(Arc::new(session));
        self.catalog_overrides = Some(overrides);
        self
    }
    pub fn statement_session(&self) -> Option<&super::read_stack::ConnectorSession> {
        self.statement_session.as_deref()
    }
    pub fn metadata_session(
        &self,
        key: &novarocks_connector_types::LocalConnectorBindingKey,
        runtime: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<Option<super::read_stack::ConnectorSession>, ConnectorError> {
        match (&self.statement_session, &self.catalog_overrides) {
            (Some(session), Some(project)) => session
                .as_ref()
                .clone()
                .try_with_properties(project(key, runtime))
                .map(Some),
            _ => Ok(None),
        }
    }

    pub fn try_new(
        deadline: Instant,
        stop: StopToken,
        identity: novarocks_connector_types::OperationIdentity,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            query_credentials: Default::default(),
            catalog_credentials: None,
            statement_session: None,
            catalog_overrides: None,
            publication: PublicationScope::Independent,
            deadline: OperationDeadline::fixed(deadline),
            necessary_finalization_deadline_cap: None,
            stop,
            storage_resolver: None,
            credential_set_id: None,
            vended_credential_lease_sink: None,
            vended_credential_lease_collection: None,
            request_scope: ConnectorRequestScope::new(),
            execution_source: None,
            physical_read_bytes: None,
            io_admission: None,
            metadata_cpu: None,
            io_phase: None,
            io_weak_phase: None,
            reuse_original_table_preparation: false,
            fresh_catalog_observation_required: false,
            definer: None,
            identity,
        })
    }

    pub fn try_new_with_query_deadline(
        original: &ConnectorDeadline,
        stop: StopToken,
        identity: novarocks_connector_types::OperationIdentity,
    ) -> Result<Self, ConnectorError> {
        let mut request = Self::try_new(original.current(), stop, identity)?;
        request.deadline.query = Some(original.clone());
        Ok(request)
    }

    /// The statement will consume the same observed table in two serial read
    /// preparations. A connector may keep completed immutable preparation in
    /// the original request scope under its existing payload receipt.
    pub fn with_original_table_preparation_reuse(mut self) -> Self {
        self.reuse_original_table_preparation = true;
        self
    }

    pub const fn reuses_original_table_preparation(&self) -> bool {
        self.reuse_original_table_preparation
    }

    /// Explicit same-action capability; never inferred from request extensions.
    pub fn with_io_admission(mut self, port: Arc<dyn super::ConnectorIoAdmissionPort>) -> Self {
        self.io_admission = Some(Arc::downgrade(&port));
        self
    }
    pub fn io_admission(&self) -> Option<&std::sync::Weak<dyn super::ConnectorIoAdmissionPort>> {
        self.io_admission.as_ref()
    }

    /// Install the same FE action's authenticated metadata CPU author.
    /// This capability never authorizes an execution attempt or a new Root.
    pub fn with_metadata_cpu(mut self, port: Arc<dyn super::ConnectorMetadataCpuPort>) -> Self {
        self.metadata_cpu = Some(port);
        self
    }

    pub fn metadata_cpu(&self) -> Option<&Arc<dyn super::ConnectorMetadataCpuPort>> {
        self.metadata_cpu.as_ref()
    }

    /// Continue the SAME already-admitted position in a nested serial request
    /// (for example credential acquisition before signing). It grants no new
    /// position; include_dependency still asks the original atomic D author.
    pub fn with_io_phase(mut self, phase: super::ConnectorIoPermit) -> Self {
        self.io_phase = Some(phase);
        self.io_weak_phase = None;
        self
    }
    pub fn with_io_weak_phase(mut self, phase: super::ConnectorIoWeakPhase) -> Self {
        self.io_phase = None;
        self.io_weak_phase = Some(phase);
        self
    }
    pub fn io_weak_phase(&self) -> Option<&super::ConnectorIoWeakPhase> {
        self.io_weak_phase.as_ref()
    }
    pub fn io_phase(&self) -> Option<&super::ConnectorIoPermit> {
        self.io_phase.as_ref()
    }

    /// The original journal has already entered an existing obligation. Keep
    /// its exact scope/lease/I/O source while using that obligation's independent
    /// stop/deadline. This method itself grants no dispatch or capacity.
    pub fn for_existing_obligation(&self, deadline: Instant, stop: StopToken) -> Self {
        let mut context = self.clone();
        context.deadline = OperationDeadline::fixed(deadline);
        context.stop = stop;
        context
    }

    /// Preserve the upper bound of an already-authorized necessary finalization.
    /// This is only a restriction, never evidence of Applied or new authority.
    /// The phase owner still chooses the actual control deadline: independent
    /// cleanup must not inherit this deadline as its own time budget.
    pub fn with_necessary_finalization_deadline_cap(mut self, deadline: Instant) -> Self {
        self.necessary_finalization_deadline_cap = Some(
            self.necessary_finalization_deadline_cap
                .map_or(deadline, |existing| existing.min(deadline)),
        );
        self
    }

    pub const fn necessary_finalization_deadline_cap(&self) -> Option<Instant> {
        self.necessary_finalization_deadline_cap
    }

    /// A nested preparation budget may only shorten the admitted deadline.
    /// All stop, authority, request-scope and execution capabilities are retained.
    pub fn with_earlier_deadline(mut self, deadline: Instant) -> Self {
        self.deadline.cap = self.deadline.cap.min(deadline);
        self
    }

    /// Mark a SQL context even if only reads are possible. Missing authority
    /// is a preparation error only when an actual publication is requested.
    pub fn with_statement_publication(
        mut self,
        authority: Option<Arc<dyn ConnectorPublicationAuthority>>,
    ) -> Self {
        self.publication = PublicationScope::Statement(authority);
        self
    }

    pub fn with_publication_from(mut self, original: &Self) -> Result<Self, ConnectorError> {
        if original.identity != self.identity {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Publication belongs to a different operation",
            ));
        }
        self.publication = original.publication.clone();
        self.statement_session = original.statement_session.clone();
        self.query_credentials = original.query_credentials.clone();
        self.catalog_credentials = original.catalog_credentials.clone();
        self.catalog_overrides = original.catalog_overrides.clone();
        self.definer = original.definer.clone();
        Ok(self)
    }

    /// Only already-owned, identity-fenced artifacts may be reclaimed after
    /// a business stop. Neither a new CREATE nor a later write can reuse it.
    pub fn for_original_mv_cleanup(
        mut self,
        id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: &super::ConnectorCatalogMutationOperation,
    ) -> Result<Self, ConnectorError> {
        use super::{
            ConnectorCatalogMutationOperation as Mutation, ConnectorMaterializedViewMutation,
        };
        match operation {
            Mutation::MaterializedView(ConnectorMaterializedViewMutation::CompensateCreate {
                ..
            }) => {}
            Mutation::PurgeTable {
                expected_properties,
                ..
            } if !expected_properties.is_empty() => {}
            _ => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "MV cleanup requires the original view UUID or fenced storage",
                ));
            }
        }
        self.publication = PublicationScope::OriginalCleanup(id, Arc::new(operation.clone()));
        Ok(self)
    }

    /// Check the original SQL capability before entering a Connector. This is
    /// preparation only. The actual call still needs a fresh handoff.
    pub fn check_catalog_mutation(
        &self,
        id: novarocks_connector_types::ConnectorMutationOperationId,
        operation: &super::ConnectorCatalogMutationOperation,
    ) -> Result<(), ConnectorError> {
        match &self.publication {
            PublicationScope::Statement(None) => Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statement mutation requires its original publication authority",
            )),
            PublicationScope::OriginalCleanup(expected, target)
                if id != *expected || target.as_ref() != operation =>
            {
                Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Cleanup cannot authorize a different mutation",
                ))
            }
            _ => Ok(()),
        }
    }

    pub fn open_catalog_publication(
        &self,
        id: [u8; 16],
    ) -> Result<ConnectorPublication, ConnectorError> {
        if let PublicationScope::OriginalCleanup(expected, _) = &self.publication
            && expected.to_bytes() == id
        {
            return Ok(ConnectorPublication(None));
        }
        self.open_publication()
    }

    pub fn open_publication(&self) -> Result<ConnectorPublication, ConnectorError> {
        match &self.publication {
            PublicationScope::Independent => Ok(ConnectorPublication(None)),
            PublicationScope::Statement(Some(authority)) => authority
                .operation()
                .map(|operation| ConnectorPublication(Some(operation)))
                .ok_or_else(|| {
                    ConnectorError::observed_cancellation("Statement publication has closed")
                }),
            PublicationScope::OriginalCleanup(..) => Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Cleanup cannot authorize a different publication",
            )),
            PublicationScope::Statement(None) => Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Statement mutation requires its original publication authority",
            )),
        }
    }

    /// The operation identity is independent of storage access and credentials.
    pub const fn identity(&self) -> &novarocks_connector_types::OperationIdentity {
        &self.identity
    }

    /// Identity for this reference. The original operation owns publication
    /// and cancellation even when a stored definition changes the reader.
    pub fn access_identity(&self) -> Option<&novarocks_connector_types::ConnectorIdentity> {
        match &self.identity {
            novarocks_connector_types::OperationIdentity::Statement(owner) => {
                Some(self.definer.as_ref().unwrap_or(owner))
            }
            novarocks_connector_types::OperationIdentity::Background => None,
        }
    }

    /// Equal names and groups do not imply inheritance of the caller's credentials.
    pub fn definer(&self) -> Option<&novarocks_connector_types::ConnectorIdentity> {
        self.definer.as_ref()
    }

    pub fn is_definer(&self) -> bool {
        self.definer.is_some()
    }

    /// Restore the original reader when the next binding belongs to the statement.
    pub fn with_statement_reader(mut self) -> Self {
        if self.definer.take().is_some()
            && let novarocks_connector_types::OperationIdentity::Statement(owner) = &self.identity
            && let Some(session) = &mut self.statement_session
        {
            Arc::make_mut(session).set_user(owner.user().clone());
        }
        self
    }

    pub fn with_definer(mut self, identity: novarocks_connector_types::ConnectorIdentity) -> Self {
        if let Some(session) = &mut self.statement_session {
            Arc::make_mut(session).set_user(identity.user().clone());
        }
        self.definer = Some(identity);
        self
    }

    pub fn node_version(&self) -> Option<&str> {
        self.statement_session()?.node_version()
    }

    pub const fn initiation(&self) -> ConnectorRequestInitiation {
        match &self.identity {
            novarocks_connector_types::OperationIdentity::Statement(_) => {
                ConnectorRequestInitiation::Statement
            }
            novarocks_connector_types::OperationIdentity::Background => {
                ConnectorRequestInitiation::Background
            }
        }
    }

    /// Bind this context to the reservation-owned attempt sidecar. A retry
    /// receives a newly minted scope, so no request-bound connector state can
    /// cross an attempt boundary.
    pub fn with_request_scope(mut self, request_scope: ConnectorRequestScope) -> Self {
        self.request_scope = request_scope;
        self
    }

    /// Installs the Task owner's scan scope and its original memory entrypoints.
    pub fn with_execution_source(mut self, binding: ConnectorScanBinding) -> Self {
        self.metadata_cpu = None;
        self.execution_source = Some(binding);
        self
    }

    /// Install one scan binding's physical input and optional source recorders.
    /// The scan stream reads this binding's total. Only its write-only
    /// recorder should accompany the request into file operations.
    pub fn with_physical_read_bytes(mut self, bytes: super::ConnectorIoBytes) -> Self {
        self.physical_read_bytes = Some(bytes);
        self
    }

    pub const fn physical_read_bytes(&self) -> Option<&super::ConnectorIoBytes> {
        self.physical_read_bytes.as_ref()
    }

    pub fn range_scope(&self) -> Option<ConnectorRangeScope> {
        self.scan_binding().map(ConnectorScanBinding::range_scope)
    }

    pub const fn scan_binding(&self) -> Option<&ConnectorScanBinding> {
        self.execution_source.as_ref()
    }

    /// Add a child operation's independent stop without replacing the
    /// request's original cancellation authority or absolute deadline.
    pub fn with_additional_stop(mut self, stop: StopToken) -> Self {
        self.stop = StopToken::any_of(self.stop, [stop]);
        self
    }

    /// Derive a post-commit observation context without carrying read-only
    /// connector materializations across an external effect. The deadline,
    /// cancellation, and installed capabilities remain the
    /// same; only connector-private request-scope state is fresh.
    pub fn after_external_effect(mut self) -> Self {
        self.request_scope = ConnectorRequestScope::new();
        self.fresh_catalog_observation_required = true;
        self
    }

    /// Whether the caller crossed a known external-effect boundary and the
    /// next connector metadata observation must not reuse a generation cache.
    pub const fn fresh_catalog_observation_required(&self) -> bool {
        self.fresh_catalog_observation_required
    }

    /// Bind this operation to the exact set captured for one table access.
    pub fn with_credential_set_id(mut self, id: CredentialSetId) -> Self {
        self.credential_set_id = Some(id);
        self
    }

    pub const fn credential_set_id(&self) -> Option<CredentialSetId> {
        self.credential_set_id
    }

    /// Installs a local capability after query admission. It is intentionally
    /// a builder step rather than a wire constructor argument.
    pub fn with_storage_resolver(
        mut self,
        storage_resolver: Arc<dyn ConnectorStorageResolver>,
    ) -> Self {
        self.storage_resolver = Some(storage_resolver);
        self
    }

    /// Installs the FE-local collector that owns vended metadata-response
    /// credentials for one query attempt. This remains a request-local
    /// capability and is never encoded on a wire. Query materialization later
    /// decorates its cloned context with each exact catalog generation.
    pub fn with_vended_credential_lease_sink(
        mut self,
        sink: Arc<dyn ConnectorVendedCredentialLeaseSink>,
    ) -> Self {
        self.vended_credential_lease_sink = Some(sink);
        self.vended_credential_lease_collection = None;
        self
    }

    /// Decorate one metadata call with the exact catalog properties acquired
    /// by query materialization. Calling this without the query-wide sink is
    /// invalid; a vended connector otherwise remains fail-closed.
    pub fn with_vended_credential_lease_collection(
        mut self,
        catalog_properties: CatalogProperties,
    ) -> Result<Self, ConnectorError> {
        let sink = self.vended_credential_lease_sink.clone().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "vended credential lease collection requires a query-attempt sink",
            )
        })?;
        self.vended_credential_lease_collection = Some(
            ConnectorVendedCredentialLeaseCollectionPort::new(catalog_properties, sink),
        );
        Ok(self)
    }

    /// Retain the admitted resolver and set binding for a terminal operation.
    /// The terminal path may reload catalog metadata, but it must
    /// not ingest a second vended response after the attempt's descriptor set
    /// has been frozen and sent over Init.
    pub fn without_vended_credential_lease_sink(mut self) -> Self {
        self.vended_credential_lease_sink = None;
        self.vended_credential_lease_collection = None;
        self
    }

    /// Project an admitted request onto the planning boundary. Planning may
    /// retain deadlines and cancellation, but
    /// it cannot resolve attempt storage or collect credentials for a future
    /// execution attempt.
    pub fn without_attempt_capabilities(mut self) -> Self {
        self.storage_resolver = None;
        self.credential_set_id = None;
        self.vended_credential_lease_sink = None;
        self.vended_credential_lease_collection = None;
        self.execution_source = None;
        self
    }

    /// Project only the existing control; do not clone credential properties.
    pub fn original_operation_control(&self) -> ConnectorOperationControlView {
        ConnectorOperationControlView {
            deadline: self.deadline.clone(),
            stop: self.stop.clone(),
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline.current()
    }

    pub fn stop(&self) -> &StopToken {
        &self.stop
    }

    pub fn is_cancelled(&self) -> bool {
        self.stop.is_stopped()
    }

    pub fn storage_resolver(&self) -> Option<&Arc<dyn ConnectorStorageResolver>> {
        self.storage_resolver.as_ref()
    }

    /// The base query-attempt sink before a metadata call decorates it with
    /// one exact catalog generation.
    pub fn vended_credential_lease_sink(
        &self,
    ) -> Option<&Arc<dyn ConnectorVendedCredentialLeaseSink>> {
        self.vended_credential_lease_sink.as_ref()
    }

    /// The vended credential contribution port, when this request was created
    /// for an admitted distributed query attempt.
    pub fn vended_credential_lease_collection(
        &self,
    ) -> Option<&ConnectorVendedCredentialLeaseCollectionPort> {
        self.vended_credential_lease_collection.as_ref()
    }

    /// Inspect an already installed development grant without creating one.
    #[cfg(novarocks_dev_controls)]
    pub fn test_request_scope_extension<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        self.request_scope
            .extensions
            .lock()
            .expect("connector request scope lock")
            .get(&TypeId::of::<T>())
            .cloned()?
            .downcast::<T>()
            .ok()
    }

    /// Obtain connector-private state shared by all clones of this admitted
    /// attempt context. This is local process state only; it must not be put
    /// into connector handles, plans, or any transport payload.
    pub fn request_scope_extension_or_insert_with<T>(&self, make: impl FnOnce() -> T) -> Arc<T>
    where
        T: Any + Send + Sync,
    {
        self.request_scope.extension_or_insert_with(make)
    }
}

impl ConnectorOperationControl for ConnectorRequestContext {
    fn check_active(&self) -> Result<(), ConnectorError> {
        check_operation_control(self.deadline(), &self.stop)
    }
}

fn invalid_storage_route() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "invalid vended storage access route",
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::{
        ConnectorDeadline, ConnectorOperationControl, ConnectorPlanningContext,
        ConnectorRangeScope, ConnectorRequestContext, ConnectorRequestInitiation,
        ConnectorStorageResolver, ResolvedVendedS3Access, StorageAccessRequest,
        VendedS3SeedMaterial,
    };
    use crate::connector::{
        CatalogHandle, CatalogName, CatalogProperties, CatalogVersion, ConnectorError,
        ConnectorErrorKind, ConnectorName, ConnectorVendedCredentialLeaseSink, CredentialLeaseId,
        CredentialSetBinding, CredentialSetId, CredentialSource, StorageAccessDomainId,
        StorageCredentialScope, VendedS3CredentialLeaseContribution,
    };
    use novarocks_resource_api::stop::StopSource;
    use novarocks_secret::SecretValue;

    use super::ConnectorScanBinding;

    #[tokio::test]
    async fn node_execution_deadline_shortens_an_existing_operation_and_its_waiter() {
        let now = Instant::now();
        let stop = StopSource::new();
        let original = ConnectorDeadline::new(now + Duration::from_secs(60));
        let request = ConnectorRequestContext::try_new_with_query_deadline(
            &original,
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_earlier_deadline(now + Duration::from_secs(30));
        let control = request.original_operation_control();
        assert_eq!(control.deadline(), now + Duration::from_secs(30));
        let cleanup = request.for_existing_obligation(now + Duration::from_secs(90), stop.view());
        let waiting = control.deadline_shortened_since(control.deadline());
        tokio::pin!(waiting);
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("original operation has not reached its deadline"),
            _ = std::future::ready(()) => {}
        }

        assert!(original.shorten(now));
        assert!(!original.shorten(now + Duration::from_secs(60)));
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("already-registered waiter observes the shorter deadline");
        assert_eq!(request.deadline(), now);
        assert!(control.check_active().is_err());
        assert_eq!(cleanup.deadline(), now + Duration::from_secs(90));
        assert!(cleanup.check_active().is_ok());
    }

    #[test]
    fn shortening_preparation_keeps_original_scope_capabilities_and_stop() {
        let stop = StopSource::new();
        let original_deadline = Instant::now() + Duration::from_secs(30);
        let original = ConnectorRequestContext::try_new(
            original_deadline,
            stop.view(),
            novarocks_connector_types::OperationIdentity::Background,
        )
        .unwrap()
        .with_storage_resolver(Arc::new(RejectingResolver))
        .with_vended_credential_lease_sink(Arc::new(RejectingSink));
        let scope =
            original.request_scope_extension_or_insert_with(|| String::from("original scope"));
        let earlier = Instant::now() + Duration::from_secs(3);
        let shortened = original
            .clone()
            .with_earlier_deadline(earlier)
            .with_earlier_deadline(original_deadline + Duration::from_secs(30));
        assert_eq!(shortened.deadline(), earlier);
        assert!(Arc::ptr_eq(
            &scope,
            &shortened.request_scope_extension_or_insert_with(|| String::from("replaced"))
        ));
        assert!(Arc::ptr_eq(
            original.storage_resolver().unwrap(),
            shortened.storage_resolver().unwrap()
        ));
        assert!(Arc::ptr_eq(
            original.vended_credential_lease_sink().unwrap(),
            shortened.vended_credential_lease_sink().unwrap()
        ));
        assert_eq!(
            shortened.initiation(),
            ConnectorRequestInitiation::Background
        );
        stop.request_stop();
        assert_eq!(
            shortened.check_active().unwrap_err().kind(),
            ConnectorErrorKind::Cancelled
        );
    }

    #[test]
    fn request_identity_and_initiation_survive_projections() {
        for (identity, initiation) in [
            (
                novarocks_connector_types::testkit::statement_operation_identity(),
                ConnectorRequestInitiation::Statement,
            ),
            (
                novarocks_connector_types::OperationIdentity::Background,
                ConnectorRequestInitiation::Background,
            ),
        ] {
            let request = ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(30),
                StopSource::new().view(),
                identity.clone(),
            )
            .expect("request");
            assert_eq!(request.initiation(), initiation);
            assert_eq!(request.identity(), &identity);
            let obligation =
                request.for_existing_obligation(Instant::now(), StopSource::new().view());
            assert_eq!(obligation.identity(), &identity);
            assert_eq!(
                request.clone().after_external_effect().identity(),
                &identity
            );
            assert_eq!(
                request.clone().after_external_effect().initiation(),
                initiation
            );
            let projected = request
                .clone()
                .with_storage_resolver(Arc::new(RejectingResolver))
                .with_vended_credential_lease_sink(Arc::new(RejectingSink))
                .without_attempt_capabilities();
            assert_eq!(projected.initiation(), initiation);
            let planning =
                ConnectorPlanningContext::try_from_request(projected).expect("planning projection");
            assert_eq!(planning.request().initiation(), initiation);
            assert_eq!(planning.request().identity(), &identity);
        }
    }

    #[test]
    fn admitted_stop_reaches_every_request_clone_without_changing_deadline() {
        let owner = StopSource::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        let request = ConnectorRequestContext::try_new(
            deadline,
            owner.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request");
        let clone = request.clone();
        owner.request_stop();
        assert!(clone.is_cancelled());
        assert_eq!(clone.deadline(), deadline);
        assert_eq!(
            clone.check_active().expect_err("stopped request").kind(),
            ConnectorErrorKind::Cancelled
        );
    }

    struct RejectingSink;

    struct RejectingResolver;

    impl ConnectorStorageResolver for RejectingResolver {
        fn resolve_vended_s3(
            &self,
            _request: &StorageAccessRequest,
        ) -> Result<ResolvedVendedS3Access, ConnectorError> {
            unreachable!("planning context construction must reject the resolver")
        }
    }

    impl ConnectorVendedCredentialLeaseSink for RejectingSink {
        fn offer_vended_s3_credential_lease(
            &self,
            _catalog_properties: &CatalogProperties,
            _contribution: VendedS3CredentialLeaseContribution,
        ) -> Result<(), ConnectorError> {
            unreachable!("planning context construction must reject the sink")
        }
    }

    #[test]
    fn range_scope_is_exact_and_does_not_cross_the_planning_boundary() {
        for parts in [
            (0, 0, 1, 3, 4, 5),
            (1, 2, 0, 3, 4, 5),
            (1, 2, 1, 0, 0, 5),
            (1, 2, 1, 3, 4, -1),
        ] {
            assert!(
                ConnectorRangeScope::for_test(parts.0, parts.1, parts.2, parts.3, parts.4, parts.5,)
                    .is_err()
            );
        }
        let scope = ConnectorRangeScope::for_test(1, 2, 3, 4, 5, 6).expect("exact scope");
        let request = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request")
        .with_execution_source(ConnectorScanBinding::for_test(scope));
        assert_eq!(request.clone().range_scope(), Some(scope));
        assert!(ConnectorPlanningContext::try_from_request(request.clone()).is_err());
        let planning = request.without_attempt_capabilities();
        assert_eq!(planning.range_scope(), None);
        assert!(planning.scan_binding().is_none());
        ConnectorPlanningContext::try_from_request(planning).expect("planning projection");
    }

    #[test]
    fn resolved_access_debug_redacts_secret_material() {
        let access = ResolvedVendedS3Access::new(
            StorageAccessDomainId::from_bytes([1; 32]),
            CredentialLeaseId::try_from_bytes([2; 16]).expect("lease"),
            1,
            CredentialSetBinding {
                set_id: CredentialSetId::new(),
                ordinal: 0,
                refresh_enabled: false,
                source: CredentialSource::Table,
            },
            StorageCredentialScope::try_from_prefix("s3://bucket/table").expect("prefix"),
            None,
            Some(novarocks_connector_types::testkit::vended_s3_seed_grant_id()),
            Some(VendedS3SeedMaterial::new(
                Some(42),
                SecretValue::new("access-canary"),
                SecretValue::new("secret-canary"),
                SecretValue::new("token-canary"),
            )),
        );
        let rendered = format!("{access:?}");
        assert!(!rendered.contains("access-canary"));
        assert!(!rendered.contains("secret-canary"));
        assert!(!rendered.contains("token-canary"));
    }

    #[test]
    fn post_effect_observation_uses_a_fresh_connector_scope() {
        struct ConnectorMarker;

        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let before = context.request_scope_extension_or_insert_with(|| ConnectorMarker);
        let after = context.clone().after_external_effect();
        let observed = after.request_scope_extension_or_insert_with(|| ConnectorMarker);

        assert!(after.fresh_catalog_observation_required());
        assert!(!Arc::ptr_eq(&before, &observed));
        assert_eq!(context.deadline(), after.deadline());
    }

    #[test]
    fn planning_context_rejects_attempt_credential_collection() {
        let base = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        assert!(ConnectorPlanningContext::try_from_request(base.clone()).is_ok());
        let resolver_decorated = base
            .clone()
            .with_storage_resolver(Arc::new(RejectingResolver));
        assert!(ConnectorPlanningContext::try_from_request(resolver_decorated).is_err());
        let attempt_decorated = base.with_vended_credential_lease_sink(Arc::new(RejectingSink));
        assert!(ConnectorPlanningContext::try_from_request(attempt_decorated).is_err());

        let catalog_properties = CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("planning-projection").expect("catalog"),
                CatalogVersion::from_bytes([2; 32]),
            ),
            ConnectorName::parse("test").expect("connector"),
            1,
            Vec::new(),
            Vec::new(),
        )
        .expect("properties");
        let projected = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_storage_resolver(Arc::new(RejectingResolver))
        .with_vended_credential_lease_sink(Arc::new(RejectingSink))
        .with_vended_credential_lease_collection(catalog_properties)
        .expect("collection")
        .without_attempt_capabilities();
        assert!(ConnectorPlanningContext::try_from_request(projected).is_ok());
    }

    #[test]
    fn metadata_cpu_is_an_explicit_same_action_capability_and_is_attenuated_for_attempts() {
        use crate::connector::{
            ConnectorAttemptContext, ConnectorMetadataCpuInput, ConnectorMetadataCpuPort,
        };
        use std::task::{Context, Poll};
        struct NotInvoked;
        impl ConnectorMetadataCpuPort for NotInvoked {
            fn submit_metadata_in(
                &self,
                _: &mut Option<ConnectorMetadataCpuInput>,
            ) -> Result<(), ConnectorError> {
                panic!("context projection must not execute CPU");
            }
            fn poll_finished(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                panic!("context projection must not poll CPU");
            }
            fn poll_closed(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
                panic!("context projection must not close CPU");
            }
            fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
                None
            }
        }
        let stop = StopSource::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        let original = ConnectorRequestContext::try_new(
            deadline,
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        assert!(original.metadata_cpu().is_none());
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = Arc::new(NotInvoked);
        let original = original.with_metadata_cpu(cpu.clone());
        for projected in [
            original.clone(),
            original.clone().with_earlier_deadline(deadline),
            original.clone().after_external_effect(),
        ] {
            assert!(Arc::ptr_eq(projected.metadata_cpu().unwrap(), &cpu));
            assert_eq!(projected.deadline(), deadline);
        }
        let attempt = ConnectorAttemptContext::from_admitted_request(original.clone());
        assert!(attempt.request().metadata_cpu().is_none());
        let scoped = original
            .clone()
            .with_execution_source(ConnectorScanBinding::for_test(
                ConnectorRangeScope::for_test(1, 2, 3, 4, 5, 6).unwrap(),
            ));
        assert!(scoped.metadata_cpu().is_none());
        stop.request_stop();
        assert_eq!(
            original.check_active().unwrap_err().kind(),
            ConnectorErrorKind::Cancelled
        );
    }
}

#[cfg(test)]
mod control_failure_geometry_tests {
    use super::*;
    use novarocks_failure_types::{FailureEvidence, FailureProjection};
    #[test]
    fn original_control_failure_strings_fit_their_actual_author_quote() {
        let stopped = novarocks_resource_api::stop::StopSource::new();
        stopped.request_stop();
        let cancelled = check_operation_control(
            Instant::now() + std::time::Duration::from_secs(60),
            &stopped.view(),
        )
        .unwrap_err();
        let running = novarocks_resource_api::stop::StopSource::new();
        let deadline = check_operation_control(Instant::now(), &running.view()).unwrap_err();
        assert_eq!(cancelled.kind(), ConnectorErrorKind::Cancelled);
        assert_eq!(deadline.kind(), ConnectorErrorKind::DeadlineExceeded);
        assert_eq!(cancelled.message(), OPERATION_CANCELLED_DETAIL);
        assert_eq!(deadline.message(), OPERATION_DEADLINE_DETAIL);
        for error in [cancelled, deadline] {
            assert_eq!(
                error.failure_fact().evidence(),
                FailureEvidence::StopObservation
            );
            assert!(
                error.message().len() <= ConnectorOperationControlView::failure_backing_bytes()
            );
        }
    }
}
