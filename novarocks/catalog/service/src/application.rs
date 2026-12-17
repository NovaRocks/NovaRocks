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

//! Catalog command, admission, and error contracts.

use std::{fmt, sync::Arc};

use novarocks_connector_types::{
    ConnectorInstanceId, ConnectorProviderBindingKey, ConnectorProviderId,
};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogCreateCommand {
    pub instance_id: ConnectorInstanceId,
    pub display_name: String,
    /// Exact USING connector. None exists until the legacy CREATE entry retires.
    pub connector_name: Option<String>,
    pub properties: Vec<(String, String)>,
    pub if_not_exists: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogDropCommand {
    pub instance_id: ConnectorInstanceId,
    pub if_exists: bool,
}

/// The exact identity that query/runtime consumers may admit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogRuntimeObservation {
    pub source_entry_id: Uuid,
    pub instance_id: ConnectorInstanceId,
    pub provider_id: ConnectorProviderId,
    pub generation: u64,
}

/// One immutable read of a locally admitted runtime and the exact logical
/// configuration whose successful installation published that generation.
/// This fact grants no Provider I/O, generation lease or mutation permission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogConfigurationObservation {
    pub runtime: CatalogRuntimeObservation,
    pub control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    pub configuration: Arc<crate::CatalogLogicalConfig>,
    pub session_defaults: Arc<novarocks_connector_api::connector::ConnectorSessionDefaults>,
    /// The locally installed provider binding verified in this observation.
    pub binding_key: ConnectorProviderBindingKey,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogConfigurationAdmission {
    Absent,
    Unavailable { reason: String },
    Ready(CatalogConfigurationObservation),
}

impl CatalogConfigurationAdmission {
    pub fn require_ready(
        self,
        instance_id: &ConnectorInstanceId,
    ) -> Result<CatalogConfigurationObservation, CatalogApplicationError> {
        match self {
            Self::Ready(observation) => Ok(observation),
            Self::Absent => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::NotFound,
                format!("unknown catalog `{}`", instance_id.as_str()),
            )),
            Self::Unavailable { reason } => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Unavailable,
                format!(
                    "catalog `{}` is unavailable on this coordinator: {reason}",
                    instance_id.as_str()
                ),
            )),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogAdmission {
    Absent,
    Unavailable { reason: String },
    Ready(CatalogRuntimeObservation),
}

impl CatalogAdmission {
    pub fn require_ready(
        self,
        instance_id: &ConnectorInstanceId,
    ) -> Result<CatalogRuntimeObservation, CatalogApplicationError> {
        match self {
            Self::Ready(observation) => Ok(observation),
            Self::Absent => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::NotFound,
                format!("unknown catalog `{}`", instance_id.as_str()),
            )),
            Self::Unavailable { reason } => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Unavailable,
                format!(
                    "catalog `{}` is unavailable on this coordinator: {reason}",
                    instance_id.as_str()
                ),
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogApplicationErrorKind {
    Interrupted,
    InvalidRequest,
    NotFound,
    AlreadyExists,
    Conflict,
    Unavailable,
    Internal,
    UnsupportedSourceMode,
    DesiredStateEnumerationIncomplete,
    UnsupportedOperation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogApplicationError {
    kind: CatalogApplicationErrorKind,
    message: String,
    source: Option<novarocks_failure_types::SharedFailureCause>,
}

impl CatalogApplicationError {
    pub fn from_domain<E>(kind: CatalogApplicationErrorKind, cause: E) -> Self
    where
        E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        let source = novarocks_failure_types::SharedFailureCause::new(cause);
        Self {
            kind,
            message: source.detail().into(),
            source: Some(source),
        }
    }
    pub fn source_failure(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.source.as_ref()
    }

    pub fn new(kind: CatalogApplicationErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    pub const fn kind(&self) -> CatalogApplicationErrorKind {
        self.kind
    }
}

impl fmt::Display for CatalogApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CatalogApplicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|cause| cause as &dyn std::error::Error)
    }
}
impl novarocks_failure_types::FailureProjection for CatalogApplicationError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass as C, FailureFact, FailureReason, domain};
        if let Some(source) = &self.source {
            return source.failure_fact();
        }
        let (class, reason) = match self.kind {
            CatalogApplicationErrorKind::InvalidRequest => (C::Data, 900),
            CatalogApplicationErrorKind::NotFound => (C::Dependency, 901),
            CatalogApplicationErrorKind::AlreadyExists => (C::Data, 902),
            CatalogApplicationErrorKind::Conflict => (C::Dependency, 903),
            CatalogApplicationErrorKind::Unavailable => (C::Dependency, 904),
            CatalogApplicationErrorKind::Internal => (C::Unexpected, 905),
            CatalogApplicationErrorKind::UnsupportedSourceMode => (C::Unsupported, 906),
            CatalogApplicationErrorKind::DesiredStateEnumerationIncomplete => (C::Dependency, 907),
            CatalogApplicationErrorKind::Interrupted => (C::Invariant, 908),
            CatalogApplicationErrorKind::UnsupportedOperation => (C::Unsupported, 909),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::METADATA, std::num::NonZeroU16::new(reason).unwrap()),
        )
    }
}

/// Built-in system names never enter external catalog mutation admission.
/// These pure checks are reused before process admission and by the domain
/// mutation author, so source mode or malformed properties cannot hide them.
pub fn validate_catalog_create_name(
    instance: &novarocks_connector_types::ConnectorInstanceId,
) -> Result<(), CatalogApplicationError> {
    if instance
        .as_str()
        .eq_ignore_ascii_case(novarocks_catalog_types::naming::SYSTEM_CATALOG)
    {
        return Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::AlreadyExists,
            "the built-in system catalog already exists",
        ));
    }
    Ok(())
}
pub fn validate_catalog_drop_name(
    instance: &novarocks_connector_types::ConnectorInstanceId,
) -> Result<(), CatalogApplicationError> {
    if instance
        .as_str()
        .eq_ignore_ascii_case(novarocks_catalog_types::naming::SYSTEM_CATALOG)
    {
        return Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::UnsupportedOperation,
            "the built-in system catalog is read-only",
        ));
    }
    Ok(())
}

// Design: ADR-0343 (docs/adr/ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md)
/// Shared by the statement and its service call. Once a memory change is
/// published, subsequent materialization failures cannot undo that effect.
pub struct CatalogMutationReceipt {
    publication: novarocks_connector_api::connector::ConnectorPublication,
    committed: std::sync::Mutex<bool>,
}

impl CatalogMutationReceipt {
    pub fn for_memory_publication(
        publication: novarocks_connector_api::connector::ConnectorPublication,
    ) -> Self {
        Self {
            publication,
            committed: std::sync::Mutex::new(false),
        }
    }

    pub(crate) fn authorize_memory_mutation(
        &self,
    ) -> Result<(), novarocks_connector_types::ConnectorError> {
        self.publication.authorize()
    }

    pub fn has_committed_effect(&self) -> bool {
        *self.committed.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn record_memory_refusal(&self) {
        self.publication.observe(
            Some(novarocks_connector_types::LakePublicationDisposition::KnownUncommitted),
            false,
            true,
        );
    }

    pub(crate) fn record_memory_commit(&self) {
        *self.committed.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.publication.observe(
            Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted),
            false,
            true,
        );
    }
}

pub(crate) fn memory_mutation_unsupported() -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::UnsupportedSourceMode,
        "catalog mutation requires the development memory source",
    )
}

/// The Catalog application's command and admission dependency.
pub trait CatalogApplicationPort: Send + Sync {
    /// Pure source-mode admission.
    fn require_catalog_mutation_admission(&self) -> Result<(), CatalogApplicationError> {
        Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::Unavailable,
            "catalog mutation admission is unavailable",
        ))
    }

    /// Observation only. Implementations without this capability must report
    /// unsupported rather than inventing an empty, healthy catalog set.
    fn catalog_activity_sources(
        &self,
    ) -> Result<
        Vec<novarocks_connector_api::connector::CatalogActivitySource>,
        CatalogApplicationError,
    > {
        Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::Unavailable,
            "Catalog activity observation is unavailable",
        ))
    }

    fn create_catalog(
        &self,
        command: CatalogCreateCommand,
    ) -> Result<CatalogRuntimeObservation, CatalogApplicationError>;

    fn drop_catalog(&self, command: CatalogDropCommand) -> Result<(), CatalogApplicationError>;

    fn create_catalog_in_memory<'a>(
        &'a self,
        _command: CatalogCreateCommand,
        _receipt: &'a CatalogMutationReceipt,
    ) -> futures::future::BoxFuture<'a, Result<CatalogRuntimeObservation, CatalogApplicationError>>
    {
        Box::pin(async { Err(memory_mutation_unsupported()) })
    }

    fn drop_catalog_in_memory<'a>(
        &'a self,
        _command: CatalogDropCommand,
        _receipt: &'a CatalogMutationReceipt,
    ) -> futures::future::BoxFuture<'a, Result<(), CatalogApplicationError>> {
        Box::pin(async { Err(memory_mutation_unsupported()) })
    }

    fn admit_catalog(&self, instance_id: &ConnectorInstanceId) -> CatalogAdmission;

    /// Read-only admission and installed configuration from the same local
    /// generation. Implementations may not synthesize an empty configuration
    /// or combine an admission with a later desired-state/configuration read.
    fn admit_catalog_configuration(
        &self,
        _instance_id: &ConnectorInstanceId,
    ) -> CatalogConfigurationAdmission {
        CatalogConfigurationAdmission::Unavailable {
            reason: "catalog admission configuration observation is unavailable".to_owned(),
        }
    }
}

/// The local runtime publication sink supplied by the query-owning application.
///
/// Catalog owns which runtime observation is valid; a consumer owns how that
/// observation becomes query-local resolution state.
pub trait CatalogRuntimePublisherSink: Send + Sync {
    fn publish_catalog_runtime(
        &self,
        observation: CatalogRuntimeObservation,
    ) -> Result<(), CatalogApplicationError>;

    fn unpublish_catalog_runtime(
        &self,
        instance_id: &ConnectorInstanceId,
        generation: u64,
    ) -> Result<(), CatalogApplicationError>;

    /// The catalog is now admissible, not merely resolvable.
    ///
    /// Publication makes the SQL name resolve; admission is the later moment
    /// when the catalog answers `admit_catalog` with a ready observation. A
    /// consumer whose work needs the catalog itself -- rather than just its
    /// name -- has to wait for this one, and the two are deliberately separate
    /// because the window between them is where a half-installed generation
    /// lives.
    ///
    /// Admission has already happened when this is called, so it returns
    /// nothing: a consumer cannot refuse it, and a consumer that fails must
    /// not be able to unadmit the catalog.
    fn catalog_runtime_admitted(&self, instance_id: &ConnectorInstanceId) {
        let _ = instance_id;
    }
}
