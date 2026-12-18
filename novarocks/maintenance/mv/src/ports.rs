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

//! Narrow connector-operation ports owned by the MV product.

use std::fmt;

use crate::product::{
    MvCommand, MvCreatePublicationOutcome, MvCreatedTarget, MvOperationContext, MvProductError,
    MvProductErrorKind, MvRefreshAttemptIdentity, MvStagedTarget, MvTarget,
};
use crate::publication::MvRefreshPublicationFinalizationFacts;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvConnectorFailureKind {
    InvalidRequest,
    Unavailable,
    KnownUncommitted,
    CommitUnknown,
    KnownCommittedFinalizeFailed,
    TargetReplaced,
    Corruption,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MvConnectorFailure {
    kind: MvConnectorFailureKind,
    message: String,
    original_failure: Option<novarocks_failure_types::SharedFailureCause>,
    compile_control: Option<novarocks_scalar_types::CompileControlError>,
    analyze_error: Option<novarocks_sql::analyze_error::AnalyzeError>,
}

impl MvConnectorFailure {
    pub fn new(kind: MvConnectorFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            original_failure: None,
            compile_control: None,
            analyze_error: None,
        }
    }

    pub fn with_compile_control(
        mut self,
        error: Option<novarocks_scalar_types::CompileControlError>,
    ) -> Self {
        self.compile_control = error;
        self
    }
    pub fn with_original_failure(
        mut self,
        cause: novarocks_failure_types::SharedFailureCause,
    ) -> Self {
        self.original_failure = Some(cause);
        self
    }

    pub fn original_failure(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.original_failure.as_ref()
    }

    pub fn compile_control_error(&self) -> Option<novarocks_scalar_types::CompileControlError> {
        self.compile_control.clone()
    }

    /// Retain the original typed analysis cause, never classify diagnostic text.
    pub fn with_analyze_error(
        mut self,
        error: Option<novarocks_sql::analyze_error::AnalyzeError>,
    ) -> Self {
        if matches!(
            self.kind,
            MvConnectorFailureKind::CommitUnknown
                | MvConnectorFailureKind::KnownCommittedFinalizeFailed
        ) {
            self.analyze_error = None;
            return self;
        }
        self.analyze_error = error;
        self
    }

    pub fn analyze_error(&self) -> Option<&novarocks_sql::analyze_error::AnalyzeError> {
        self.analyze_error.as_ref()
    }

    pub const fn kind(&self) -> MvConnectorFailureKind {
        self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The product keeps the connector outcome class; in particular an unknown
    /// commit cannot become a normal retryable availability error.
    pub fn into_product_error(self) -> MvProductError {
        let kind = match self.kind {
            MvConnectorFailureKind::InvalidRequest => MvProductErrorKind::InvalidRequest,
            MvConnectorFailureKind::Unavailable => MvProductErrorKind::Unavailable,
            MvConnectorFailureKind::KnownUncommitted => {
                MvProductErrorKind::ConnectorKnownUncommitted
            }
            MvConnectorFailureKind::CommitUnknown => MvProductErrorKind::CommitUnknown,
            MvConnectorFailureKind::KnownCommittedFinalizeFailed => {
                MvProductErrorKind::KnownCommittedFinalizeFailed
            }
            MvConnectorFailureKind::TargetReplaced => MvProductErrorKind::TargetReplaced,
            MvConnectorFailureKind::Corruption => MvProductErrorKind::Corruption,
        };
        let mut failure = MvProductError::new(kind, self.message)
            .with_compile_control(self.compile_control)
            .with_analyze_error(self.analyze_error);
        if let Some(cause) = self.original_failure {
            failure = failure.with_original_failure(cause);
        }
        failure
    }
}

impl fmt::Display for MvConnectorFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for MvConnectorFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.original_failure.as_ref().map(|cause| cause as _)
    }
}

/// Connector effects required by the product-owned CREATE transition.
///
/// CREATE has exactly one atomic point: the staged target and its canonical
/// documents become visible together. The port therefore exposes a staging
/// phase with no catalog-visible effect, that single publish, its pre-publish
/// compensation. It deliberately
/// exposes neither a registry nor a different MV command, so a CREATE adapter
/// cannot become a general connector host.
pub trait MvCreateConnectorPort: Send + Sync {
    /// Stage the target and freeze the connector's own field bindings.
    ///
    /// Nothing is visible in the catalog when this returns: a failure here
    /// leaves no effect, and a staged target that is never published is
    /// discarded by `abort_staged_target`.
    fn stage_target(
        &self,
        operation: MvOperationContext,
        command: &MvCommand,
    ) -> Result<MvStagedTarget, MvConnectorFailure>;

    /// Publish the staged target together with its canonical definition,
    /// interpretation and configuration documents, in one commit.
    ///
    /// This is the atomic point. The target does not exist before it and is
    /// complete after it; there is no visible empty table in between.
    fn publish_staged_target(
        &self,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> Result<MvCreatedTarget, MvConnectorFailure>;

    /// Discard a staged target that was proven not to have been published.
    ///
    /// This is not a compensating drop of a live table: it removes objects a
    /// never-visible stage left behind. An unknown publication is never
    /// aborted here.
    fn abort_staged_target(
        &self,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> Result<(), MvConnectorFailure>;
}

/// Borrowed progress of one original CREATE. Each poll may only advance its
/// named phase. The outer Source retains the raw result before dropping a
/// completed child Future, and retains every in-flight input through actual
/// exit. The product owns ordering and policy; this port owns no retry policy.
pub trait MvCreateProgressPort: Send {
    fn poll_stage_target(
        &mut self,
        cx: &mut std::task::Context<'_>,
        operation: MvOperationContext,
        command: &MvCommand,
    ) -> std::task::Poll<Result<MvStagedTarget, MvConnectorFailure>>;
    fn poll_publish_staged_target(
        &mut self,
        cx: &mut std::task::Context<'_>,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> std::task::Poll<Result<MvCreatePublicationOutcome, MvConnectorFailure>>;
    fn poll_abort_staged_target(
        &mut self,
        cx: &mut std::task::Context<'_>,
        operation: MvOperationContext,
        staged: &MvStagedTarget,
    ) -> std::task::Poll<Result<(), MvConnectorFailure>>;
    fn poll_register_target(
        &mut self,
        cx: &mut std::task::Context<'_>,
        operation: MvOperationContext,
        target: &MvCreatedTarget,
    ) -> std::task::Poll<Result<(), MvConnectorFailure>>;
}

/// Product admission is expressed as a one-operation capability, never as a
/// workload controller or a process-global lookup.
pub trait MvWorkScopePort: Send + Sync {
    fn ensure_active(&self, operation: MvOperationContext) -> Result<(), MvConnectorFailure>;
}

/// The product observes only the topology fact required for the current
/// operation.  It cannot own membership or construct role-local runtimes.
pub trait MvTopologyPort: Send + Sync {
    fn backend_count(&self) -> Result<usize, MvConnectorFailure>;
}

/// Catalog-registration effect required by CREATE after product projection.
pub trait MvCreateCatalogRegistrationPort: Send + Sync {
    fn register_target(
        &self,
        operation: MvOperationContext,
        target: &MvCreatedTarget,
    ) -> Result<(), MvConnectorFailure>;
}

/// One request-local refresh capability borrowed by the product transition.
///
/// The outer original Source retains prepared/admitted inputs, the concrete
/// known-committed continuation, raw outcomes and actual-exit custody. A Ready
/// poll means its corresponding outcome is stable before foreign F Drop.
/// Polling runs outside Source locks; an unwind retains the same Source and is
/// never permission to send another execution.
pub trait MvRefreshProgressPort: Send {
    fn poll_execute_refresh(
        &mut self,
        cx: &mut std::task::Context<'_>,
        target: &MvTarget,
        attempt: &MvRefreshAttemptIdentity,
    ) -> std::task::Poll<()>;

    fn execution_outcome(
        &self,
    ) -> Option<Result<&MvRefreshPublicationFinalizationFacts, &MvConnectorFailure>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_connector_commit_stays_unknown_to_the_product() {
        let error = MvConnectorFailure::new(MvConnectorFailureKind::CommitUnknown, "lost reply")
            .into_product_error();
        assert_eq!(error.kind(), MvProductErrorKind::CommitUnknown);
        assert_eq!(error.message(), "lost reply");
    }
    #[test]
    fn connector_control_cause_does_not_replace_commit_disposition() {
        use novarocks_scalar_types::CompileControlError;
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for kind in [
                MvConnectorFailureKind::CommitUnknown,
                MvConnectorFailureKind::InvalidRequest,
            ] {
                let ordinary =
                    MvConnectorFailure::new(kind, control.to_string()).into_product_error();
                let typed = MvConnectorFailure::new(kind, control.to_string())
                    .with_compile_control(Some(control.clone()))
                    .into_product_error();
                assert_eq!(typed.kind(), ordinary.kind());
                assert_eq!(typed.compile_control_error(), Some(control.clone()));
                assert_eq!(ordinary.compile_control_error(), None);
            }
        }
    }

    #[test]
    fn arbitrary_analysis_causes_keep_the_publication_disposition_fence() {
        use novarocks_sql::analyze_error::AnalyzeError;
        for original in [
            AnalyzeError::missing_column_name("missing position 1", None),
            AnalyzeError::duplicate_column_name("duplicate a", None),
            AnalyzeError::mismatched_column_aliases("wrong width", None),
        ] {
            let ordinary =
                MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, "admission")
                    .with_analyze_error(Some(original.clone()))
                    .into_product_error();
            assert_eq!(ordinary.analyze_error(), Some(&original));
            for kind in [
                MvConnectorFailureKind::CommitUnknown,
                MvConnectorFailureKind::KnownCommittedFinalizeFailed,
            ] {
                let product = MvConnectorFailure::new(kind, "publication outcome")
                    .with_analyze_error(Some(original.clone()))
                    .into_product_error()
                    .with_analyze_error(Some(original.clone()));
                assert_eq!(product.analyze_error(), None);
                assert_eq!(product.message(), "publication outcome");
            }
        }
    }

    #[test]
    fn pure_admission_identity_does_not_override_connector_commit_disposition() {
        use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
        use novarocks_sql::{analyze_error::AnalyzeError, compiler::SqlCompileError};
        let SqlCompileError::Analyze(analyze) =
            SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
                FunctionOverloadId::try_new("fixture/mv/connector/missing-pure-v1").unwrap(),
            ))
        else {
            panic!("missing implementation must retain analysis identity");
        };
        for (connector_kind, product_kind) in [
            (
                MvConnectorFailureKind::CommitUnknown,
                MvProductErrorKind::CommitUnknown,
            ),
            (
                MvConnectorFailureKind::KnownCommittedFinalizeFailed,
                MvProductErrorKind::KnownCommittedFinalizeFailed,
            ),
        ] {
            let connector = MvConnectorFailure::new(connector_kind, "publication outcome")
                .with_analyze_error(Some(analyze.clone()));
            assert_eq!(connector.analyze_error(), None);
            let product = connector
                .into_product_error()
                .with_analyze_error(Some(analyze.clone()));
            assert_eq!(product.kind(), product_kind);
            assert_eq!(product.message(), "publication outcome");
            assert_eq!(product.analyze_error(), None);
        }
        let diagnostic =
            MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, "Unsupported")
                .with_analyze_error(Some(AnalyzeError::internal("UnavailableImplementation")))
                .into_product_error();
        assert_eq!(diagnostic.kind(), MvProductErrorKind::InvalidRequest);
        assert_eq!(diagnostic.message(), "Unsupported");
        assert_eq!(
            diagnostic.analyze_error().unwrap().code().as_str(),
            "sql.analyze.internal"
        );
    }
}
