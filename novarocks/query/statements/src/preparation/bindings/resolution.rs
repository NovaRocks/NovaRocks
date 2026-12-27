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

use novarocks_sql::compiler::CatalogRelationMissingKind;
/// Typed result of resolving one catalog relation for an admitted request.
///
/// `Missing` is the only variant that a SQL completion adapter may project as
/// an absent relation. Every other failure terminates completion instead of
/// making an unavailable or inconsistent catalog look like a missing table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogResolutionError {
    Missing {
        kind: CatalogRelationMissingKind,
        reason: String,
    },
    Failed {
        message: String,
        error: novarocks_sql::compiler::SqlCompileError,
        original_connector: Option<
            Box<(
                novarocks_connector_types::ConnectorError,
                novarocks_failure_types::SharedFailureCause,
            )>,
        >,
    },
}

impl CatalogResolutionError {
    pub fn missing(reason: impl Into<String>) -> Self {
        Self::missing_with_kind(CatalogRelationMissingKind::Table, reason)
    }

    pub fn missing_with_kind(kind: CatalogRelationMissingKind, reason: impl Into<String>) -> Self {
        Self::Missing {
            kind,
            reason: reason.into(),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        let message = message.into();
        Self::Failed {
            error: novarocks_sql::compiler::SqlCompileError::Compilation(message.clone()),
            original_connector: None,
            message,
        }
    }

    /// Retain the producer's selected cause across statement memoization and
    /// SQL completion. A message never selects a failure classification.
    pub fn from_connector(error: novarocks_connector_types::ConnectorError) -> Self {
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_sql::compiler::SqlCompileError;
        let message = error.to_string();
        let source = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
            .cloned();
        let original_source = source
            .clone()
            .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error.clone()));
        let original_connector = Some(Box::new((error.clone(), original_source.clone())));
        let error = if let Some(source) = source {
            match source.downcast_ref::<novarocks_scalar_types::CompileControlError>() {
                Some(control) => SqlCompileError::from(control.clone()),
                None => SqlCompileError::CompilationSource(source),
            }
        } else {
            match error.kind() {
                ConnectorErrorKind::Cancelled => SqlCompileError::Cancelled,
                ConnectorErrorKind::DeadlineExceeded => SqlCompileError::DeadlineExceeded,
                ConnectorErrorKind::ResourceExhausted => SqlCompileError::ResourceExhausted,
                _ => SqlCompileError::CompilationSource(original_source),
            }
        };
        Self::Failed {
            message,
            error,
            original_connector,
        }
    }

    pub fn original_connector(
        &self,
    ) -> Option<(
        &novarocks_connector_types::ConnectorError,
        &novarocks_failure_types::SharedFailureCause,
    )> {
        match self {
            Self::Failed {
                original_connector, ..
            } => original_connector
                .as_deref()
                .map(|(error, source)| (error, source)),
            Self::Missing { .. } => None,
        }
    }

    pub fn is_object_outcome(&self) -> bool {
        use novarocks_connector_types::ConnectorErrorKind;
        matches!(self, Self::Missing { .. })
            || self.original_connector().is_some_and(|(error, _)| {
                matches!(
                    error.kind(),
                    ConnectorErrorKind::NotFound
                        | ConnectorErrorKind::PermissionDenied
                        | ConnectorErrorKind::Unsupported
                        | ConnectorErrorKind::CorruptData
                )
            })
    }

    pub fn into_compile(self) -> novarocks_sql::compiler::SqlCompileError {
        match self {
            Self::Missing { reason, .. } => {
                novarocks_sql::compiler::SqlCompileError::Compilation(reason)
            }
            Self::Failed { error, .. } => error,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Missing { reason, .. } => reason,
            Self::Failed { message, .. } => message,
        }
    }

    pub fn into_message(self) -> String {
        match self {
            Self::Missing { reason, .. } => reason,
            Self::Failed { message, .. } => message,
        }
    }
}

impl From<novarocks_sql::compiler::SqlCompileError> for CatalogResolutionError {
    fn from(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        Self::Failed {
            message: error.to_string(),
            error,
            original_connector: None,
        }
    }
}

impl std::fmt::Display for CatalogResolutionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message())
    }
}

impl std::error::Error for CatalogResolutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Missing { .. } => None,
            Self::Failed { error, .. } => Some(error),
        }
    }
}

pub type CatalogResolutionResult<T> = Result<T, CatalogResolutionError>;
