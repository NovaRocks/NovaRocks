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

//! Closed original errors of the Connector read creator. A diagnostic is never
//! parsed back into a producer fact or a compilation/control authority.

use crate::execution_error::ExecutionFailureInput;
use crate::statement_error::StatementError;
use novarocks_connector_types::{ConnectorCodecError, ConnectorError};
use novarocks_failure_types::{FailureFact, FailureProjection, SharedFailureCause};
use std::{error::Error, fmt};

/// The original CPU packet authors the execution fact; an admission refusal,
/// when present, is retained as its exact typed supporting source as well.
#[derive(Clone, Debug)]
pub struct ConnectorReadCpuFailure {
    pub execution: ExecutionFailureInput,
    pub admission: Option<StatementError>,
}
impl fmt::Display for ConnectorReadCpuFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.execution.detail().as_str())
    }
}
impl Error for ConnectorReadCpuFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.admission.as_ref().map(|error| error as _)
    }
}
impl FailureProjection for ConnectorReadCpuFailure {
    fn failure_fact(&self) -> FailureFact {
        self.execution.fact()
    }
}

#[derive(Clone, Debug)]
pub enum ConnectorReadError {
    Connector {
        context: Option<String>,
        error: ConnectorError,
    },
    Codec {
        context: Option<String>,
        error: ConnectorCodecError,
    },
    Work {
        context: Option<String>,
        error: StatementError,
    },
    Cpu(ConnectorReadCpuFailure),
    Original(SharedFailureCause),
    Contract(String),
    /// Raw health stays in the same original job and completion Source. This
    /// variant does not invent a domain failure fact or certify actual exit.
    ActualExit(crate::api::StatementBackendHealthFailure),
}
impl ConnectorReadError {
    /// Preserve the original cause when a connector failure during planning
    /// has a specific client error code.
    pub fn into_compile(self) -> novarocks_sql::compiler::SqlCompileError {
        use novarocks_sql::compiler::SqlCompileError;
        if let Self::Connector { error, .. } = &self
            && (matches!(
                error.failure_fact().reason(),
                novarocks_failure_types::connector_reason::PARTITION_FILTER_REQUIRED
                    | novarocks_failure_types::connector_reason::INVALID_COLUMN_PROPERTY
                    | novarocks_failure_types::connector_reason::HIVE_CORRUPTED_COLUMN_STATISTICS
            ) || (error.kind() == novarocks_connector_types::ConnectorErrorKind::Unsupported
                && error.source().is_none()
                && error.public_failure_detail().is_some()))
        {
            return SqlCompileError::CompilationSource(
                self.into_original_cause().expect("connector source"),
            );
        }
        SqlCompileError::Compilation(self.to_string())
    }

    pub fn context(mut self, context: impl Into<String>) -> Self {
        let context = context.into();
        match &mut self {
            Self::Connector {
                context: target, ..
            }
            | Self::Codec {
                context: target, ..
            }
            | Self::Work {
                context: target, ..
            } => {
                *target = Some(match target.take() {
                    Some(inner) => format!("{context}: {inner}"),
                    None => context,
                })
            }
            Self::Contract(message) => *message = format!("{context}: {message}"),
            // Do not turn original CPU/health facts into contextual prose.
            Self::Cpu(_) | Self::Original(_) | Self::ActualExit(_) => {}
        }
        self
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn fact(&self) -> Option<FailureFact> {
        match self {
            Self::Connector { error, .. } => Some(error.failure_fact()),
            Self::Codec { error, .. } => Some(error.failure_fact()),
            Self::Work { error, .. } => Some(error.failure_fact()),
            Self::Cpu(error) => Some(error.execution.fact()),
            Self::Original(source) => Some(source.failure_fact()),
            Self::Contract(_) | Self::ActualExit(_) => None,
        }
    }
    /// Existing producer SharedCause is reused, not wrapped in a new cause.
    /// Contract diagnostics and raw health must be handled as those families.
    pub fn into_original_cause(self) -> Result<SharedFailureCause, Self> {
        fn original<E>(error: E) -> SharedFailureCause
        where
            E: Error + FailureProjection + Send + Sync + 'static,
        {
            Error::source(&error)
                .and_then(|source| source.downcast_ref::<SharedFailureCause>())
                .cloned()
                .unwrap_or_else(|| SharedFailureCause::new(error))
        }
        match self {
            Self::Connector { error, .. } => Ok(original(error)),
            Self::Codec { error, .. } => {
                if let Some(novarocks_scalar_types::CompileControlError::Source(source)) =
                    error.compile_control_error()
                {
                    Ok(source.clone())
                } else {
                    Ok(original(error))
                }
            }
            Self::Work { error, .. } => Ok(original(error)),
            Self::Cpu(error) => Ok(original(error)),
            Self::Original(source) => Ok(source),
            error @ (Self::Contract(_) | Self::ActualExit(_)) => Err(error),
        }
    }
}
impl From<String> for ConnectorReadError {
    fn from(value: String) -> Self {
        Self::Contract(value)
    }
}
impl From<&str> for ConnectorReadError {
    fn from(value: &str) -> Self {
        Self::Contract(value.to_owned())
    }
}
impl From<ConnectorError> for ConnectorReadError {
    fn from(error: ConnectorError) -> Self {
        Self::Connector {
            context: None,
            error,
        }
    }
}
impl From<ConnectorCodecError> for ConnectorReadError {
    fn from(error: ConnectorCodecError) -> Self {
        Self::Codec {
            context: None,
            error,
        }
    }
}
impl From<StatementError> for ConnectorReadError {
    fn from(error: StatementError) -> Self {
        Self::Work {
            context: None,
            error,
        }
    }
}
impl fmt::Display for ConnectorReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connector { context, error } => {
                if let Some(context) = context {
                    write!(f, "{context}: ")?;
                }
                fmt::Display::fmt(error, f)
            }
            Self::Codec { context, error } => {
                if let Some(context) = context {
                    write!(f, "{context}: ")?;
                }
                fmt::Display::fmt(error, f)
            }
            Self::Work { context, error } => {
                if let Some(context) = context {
                    write!(f, "{context}: ")?;
                }
                fmt::Display::fmt(error, f)
            }
            Self::Cpu(error) => fmt::Display::fmt(error, f),
            Self::Original(source) => fmt::Display::fmt(source, f),
            Self::Contract(message) => f.write_str(message),
            Self::ActualExit(_) => {
                f.write_str("original connector creator failure remains in its source")
            }
        }
    }
}
impl Error for ConnectorReadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Connector { error, .. } => Some(error),
            Self::Codec { error, .. } => Some(error),
            Self::Work { error, .. } => Some(error),
            Self::Cpu(error) => Some(error),
            Self::Original(source) => Some(source),
            Self::ActualExit(error) => Some(error.cause()),
            Self::Contract(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution_error::ExecutionFailureSite;

    #[test]
    fn explicitly_public_unsupported_read_keeps_only_its_approved_diagnostic() {
        use crate::execution_error::has_explicit_connector_detail;
        use crate::session_error::QueryServiceError;
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_scalar_types::CompileControlError;
        use novarocks_sql::compiler::SqlCompileError;

        let detail = "Unsupported input format";
        let error = ConnectorError::new(ConnectorErrorKind::Unsupported, detail)
            .with_public_failure_detail()
            .map_message(|message| format!("private object path: {message}"));
        let SqlCompileError::CompilationSource(source) = ConnectorReadError::from(error)
            .context("private relation")
            .into_compile()
        else {
            panic!("missing read admission source");
        };
        let service = QueryServiceError::from_compile_control(CompileControlError::Source(source));
        assert!(has_explicit_connector_detail(&service));
        assert_eq!(
            service.execution_failure().unwrap().detail().as_str(),
            detail
        );

        let private = ConnectorError::new(ConnectorErrorKind::Unsupported, "internal detail");
        let service = QueryServiceError::from_compile_control(CompileControlError::Source(
            SharedFailureCause::new(private),
        ));
        assert!(!has_explicit_connector_detail(&service));
    }

    #[test]
    fn original_codec_domain_and_control_source_are_not_rewrapped() {
        use novarocks_connector_types::{ConnectorCodecErrorKind, ConnectorFieldPath};
        let codec = ConnectorCodecError::from_domain(
            ConnectorFieldPath::root("relation"),
            StatementError::ArithmeticOverflow,
        );
        let original = Error::source(&codec)
            .and_then(|source| source.downcast_ref::<SharedFailureCause>())
            .unwrap()
            .clone();
        let expected = codec.failure_fact();
        assert!(matches!(codec.kind(), ConnectorCodecErrorKind::Domain(_)));
        let typed = ConnectorReadError::from(codec).context("actual relation encoder");
        assert_eq!(typed.fact(), Some(expected));
        assert_eq!(typed.into_original_cause().unwrap(), original);

        let codec = ConnectorCodecError::from(novarocks_scalar_types::CompileControlError::Source(
            original.clone(),
        ));
        assert_eq!(
            ConnectorReadError::from(codec)
                .into_original_cause()
                .unwrap(),
            original
        );
    }

    #[test]
    fn cpu_result_retains_complete_selected_input_and_typed_admission_evidence() {
        let execution = ExecutionFailureInput::new(
            StatementError::Closed.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating("original CPU executor closure"),
            ExecutionFailureSite::Coordinator,
        );
        // The selected execution fact is authoritative even if an independently
        // retained admission observation carries another class.
        let admission =
            StatementError::Cancelled(novarocks_query_admission::CancellationReason::Requested);
        let error = ConnectorReadError::Cpu(ConnectorReadCpuFailure {
            execution: execution.clone(),
            admission: Some(admission.clone()),
        });
        assert_eq!(error.fact(), Some(execution.fact()));
        let received = error.into_original_cause().unwrap();
        assert_eq!(received.failure_fact(), execution.fact());
        let retained = received.downcast_ref::<ConnectorReadCpuFailure>().unwrap();
        assert_eq!(retained.execution, execution);
        assert_eq!(retained.execution.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(retained.admission.as_ref(), Some(&admission));
        assert_eq!(
            Error::source(retained)
                .unwrap()
                .downcast_ref::<StatementError>(),
            Some(&admission)
        );
    }
}
