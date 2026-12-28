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

//! Resolved execution options and typed Coordinator execution failures.

use novarocks_physical_plan::PipelineDopDomain;
use std::fmt;
/// Calculate pipeline degree-of-parallelism (DOP) for a fragment instance.
///
/// StarRocks behavior:
/// - If `pipeline_dop > 0`, use it as-is (from FE session variable).
/// - Otherwise, default to half of configured executor threads.
fn calc_pipeline_dop(pipeline_dop: i32) -> i32 {
    if pipeline_dop > 0 {
        return pipeline_dop;
    }

    // Auto mode: use half of configured executor threads
    ((std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        / 2)
    .max(1)) as i32
}

/// Choose the largest allowed task width no greater than the query's requested
/// width. A whole-relation fragment can require one driver even when another
/// fragment in the same query is allowed to use the full query width.
pub fn select_fragment_pipeline_dop(
    domain: PipelineDopDomain,
    requested: i32,
) -> Result<i32, String> {
    let requested = u32::try_from(requested)
        .ok()
        .filter(|dop| *dop > 0)
        .ok_or_else(|| {
            "query pipeline DOP must be positive before fragment submission".to_owned()
        })?;
    if domain.min == 0 || domain.max < domain.min {
        return Err("fragment pipeline DOP domain is invalid".to_owned());
    }
    let capped = requested.min(domain.max);
    let selected = if domain.requires_power_of_two {
        1_u32 << capped.ilog2()
    } else {
        capped
    };
    if selected < domain.min {
        return Err(format!(
            "fragment pipeline DOP domain {}..={} cannot satisfy requested DOP {requested}",
            domain.min, domain.max
        ));
    }
    i32::try_from(selected)
        .map_err(|_| "selected fragment pipeline DOP exceeds wire width".to_owned())
}

use novarocks_execution_types::query_options::QueryOptions;

/// Query options resolved by core before ownership crosses into coordinator.
///
/// The runtime representation stays private; coordinator only receives stable
/// scalar views needed to schedule, submit, and time out work.
pub struct ResolvedQueryOptions {
    runtime: QueryOptions,
}

impl ResolvedQueryOptions {
    pub fn from_upstream(options: Option<QueryOptions>) -> Self {
        let mut runtime = options.unwrap_or_default();
        let pipeline_dop = calc_pipeline_dop(runtime.pipeline_dop.unwrap_or_default());
        debug_assert!(pipeline_dop > 0, "resolved pipeline DOP must be positive");
        runtime.pipeline_dop = Some(pipeline_dop);
        Self { runtime }
    }

    pub fn submission_options(&self) -> SubmissionOptionsView {
        SubmissionOptionsView {
            pipeline_dop: self
                .runtime
                .pipeline_dop
                .expect("core resolves pipeline DOP before request handoff"),
        }
    }

    /// Frozen execution options exposed to the Coordinator only for its
    /// role-owned RPC wire projection.  This does not provide lifecycle
    /// construction or a mutable execution handle.
    pub fn runtime_options(&self) -> &QueryOptions {
        &self.runtime
    }
}

/// Supply the runtime defaults for synthetic executions.
pub fn synthetic_query_options() -> QueryOptions {
    QueryOptions::default()
}

/// Freeze a completed plan's per-instance driver range from the same resolved
/// query DOP that its eventual RPC request will use. Backend count controls
/// placement, not the number of drivers inside one placed fragment instance.
pub fn completed_plan_dop_domain(
    options: Option<&QueryOptions>,
) -> Result<novarocks_physical_plan::PipelineDopDomain, String> {
    let resolved = ResolvedQueryOptions::from_upstream(options.cloned())
        .submission_options()
        .pipeline_dop();
    let max = u32::try_from(resolved)
        .ok()
        .filter(|dop| (1..=novarocks_physical_plan::MAX_PIPELINE_DOP).contains(dop))
        .ok_or_else(|| format!("resolved query pipeline DOP {resolved} exceeds the plan limit"))?;
    Ok(novarocks_physical_plan::PipelineDopDomain {
        min: 1,
        max,
        requires_power_of_two: false,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmissionOptionsView {
    pipeline_dop: i32,
}

impl SubmissionOptionsView {
    pub const fn pipeline_dop(self) -> i32 {
        self.pipeline_dop
    }
}

/// Stable error categories exposed by the coordinator boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DistributedQueryErrorKind {
    ContractViolation,
    Rejected,
    Failed,
}

/// A coordinator failure that core can surface without naming a coordinator
/// implementation or coordinator state type.
#[derive(Clone, Debug, Eq, PartialEq)]
enum DistributedQueryErrorBody {
    Coordinator(String),
    Execution(Box<crate::execution_error::ExecutionFailureInput>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DistributedQueryError {
    domain_source: Option<novarocks_execution_types::failure::SharedFailureCause>,
    kind: DistributedQueryErrorKind,
    body: DistributedQueryErrorBody,
    compile_control: Option<novarocks_scalar_types::CompileControlError>,
}

impl DistributedQueryError {
    /// An already selected execution input cannot become preparation text.
    pub fn from_execution(input: crate::execution_error::ExecutionFailureInput) -> Self {
        Self {
            domain_source: None,
            kind: DistributedQueryErrorKind::Failed,
            body: DistributedQueryErrorBody::Execution(Box::new(input)),
            compile_control: None,
        }
    }

    pub fn execution_failure(&self) -> Option<&crate::execution_error::ExecutionFailureInput> {
        match &self.body {
            DistributedQueryErrorBody::Execution(input) => Some(input),
            DistributedQueryErrorBody::Coordinator(_) => None,
        }
    }

    pub fn new(kind: DistributedQueryErrorKind, message: impl Into<String>) -> Self {
        Self {
            domain_source: None,
            kind,
            body: DistributedQueryErrorBody::Coordinator(message.into()),
            compile_control: None,
        }
    }

    pub fn from_source(
        kind: DistributedQueryErrorKind,
        source: novarocks_execution_types::failure::SharedFailureCause,
    ) -> Self {
        use novarocks_failure_types::FailureProjection;
        let input = crate::execution_error::ExecutionFailureInput::new(
            source.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating_display(format_args!(
                "attempt initialization failed in its owning domain (reason {})",
                source.failure_fact().reason(),
            )),
            crate::execution_error::ExecutionFailureSite::Coordinator,
        );
        let mut error = Self::from_execution(input);
        error.kind = kind;
        error.domain_source = Some(source);
        error
    }

    pub fn from_compile(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        use novarocks_scalar_types::CompileControlError;
        use novarocks_sql::compiler::SqlCompileError;
        match error {
            SqlCompileError::Cancelled => {
                Self::from_compile_control(CompileControlError::Cancelled)
            }
            SqlCompileError::DeadlineExceeded => {
                Self::from_compile_control(CompileControlError::DeadlineExceeded)
            }
            SqlCompileError::ResourceExhausted => {
                Self::from_compile_control(CompileControlError::ResourceExhausted)
            }
            SqlCompileError::Analyze(error) => match error.control_error() {
                Some(error) => Self::from_compile_control(error),
                None => {
                    let message = if error.kind()
                        == novarocks_sql::analyze_error::AnalyzeErrorKind::UnavailableImplementation
                    {
                        // Source admission can discover a metadata-only overload
                        // after SQL analysis. Preserve its exact SQL descriptor
                        // through the existing source-less completion error port.
                        error.to_user_error(None).to_string()
                    } else {
                        error.to_string()
                    };
                    Self::new(DistributedQueryErrorKind::ContractViolation, message)
                }
            },
            SqlCompileError::CompilationSource(source) => {
                Self::from_source(DistributedQueryErrorKind::ContractViolation, source)
            }
            error @ (SqlCompileError::InvalidRequest(_) | SqlCompileError::Compilation(_)) => {
                Self::new(
                    DistributedQueryErrorKind::ContractViolation,
                    error.to_string(),
                )
            }
        }
    }
    pub fn from_encode(error: novarocks_plan_codec::PhysicalEncodeError) -> Self {
        match error {
            novarocks_plan_codec::PhysicalEncodeError::Control(error) => {
                Self::from_compile_control(error)
            }
            other => Self::from_source(
                DistributedQueryErrorKind::ContractViolation,
                novarocks_failure_types::SharedFailureCause::new(other),
            ),
        }
    }
    fn from_compile_control(error: novarocks_scalar_types::CompileControlError) -> Self {
        let mut failure = match &error {
            novarocks_scalar_types::CompileControlError::Source(source) => {
                Self::from_source(DistributedQueryErrorKind::ContractViolation, source.clone())
            }
            _ => Self::new(
                DistributedQueryErrorKind::ContractViolation,
                error.to_string(),
            ),
        };
        failure.compile_control = Some(error);
        failure
    }
    pub fn compile_control_error(&self) -> Option<novarocks_scalar_types::CompileControlError> {
        self.compile_control.clone()
    }

    /// The coordinator consumes its own closed state. Foreign domain facts and
    /// already selected root-read input are forwarded without reclassification;
    /// text-only coordinator failures explicitly select this owner's reason.
    pub fn into_execution_failure_input(self) -> crate::execution_error::ExecutionFailureInput {
        use crate::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        let message = match self.body {
            DistributedQueryErrorBody::Execution(input) => return *input,
            DistributedQueryErrorBody::Coordinator(message) => message,
        };
        let site = ExecutionFailureSite::Coordinator;
        if let Some(source) = self.domain_source {
            return ExecutionFailureInput::new(
                source.failure_fact(),
                SafeDetail::truncating_display(format_args!(
                    "attempt initialization failed in its owning domain (reason {})",
                    source.failure_fact().reason(),
                )),
                site,
            );
        }
        if let Some(control) = self.compile_control {
            return ExecutionFailureInput::new(
                control.failure_fact(),
                SafeDetail::truncating("attempt compilation was stopped by its control owner"),
                site,
            );
        }
        let reason = match self.kind {
            DistributedQueryErrorKind::ContractViolation => QueryFailureReason::PreparationProtocol,
            DistributedQueryErrorKind::Rejected | DistributedQueryErrorKind::Failed => {
                QueryFailureReason::PreparationFailed
            }
        };
        tracing::debug!(error = %message, kind = ?self.kind, "coordinator preparation failed");
        ExecutionFailureInput::new(
            reason.failure_fact(),
            SafeDetail::truncating("attempt initialization failed"),
            site,
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn kind(&self) -> DistributedQueryErrorKind {
        self.kind
    }

    pub fn message(&self) -> &str {
        match &self.body {
            DistributedQueryErrorBody::Coordinator(message) => message,
            DistributedQueryErrorBody::Execution(input) => input.detail().as_str(),
        }
    }
}

impl fmt::Display for DistributedQueryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.message())
    }
}

impl std::error::Error for DistributedQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.domain_source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod typed_compile_source_tests {
    use super::*;
    use crate::api::ExecutionFailurePresentation;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, SharedFailureCause};
    use std::error::Error;
    #[test]
    fn source_safe_detail_keeps_distinct_dependency_reasons_without_rendering_private_source() {
        use crate::execution_error::ExecutionFailureSite;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

        // Identical private text (including a misleading reason) cannot decide
        // which source-authored fact reaches the public boundary.
        let private =
            "private-connector-locator (reason 4:8); Variant history may be related ".repeat(32);
        for (kind, reason) in [
            (ConnectorErrorKind::Unavailable, 8),
            (ConnectorErrorKind::PermissionDenied, 3),
            (ConnectorErrorKind::NotFound, 2),
        ] {
            let source = SharedFailureCause::new(ConnectorError::new(kind, private.clone()));
            let original_fact = source.failure_fact();
            let failure = DistributedQueryError::from_source(
                DistributedQueryErrorKind::Failed,
                source.clone(),
            );
            let carried = failure
                .source()
                .unwrap()
                .downcast_ref::<SharedFailureCause>()
                .unwrap();
            assert_eq!(carried, &source);
            assert_eq!(failure.compile_control_error(), None);

            let input = failure.into_execution_failure_input();
            assert_eq!(input.fact(), original_fact);
            assert_eq!(input.fact().class(), FailureClass::Dependency);
            assert_eq!(input.fact().reason().domain(), 4);
            assert_eq!(input.fact().reason().code(), reason);
            assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(
                input.detail().as_str(),
                format!("attempt initialization failed in its owning domain (reason 4:{reason})")
            );
            assert!(input.detail().as_str().len() <= novarocks_failure_types::DIAGNOSTIC_MAX_BYTES);
            let public = input.user_error();
            assert_eq!(public.code().as_str(), "query.execution.dependency");
            assert_eq!(public.message(), input.detail().as_str());
            assert!(!public.to_string().contains("private-connector-locator"));
            assert!(!public.to_string().contains("Variant"));
            assert_eq!(public.message().contains("(reason 4:8)"), reason == 8);
        }
    }

    #[test]
    fn typed_compile_source_remains_original_without_forging_control_or_retry_proof() {
        let source = SharedFailureCause::new(novarocks_functions::ConstantError::Limit(
            "finite constant policy",
        ));
        let failure = DistributedQueryError::from_compile(
            novarocks_sql::compiler::SqlCompileError::CompilationSource(source.clone()),
        );
        let carried = failure
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(carried, &source);
        assert_eq!(carried.failure_fact().class(), FailureClass::Resource);
        assert!(
            carried
                .downcast_ref::<novarocks_functions::ConstantError>()
                .is_some()
        );
        assert_eq!(failure.compile_control_error(), None);
    }
}

#[cfg(test)]
mod selected_execution_carrier_tests {
    use super::*;
    use crate::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

    #[test]
    fn selected_execution_carrier_preserves_its_original_input() {
        let source = novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Internal,
            "private connector diagnostic",
        );
        let original = ExecutionFailureInput::new(
            source.failure_fact(),
            SafeDetail::new("original safe task failure").unwrap(),
            ExecutionFailureSite::Coordinator,
        );
        let failure = DistributedQueryError::from_execution(original.clone());
        assert_eq!(failure.execution_failure(), Some(&original));
        assert_eq!(failure.kind(), DistributedQueryErrorKind::Failed);
        assert_eq!(failure.into_execution_failure_input(), original);
    }
}
