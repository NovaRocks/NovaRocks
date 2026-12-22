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

use crate::api::CommandError;
use crate::sql::dml_admission::DmlAdmissionError;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, SharedFailureCause,
    connector_reason::COMMIT_TRANSACTION_CONFLICT,
};
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql_parser::Span;
use novarocks_user_error::UserError;

pub(crate) fn already_exists(name: &str, label: &str, source: &str, span: Span) -> UserError {
    DmlAdmissionError::TableAlreadyExists.to_user_error(
        source,
        span,
        format!("{label} already exists: '{name}'"),
    )
}

pub(crate) fn missing_view(name: &str, source: &str, span: Span) -> UserError {
    AnalyzeError::unknown_table(format!("View '{name}' does not exist"), span)
        .to_user_error(Some(source))
}

pub(crate) fn invoker_transfer(source: &str, span: Span) -> UserError {
    AnalyzeError::unsupported_query_shape(
        "Cannot set authorization for a SECURITY INVOKER view",
        span,
    )
    .to_user_error(Some(source))
}

// The statement names the conflicting view. Keep the original catalog
// outcome, including its cleanup evidence, behind that public diagnostic.
#[derive(Debug)]
struct ViewConflict {
    name: String,
    cause: Option<SharedFailureCause>,
}

impl std::fmt::Display for ViewConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "View '{}' changed before commit", self.name)
    }
}

impl std::error::Error for ViewConflict {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_ref().map(|cause| cause as _)
    }
}

impl FailureProjection for ViewConflict {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Dependency, COMMIT_TRANSACTION_CONFLICT)
    }
}

pub(crate) fn view_conflict(name: &str, cause: Option<SharedFailureCause>) -> CommandError {
    CommandError::from_failure_cause(SharedFailureCause::new(ViewConflict {
        name: name.to_owned(),
        cause,
    }))
}
