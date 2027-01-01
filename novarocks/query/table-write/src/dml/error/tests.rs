// SPDX-License-Identifier: Apache-2.0

use super::DmlExecutionError;
use novarocks_failure_types::{
    SharedFailureCause,
    connector_reason::{INVALID_COLUMN_PROPERTY, InvalidColumnProperty},
};
use novarocks_sql::compiler::SqlCompileError;

#[test]
fn source_scan_rejection_retains_the_column_diagnostic() {
    let detail = "Projection requires a predicate on tenant";
    let source = SharedFailureCause::new(InvalidColumnProperty(detail.into()));
    let error = DmlExecutionError::from_compile(SqlCompileError::CompilationSource(source))
        .into_dml_error(None);
    let input = error.execution_failure().unwrap();
    assert_eq!(input.fact().reason(), INVALID_COLUMN_PROPERTY);
    assert_eq!(input.detail().as_str(), detail);
}

#[test]
fn source_scan_rejection_keeps_public_unsupported_detail() {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_failure_types::FailureClass;
    let detail = "Unsupported input format";
    let failure = ConnectorError::new(ConnectorErrorKind::Unsupported, detail)
        .with_public_failure_detail()
        .map_message(|message| format!("private context: {message}"));
    let error = DmlExecutionError::from_compile(SqlCompileError::CompilationSource(
        SharedFailureCause::new(failure),
    ))
    .into_dml_error(None);
    let input = error.execution_failure().unwrap();
    assert_eq!(input.fact().class(), FailureClass::Unsupported);
    assert_eq!(input.detail().as_str(), detail);
}
