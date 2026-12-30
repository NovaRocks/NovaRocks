// SPDX-License-Identifier: Apache-2.0

use std::{fmt, sync::Arc};

use novarocks_resource_group_types::QueryType;
use novarocks_sql::compiler::{PreparedParameterError, SqlPreparedParameters};
use novarocks_sql_parser::{Span, ast};
use novarocks_user_error::{
    ErrorCodeDescriptor, ErrorCodeId, ErrorCodeStatus, ErrorPhase, RetryClass, UserError,
};

use super::{
    TrinoSessionAction, TrinoStatementAction, query_type::query_type, select_trino_statement_owner,
    unsupported_statement_detail,
};
use crate::{
    session_error::{QueryServiceError, QueryServiceErrorKind},
    session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
    sql::parse_single_statement,
};

pub(super) const PREPARED_STATEMENT_NOT_FOUND: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.admit.prepared_statement_not_found"),
    phase: ErrorPhase::Admit,
    status: ErrorCodeStatus::Active,
};

pub(super) const EXPRESSION_NOT_CONSTANT: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.admit.expression_not_constant"),
    phase: ErrorPhase::Admit,
    status: ErrorCodeStatus::Active,
};

pub(super) const INVALID_PARAMETER_USAGE: ErrorCodeDescriptor = ErrorCodeDescriptor {
    code: ErrorCodeId::new("sql.admit.invalid_parameter_usage"),
    phase: ErrorPhase::Admit,
    status: ErrorCodeStatus::Active,
};

/// The effective AST owns its coordinates. Both forms of EXECUTE retain
/// the enclosing source that owns their USING arguments.
#[derive(Clone, Eq, PartialEq)]
pub struct TrinoStatementSource(EffectiveSource);

#[derive(Clone, Eq, PartialEq)]
enum EffectiveSource {
    Request(Arc<str>),
    Named {
        parent: Arc<TrinoStatementSource>,
        definition: PreparedStatementDefinition,
    },
    Immediate {
        parent: Arc<TrinoStatementSource>,
        sql: Arc<str>,
        literal_span: Span,
    },
}

impl fmt::Debug for TrinoStatementSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let origin = match &self.0 {
            EffectiveSource::Request(_) => "request",
            EffectiveSource::Named { .. } => "named definition",
            EffectiveSource::Immediate { .. } => "immediate SQL",
        };
        formatter
            .debug_struct("TrinoStatementSource")
            .field("origin", &origin)
            .field("literal_span", &self.immediate_literal_span())
            .finish_non_exhaustive()
    }
}

impl TrinoStatementSource {
    pub fn request(request: Arc<str>) -> Self {
        Self(EffectiveSource::Request(request))
    }

    fn named(parent: Self, definition: PreparedStatementDefinition) -> Self {
        Self(EffectiveSource::Named {
            parent: Arc::new(parent),
            definition,
        })
    }

    fn immediate(parent: Self, sql: Arc<str>, literal_span: Span) -> Self {
        Self(EffectiveSource::Immediate {
            parent: Arc::new(parent),
            sql,
            literal_span,
        })
    }

    pub fn sql(&self) -> &Arc<str> {
        match &self.0 {
            EffectiveSource::Request(request) => request,
            EffectiveSource::Named { definition, .. } => definition.sql(),
            EffectiveSource::Immediate { sql, .. } => sql,
        }
    }

    /// The body an EXECUTE selected for this statement.
    pub fn prepared_sql(&self) -> Option<&Arc<str>> {
        match &self.0 {
            EffectiveSource::Request(_) => None,
            EffectiveSource::Named { .. } | EffectiveSource::Immediate { .. } => Some(self.sql()),
        }
    }

    pub fn request_sql(&self) -> &Arc<str> {
        match &self.0 {
            EffectiveSource::Request(request) => request,
            EffectiveSource::Named { parent, .. } | EffectiveSource::Immediate { parent, .. } => {
                parent.request_sql()
            }
        }
    }

    /// Analysis carries the original argument SQL Arc, without the enclosing
    /// statement's literal coordinates. Restore only that exact source.
    pub(crate) fn restore_argument_origin(&mut self, statement: &Self) {
        let parent = match &statement.0 {
            EffectiveSource::Request(_) => return,
            EffectiveSource::Named { parent, .. } | EffectiveSource::Immediate { parent, .. } => {
                parent
            }
        };
        if let EffectiveSource::Request(sql) = &self.0
            && Arc::ptr_eq(sql, parent.sql())
        {
            *self = parent.as_ref().clone();
        }
    }

    pub fn immediate_literal_span(&self) -> Option<Span> {
        self.immediate_literal().map(|(_, span)| span)
    }

    pub fn immediate_literal(&self) -> Option<(&Self, Span)> {
        match &self.0 {
            EffectiveSource::Immediate {
                parent,
                literal_span,
                ..
            } => Some((parent, *literal_span)),
            EffectiveSource::Request(_) | EffectiveSource::Named { .. } => None,
        }
    }

    fn parse_effective(&self) -> Result<ast::TrinoStatement, QueryServiceError> {
        parse_single_statement(self.sql()).map_err(|error| {
            QueryServiceError::from_user_error(error.to_user_error(self.sql()))
                .with_trino_statement_source(self.clone())
        })
    }
}

#[derive(Debug)]
pub struct AdmittedTrinoStatement {
    pub source: TrinoStatementSource,
    /// Resource group category of the effective statement, before owner dispatch.
    pub query_type: Option<QueryType>,
    pub parameters: Option<Arc<SqlPreparedParameters>>,
    pub action: TrinoStatementAction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TrinoDescriptionKind {
    Input,
    Output,
}

/// The admitted target retains its original preparation owner. Describing it
/// requests declarations and does not authorize executing that action.
#[derive(Debug)]
pub struct TrinoDescriptionAction {
    pub kind: TrinoDescriptionKind,
    pub target: Box<TrinoStatementAction>,
}

// Design: ADR-0258 (docs/adr/ADR-0258-prepared-sql-request-snapshots-and-semantic-authors.md)
/// Open the request wrapper once, preserving the source, effective AST,
/// parameter occurrences and original owner selected for the effective action.
pub fn admit_trino_statement_request(
    request: Arc<str>,
    statement: ast::TrinoStatement,
    snapshot: &PreparedStatementSnapshot,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    admit_trino_statement_request_in_namespace(request, statement, snapshot, None, None)
}

/// Resolve the effective action in the original request's current namespace.
pub fn admit_trino_statement_request_in_namespace(
    request: Arc<str>,
    statement: ast::TrinoStatement,
    snapshot: &PreparedStatementSnapshot,
    current_catalog: Option<&str>,
    current_schema: Option<&str>,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    use ast::{TrinoDescribeOutputInput as DescribeTarget, TrinoStatement as Statement};

    let query_type = query_type(&statement);
    let action = match statement {
        Statement::Prepare(node) => TrinoStatementAction::Session(admit_prepare(&request, node)?),
        Statement::Deallocate(node) => {
            let name = node.name.value;
            find_prepared(snapshot, &name)?;
            TrinoStatementAction::Session(TrinoSessionAction::DeallocatePrepare { name })
        }
        Statement::Execute(_) | Statement::ExecuteImmediate(_) | Statement::Explain(_) => {
            return admit_effective(
                request,
                statement,
                snapshot,
                current_catalog,
                current_schema,
            );
        }
        Statement::DescribeInput(node) => {
            let source = TrinoStatementSource::named(
                TrinoStatementSource::request(request),
                find_prepared(snapshot, &node.name.value)?.clone(),
            );
            let target = source.parse_effective()?;
            return admit_description(
                source,
                query_type,
                TrinoDescriptionKind::Input,
                target,
                current_catalog,
                current_schema,
            );
        }
        Statement::DescribeOutput(node) => {
            let (source, target) = match node.input {
                DescribeTarget::Prepared(name) => {
                    let source = TrinoStatementSource::named(
                        TrinoStatementSource::request(request),
                        find_prepared(snapshot, &name.value)?.clone(),
                    );
                    let target = source.parse_effective()?;
                    (source, target)
                }
                DescribeTarget::Query(query) => (
                    TrinoStatementSource::request(request),
                    Statement::Query(query.into_inner()),
                ),
            };
            return admit_description(
                source,
                query_type,
                TrinoDescriptionKind::Output,
                target,
                current_catalog,
                current_schema,
            );
        }
        statement => {
            admit_ordinary_statement(&request, statement, current_catalog, current_schema)?
        }
    };
    Ok(AdmittedTrinoStatement {
        source: TrinoStatementSource::request(request),
        query_type,
        parameters: None,
        action,
    })
}

fn find_prepared<'a>(
    snapshot: &'a PreparedStatementSnapshot,
    name: &str,
) -> Result<&'a PreparedStatementDefinition, QueryServiceError> {
    snapshot.get(name).ok_or_else(|| {
        prepared_error(
            PREPARED_STATEMENT_NOT_FOUND,
            format!("Prepared statement not found: {name}"),
            None,
        )
    })
}

fn admit_prepare(
    request: &str,
    node: ast::TrinoPrepare,
) -> Result<TrinoSessionAction, QueryServiceError> {
    use ast::TrinoStatement as Statement;
    let statement = node.statement.as_ref();
    let span = statement.span();
    let nested = match statement {
        Statement::Prepare(_) => Some("PREPARE"),
        Statement::Execute(_) => Some("EXECUTE"),
        Statement::Deallocate(_) => Some("DEALLOCATE PREPARE"),
        _ => None,
    };
    if let Some(nested) = nested {
        return Err(unsupported_statement_detail(
            request,
            span,
            format!("Invalid statement type for prepared statement: {nested}"),
        ));
    }
    let sql = request
        .get(span.start()..span.end())
        .filter(|sql| !sql.is_empty())
        .ok_or_else(|| {
            QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "Prepared statement has no source text at its span",
            )
        })?;
    let sql = Arc::<str>::from(sql);
    Ok(TrinoSessionAction::Prepare {
        name: node.name.value,
        sql,
    })
}

pub(super) struct PreparedSubject {
    pub source: TrinoStatementSource,
    pub statement: ast::TrinoStatement,
    pub parameters: Option<Arc<SqlPreparedParameters>>,
}

/// Open at most one EXECUTE. Both the request and an EXPLAIN subject may
/// have a USING list, each owned by the SQL in which it was written.
pub(super) fn prepare_subject(
    enclosing: TrinoStatementSource,
    statement: ast::TrinoStatement,
    snapshot: &PreparedStatementSnapshot,
) -> Result<PreparedSubject, QueryServiceError> {
    let (source, values) = match statement {
        ast::TrinoStatement::Execute(node) => (
            TrinoStatementSource::named(
                enclosing.clone(),
                find_prepared(snapshot, &node.name.value)?.clone(),
            ),
            node.parameters,
        ),
        ast::TrinoStatement::ExecuteImmediate(node) => (
            TrinoStatementSource::immediate(
                enclosing.clone(),
                node.statement_text.into(),
                node.statement_text_span,
            ),
            node.parameters,
        ),
        statement => {
            return Ok(PreparedSubject {
                source: enclosing,
                statement,
                parameters: None,
            });
        }
    };
    let target = source.parse_effective()?;
    refuse_persistent_parameters(source.sql(), &target)
        .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    let parameters = SqlPreparedParameters::bind(
        &target,
        values.into_iter().collect(),
        enclosing.sql().clone(),
    )
    .map_err(|error| binding_error(&source, &enclosing, target.span(), error))?;
    Ok(PreparedSubject {
        source,
        statement: target,
        parameters: Some(Arc::new(parameters)),
    })
}

fn admit_effective(
    request: Arc<str>,
    statement: ast::TrinoStatement,
    snapshot: &PreparedStatementSnapshot,
    current_catalog: Option<&str>,
    current_schema: Option<&str>,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    let PreparedSubject {
        source,
        statement,
        parameters,
    } = prepare_subject(TrinoStatementSource::request(request), statement, snapshot)?;
    let query_type = query_type(&statement);
    if let ast::TrinoStatement::Explain(node) = statement {
        return super::explain::admit_request(source, node, parameters, snapshot);
    }
    let action =
        select_trino_statement_owner(source.sql(), statement, current_catalog, current_schema)
            .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    Ok(AdmittedTrinoStatement {
        source,
        query_type,
        parameters,
        action,
    })
}

fn admit_description(
    source: TrinoStatementSource,
    query_type: Option<QueryType>,
    kind: TrinoDescriptionKind,
    target: ast::TrinoStatement,
    current_catalog: Option<&str>,
    current_schema: Option<&str>,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    refuse_persistent_parameters(source.sql(), &target)
        .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    let parameters = Arc::new(SqlPreparedParameters::describe(&target));
    let action =
        select_trino_statement_owner(source.sql(), target, current_catalog, current_schema)
            .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    Ok(AdmittedTrinoStatement {
        source,
        query_type,
        parameters: Some(parameters),
        action: TrinoStatementAction::Describe(TrinoDescriptionAction {
            kind,
            target: Box::new(action),
        }),
    })
}

pub(super) fn admit_ordinary_statement(
    source: &str,
    statement: ast::TrinoStatement,
    current_catalog: Option<&str>,
    current_schema: Option<&str>,
) -> Result<TrinoStatementAction, QueryServiceError> {
    refuse_persistent_parameters(source, &statement)?;
    let positions = SqlPreparedParameters::positions_in(&statement);
    let span = statement.span();
    let action = select_trino_statement_owner(source, statement, current_catalog, current_schema)?;
    require_no_parameters(source, span, positions.len())?;
    Ok(action)
}

pub(super) fn require_no_parameters(
    source: &str,
    span: Span,
    expected: usize,
) -> Result<(), QueryServiceError> {
    if expected != 0 {
        return Err(prepared_error(
            INVALID_PARAMETER_USAGE,
            format!("Incorrect number of parameters: expected {expected} but found 0"),
            Some((source, span)),
        ));
    }
    Ok(())
}

fn refuse_persistent_parameters(
    source: &str,
    statement: &ast::TrinoStatement,
) -> Result<(), QueryServiceError> {
    let query = match statement {
        ast::TrinoStatement::CreateView(node) => &node.query,
        ast::TrinoStatement::CreateMaterializedView(node) => &node.query,
        _ => return Ok(()),
    };
    let parameters = SqlPreparedParameters::describe_query(query);
    if let Some(&span) = parameters.positions().first() {
        return Err(unsupported_statement_detail(
            source,
            span,
            "Parameters in persistent VIEW or MATERIALIZED VIEW definitions are not supported"
                .into(),
        ));
    }
    Ok(())
}

fn binding_error(
    source: &TrinoStatementSource,
    enclosing: &TrinoStatementSource,
    target_span: Span,
    error: PreparedParameterError,
) -> QueryServiceError {
    match error {
        PreparedParameterError::Arity { expected, actual } => prepared_error(
            INVALID_PARAMETER_USAGE,
            format!("Incorrect number of parameters: expected {expected} but found {actual}"),
            Some((source.sql(), target_span)),
        )
        .with_trino_statement_source(source.clone()),
        PreparedParameterError::NonConstant(span) => prepared_error(
            EXPRESSION_NOT_CONSTANT,
            "Constant expression cannot contain column references",
            Some((enclosing.sql(), span)),
        )
        .with_trino_statement_source(enclosing.clone()),
        PreparedParameterError::UnboundArgument(span) => prepared_error(
            INVALID_PARAMETER_USAGE,
            "USING expression contains an unbound parameter",
            Some((enclosing.sql(), span)),
        )
        .with_trino_statement_source(enclosing.clone()),
    }
}

fn prepared_error(
    descriptor: ErrorCodeDescriptor,
    message: impl Into<String>,
    location: Option<(&str, Span)>,
) -> QueryServiceError {
    QueryServiceError::from_user_error(UserError::from_descriptor(
        descriptor,
        message,
        location
            .filter(|(_, span)| !span.is_empty())
            .map(|(source, span)| span.to_user_error_location(source)),
        RetryClass::Never,
    ))
}
