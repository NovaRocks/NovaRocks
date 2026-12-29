// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use novarocks_resource_group_types::QueryType;
use novarocks_sql::compiler::SqlPreparedParameters;
use novarocks_sql_parser::{Span, ast};

use super::{
    AdmittedTrinoStatement, TrinoQueryAction, TrinoStatementAction, TrinoStatementPreparation,
    TrinoStatementSource,
    prepared::{PreparedSubject, prepare_subject, require_no_parameters},
    unsupported_statement,
};
use crate::{session_error::QueryServiceError, session_value::PreparedStatementSnapshot};

#[derive(Clone, Copy)]
enum Purpose {
    Text,
    Io,
    Json { logical: bool },
    Validate,
}

impl Purpose {
    /// Trino's ExplainRewrite selects the first TYPE and first FORMAT
    /// independently. Validation has no rendering step, even for GRAPHVIZ.
    fn select(
        source: &str,
        options: &[ast::TrinoExplainOption],
    ) -> Result<Self, QueryServiceError> {
        use ast::{
            TrinoExplainFormat as Format, TrinoExplainOptionKind as OptionKind,
            TrinoExplainType as Type,
        };

        let kind = options.iter().find_map(|option| match option.kind {
            OptionKind::Type(kind) => Some((kind, option.span)),
            OptionKind::Format(_) => None,
        });
        let purpose = match kind {
            Some((Type::Validate, _)) => return Ok(Self::Validate),
            Some((Type::Io, _)) => Self::Io,
            Some((Type::Logical | Type::Distributed, _)) | None => Self::Text,
        };
        let format = options.iter().find_map(|option| match option.kind {
            OptionKind::Format(format) => Some((format, option.span)),
            OptionKind::Type(_) => None,
        });
        match format {
            Some((Format::Graphviz, span)) => Err(unsupported_statement(
                source,
                span,
                "EXPLAIN FORMAT GRAPHVIZ",
            )),
            Some((Format::Json, _)) if matches!(purpose, Self::Text) => Ok(Self::Json {
                logical: matches!(kind, Some((Type::Logical, _))),
            }),
            Some((Format::Text | Format::Json, _)) | None => Ok(purpose),
        }
    }

    fn action(
        self,
        source: &str,
        statement: ast::TrinoStatement,
        explain_span: Span,
    ) -> Result<TrinoStatementAction, QueryServiceError> {
        use TrinoStatementAction::{Prepare, Query};
        use TrinoStatementPreparation as Preparation;
        use ast::TrinoStatement as Statement;

        match (self, statement) {
            (Self::Validate, Statement::Query(query)) => {
                Ok(Query(TrinoQueryAction::Validate(query)))
            }
            (Self::Validate, Statement::Insert(insert)) => {
                Ok(Prepare(Preparation::ValidateInsert(insert)))
            }
            (Self::Json { logical }, Statement::Query(query)) => {
                Ok(Query(TrinoQueryAction::DistributedJson { query, logical }))
            }
            (Self::Io, Statement::Query(query)) => Ok(Query(TrinoQueryAction::Io(query))),
            (Self::Io, Statement::Insert(insert)) => Ok(Prepare(Preparation::IoInsert(insert))),
            (Self::Text, Statement::Query(query)) => Ok(Query(TrinoQueryAction::Explain(query))),
            (Self::Text, Statement::Delete(delete)) => {
                if let Some(predicate) = &delete.predicate {
                    crate::sql::dml_admission::admit_delete_predicate(source, predicate)
                        .map_err(QueryServiceError::from_user_error)?;
                }
                Ok(Prepare(Preparation::ExplainDelete(delete)))
            }
            (Self::Text, Statement::RefreshMaterializedView(refresh)) => Ok(Prepare(
                Preparation::ExplainRefreshMaterializedView(refresh, explain_span),
            )),
            (_, statement) => Err(unsupported_statement(
                source,
                statement.span(),
                "EXPLAIN for this statement",
            )),
        }
    }
}

/// The action-only API has no request snapshot or parameter carrier.
pub(super) fn admit_direct(
    source: &str,
    explain: ast::TrinoExplain,
) -> Result<TrinoStatementAction, QueryServiceError> {
    Purpose::select(source, &explain.options)?.action(
        source,
        explain.statement.into_inner(),
        explain.span,
    )
}

pub(super) fn admit_request(
    enclosing: TrinoStatementSource,
    explain: ast::TrinoExplain,
    outer_parameters: Option<Arc<SqlPreparedParameters>>,
    snapshot: &PreparedStatementSnapshot,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    let purpose = Purpose::select(enclosing.sql(), &explain.options)
        .map_err(|error| error.with_trino_statement_source(enclosing.clone()))?;
    let statement = explain.statement.into_inner();
    let PreparedSubject {
        source,
        statement,
        parameters,
    } = match purpose {
        Purpose::Text => PreparedSubject {
            source: enclosing,
            statement,
            parameters: outer_parameters,
        },
        // A prepared EXPLAIN may have checked its own USING list. Only an
        // EXECUTE directly inside EXPLAIN can supply values to its subject.
        Purpose::Json { .. } | Purpose::Io | Purpose::Validate => {
            prepare_subject(enclosing, statement, snapshot)?
        }
    };
    let span = statement.span();
    let unbound = parameters
        .is_none()
        .then(|| SqlPreparedParameters::positions_in(&statement).len());
    let action = purpose
        .action(source.sql(), statement, explain.span)
        .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    if let Some(expected) = unbound {
        require_no_parameters(source.sql(), span, expected)
            .map_err(|error| error.with_trino_statement_source(source.clone()))?;
    }
    Ok(AdmittedTrinoStatement {
        source,
        query_type: Some(QueryType::Explain),
        parameters,
        action,
    })
}
