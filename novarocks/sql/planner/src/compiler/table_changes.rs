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

//! SQL completion of catalog table functions.

use std::sync::Arc;

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{CatalogName, LocalConnectorBindingKey};
use novarocks_functions::{ConstantValidation, ConstantValue, PureEngineFunctionCatalog};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use novarocks_sql_parser::{
    Span,
    ast::{self, Visit},
};

use super::{
    CatalogQualification, CatalogQualifications, CompileNeedId, PreparedRequiredConstant,
    RequiredConstantInput, RequiredConstantRequest, RequiredConstantTarget, SqlCatalogSnapshot,
    SqlCompileControl, SqlCompileError, SqlFunctionCatalog, SqlPreparedParameters,
};
use crate::{
    analyze_error::AnalyzeError,
    binding::SqlTableBindingId,
    catalog::ResolvedAnalyzerTable,
    planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef},
};

pub(super) const PARAMETERS: [&str; 4] = [
    "SCHEMA_NAME",
    "TABLE_NAME",
    "START_SNAPSHOT_ID",
    "END_SNAPSHOT_ID",
];

pub(crate) fn is_catalog_function(name: &ast::ObjectName) -> bool {
    let parts = &name.parts;
    matches!(parts.len(), 2 | 3)
        && parts[parts.len() - 2].value.eq_ignore_ascii_case("system")
        && ["table_changes", "query"]
            .iter()
            .any(|n| parts[parts.len() - 1].value.eq_ignore_ascii_case(n))
}

pub(super) fn catalog_candidate(
    name: &ast::ObjectName,
    current_catalog: Option<&str>,
) -> Option<CatalogName> {
    let catalog = if is_catalog_function(name) {
        match name.parts.as_slice() {
            [catalog, _, _] => Some(catalog.value.as_str()),
            _ => current_catalog,
        }
    } else {
        None
    }?;
    CatalogName::try_from_canonical(&catalog.to_lowercase()).ok()
}

pub(crate) fn function_not_found(name: &ast::ObjectName) -> AnalyzeError {
    let rendered = name
        .parts
        .iter()
        .map(|part| part.value.as_str())
        .collect::<Vec<_>>()
        .join(".");
    AnalyzeError::unknown_function(
        format!("Table function '{rendered}' not registered"),
        name.span,
    )
}

pub(super) struct TableChangesPlanningInput<'a> {
    pub(super) catalog: &'a dyn SqlCatalogSnapshot,
    pub(super) qualifications: &'a CatalogQualifications,
    pub(super) functions: Arc<dyn SqlFunctionCatalog>,
    pub(super) sealed_functions: Arc<PureEngineFunctionCatalog>,
    pub(super) semantics: &'a crate::sql_mode::SqlSemanticSettings,
    pub(super) policy: ConstantValidation,
    pub(super) control: &'a SqlCompileControl,
}

#[derive(Clone)]
pub struct TableChangesNeed {
    call: Arc<TableChangesCall>,
}

impl PartialEq for TableChangesNeed {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.call, &other.call)
    }
}

struct TableChangesCall {
    id: CompileNeedId,
    invocation: TableChangesInvocation,
    prepared: PreparedCall,
}
enum PreparedCall {
    Query(Box<PreparedRequiredConstant>),
    Changes(Box<[PreparedRequiredConstant; 4]>),
}

/// Immutable SQL occurrence retained across topology replanning.
#[derive(Clone, Eq, PartialEq)]
pub struct TableChangesInvocation {
    // A refresh can have an explicit access snapshot while still using the
    // statement reader for the catalog. Delegation belongs to access checks.
    catalog_subject: super::CheckSubject,
    context: super::CheckContext,
    catalog: LocalConnectorBindingKey,
    syntax: Arc<ast::TableFunctionInvocation>,
    stored_view: Option<TableIdentity>,
}

impl TableChangesInvocation {
    pub const fn subject(&self) -> &super::CheckSubject {
        &self.catalog_subject
    }

    pub fn stored_view(&self) -> Option<&TableIdentity> {
        self.stored_view.as_ref()
    }
}

impl std::fmt::Debug for TableChangesNeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableChangesNeed")
            .field("id", &self.id())
            .finish_non_exhaustive()
    }
}

impl TableChangesNeed {
    pub fn id(&self) -> CompileNeedId {
        self.call.id
    }

    /// Stored change windows are authorized in expansion order after analysis.
    pub fn requires_early_authorization(&self) -> bool {
        self.is_query() || self.invocation().stored_view().is_none()
    }

    pub fn catalog_binding(&self) -> &LocalConnectorBindingKey {
        &self.call.invocation.catalog
    }

    pub fn span(&self) -> Span {
        self.call.invocation.syntax.span
    }

    pub fn is_query(&self) -> bool {
        matches!(self.call.prepared, PreparedCall::Query(_))
    }

    pub fn query_access(&self) -> super::AccessRecord {
        super::AccessRecord {
            context: self.invocation().context.clone(),
            span: self.span(),
            target: super::AccessTarget::Function {
                catalog: self.catalog_binding().catalog_name.as_str().into(),
                schema: "system".into(),
                function: "query".into(),
            },
        }
    }

    pub fn query_text(&self, value: ConstantValue) -> Result<String, SqlCompileError> {
        Ok(value
            .try_utf8()?
            .ok_or_else(|| {
                AnalyzeError::invalid_function_argument(
                    "Table function query argument QUERY must not be NULL",
                    self.span(),
                )
            })?
            .to_owned())
    }
    pub fn not_registered(&self) -> SqlCompileError {
        function_not_found(&self.invocation().syntax.name).into()
    }

    pub fn arguments(&self) -> &[PreparedRequiredConstant] {
        match &self.call.prepared {
            PreparedCall::Query(sql) => std::slice::from_ref(sql.as_ref()),
            PreparedCall::Changes(args) => args.as_ref(),
        }
    }

    pub fn invocation(&self) -> &TableChangesInvocation {
        &self.call.invocation
    }

    pub fn selectors(
        &self,
        values: [ConstantValue; 4],
    ) -> Result<TableChangesSelectors, SqlCompileError> {
        for (value, argument) in values.iter().zip(self.arguments()) {
            let control = argument.control();
            control.check()?;
            if !value
                .value_type()
                .exactly_equals_checked_observed(argument.value_type(), || {
                    control.checkpoint(CompilePhase::Validate, 1)
                })?
            {
                return Err(SqlCompileError::InvalidRequest(
                    "table_changes selector differs from its prepared type".into(),
                ));
            }
        }
        let [schema, table, start, end] = values;
        let required = |idx| {
            AnalyzeError::invalid_function_argument(
                format!(
                    "Table function table_changes argument {} must not be NULL",
                    PARAMETERS[idx]
                ),
                self.span(),
            )
        };
        let namespace = schema.try_utf8()?.ok_or_else(|| required(0))?;
        let table = table.try_utf8()?.ok_or_else(|| required(1))?;
        if namespace.is_empty() || table.is_empty() {
            return Err(AnalyzeError::invalid_function_argument(
                "table_changes schema_name and table_name must be non-empty",
                self.span(),
            )
            .into());
        }
        Ok(TableChangesSelectors {
            relation: TableIdentity {
                catalog: self.catalog_binding().catalog_name.as_str().to_owned(),
                namespace: namespace.to_lowercase(),
                table: table.to_lowercase(),
            },
            start_snapshot_id: start.try_i64()?.ok_or_else(|| required(2))?,
            end_snapshot_id: end.try_i64()?.ok_or_else(|| required(3))?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableChangesSelectors {
    pub relation: TableIdentity,
    pub start_snapshot_id: i64,
    pub end_snapshot_id: i64,
}

#[derive(Debug)]
pub struct TableChangesFact {
    need: TableChangesNeed,
    table: ResolvedAnalyzerTable,
}

pub(super) fn validate_descriptions(
    needs: &[TableChangesNeed],
    facts: &[TableChangesFact],
) -> Result<(), SqlCompileError> {
    if needs.len() != facts.len()
        || !needs
            .iter()
            .zip(facts)
            .all(|(need, fact)| fact.matches(need))
    {
        return Err(SqlCompileError::InvalidRequest(
            "Table function descriptions differ from their original invocations".into(),
        ));
    }
    Ok(())
}

impl TableChangesFact {
    pub fn new(
        need: &TableChangesNeed,
        selectors: &TableChangesSelectors,
        binding: SqlTableBindingId,
        columns: Vec<ColumnDef>,
    ) -> Result<Self, SqlCompileError> {
        if selectors.relation.catalog != need.catalog_binding().catalog_name.as_str() {
            return Err(SqlCompileError::InvalidRequest(
                "table_changes fact changed catalog".into(),
            ));
        }
        Self::create(
            need,
            &selectors.relation,
            binding,
            columns,
            SqlScanKind::TableChanges {
                occurrence: need.span(),
                start_snapshot_id: selectors.start_snapshot_id,
                end_snapshot_id: selectors.end_snapshot_id,
            },
        )
    }

    pub fn query(
        need: &TableChangesNeed,
        binding: SqlTableBindingId,
        columns: Vec<ColumnDef>,
        row_count: Option<Arc<str>>,
    ) -> Result<Self, SqlCompileError> {
        let mut result = Self::create(
            need,
            &TableIdentity {
                catalog: need.catalog_binding().catalog_name.as_str().into(),
                namespace: "system".into(),
                table: "query".into(),
            },
            binding,
            columns,
            SqlScanKind::TableFunction,
        )?;
        let ScanSource::Sql(source) = &mut result.table.planner.source;
        source.row_count_column = row_count;
        Ok(result)
    }

    fn create(
        need: &TableChangesNeed,
        relation: &TableIdentity,
        binding: SqlTableBindingId,
        columns: Vec<ColumnDef>,
        kind: SqlScanKind,
    ) -> Result<Self, SqlCompileError> {
        let table = ResolvedAnalyzerTable::from_planner(
            Some(&relation.catalog),
            &relation.namespace,
            TableDef {
                name: relation.table.clone(),
                columns,
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: ScanSource::Sql(SqlScanSource::new(
                    binding,
                    SqlTableIdentity {
                        catalog: relation.catalog.clone(),
                        namespace: relation.namespace.clone(),
                        table: relation.table.clone(),
                    },
                    kind,
                )),
            },
        );
        Ok(Self {
            need: need.clone(),
            table,
        })
    }

    pub fn id(&self) -> CompileNeedId {
        self.need.id()
    }

    /// The endpoint declaration includes the four event positions. A same-name
    /// business field still has its own position in the execution schema.
    pub fn relation_access(&self) -> super::AccessRecord {
        super::AccessRecord {
            context: super::CheckContext::default(),
            span: self.need.span(),
            target: super::AccessTarget::Relation(super::RelationRead::table_changes(&self.table)),
        }
    }

    pub fn resolved(&self) -> &ResolvedAnalyzerTable {
        &self.table
    }

    pub(super) fn matches(&self, need: &TableChangesNeed) -> bool {
        Arc::ptr_eq(&self.need.call, &need.call)
    }

    pub(crate) fn resolve(
        &self,
        invocation: &ast::TableFunctionInvocation,
        catalog: &CatalogName,
        stored_view: Option<&TableIdentity>,
        context: &super::CheckContext,
        catalog_subject: &super::CheckSubject,
    ) -> Option<ResolvedAnalyzerTable> {
        let original = self.need.invocation();
        (original.syntax.as_ref() == invocation
            && &original.catalog.catalog_name == catalog
            && original.stored_view() == stored_view
            && &original.context == context
            && original.subject() == catalog_subject)
            .then(|| self.table.clone())
    }
}

fn bind_arguments<'a, const N: usize>(
    invocation: &'a ast::TableFunctionInvocation,
    parameters: [&str; N],
) -> Result<[&'a ast::Expr; N], AnalyzeError> {
    if !invocation.copartitioning.is_empty() {
        return Err(AnalyzeError::unsupported_expression(
            "table function copartitioning is not supported",
            invocation.span,
        ));
    }
    let named = invocation
        .arguments
        .iter()
        .filter(|arg| arg.name.is_some())
        .count();
    if named != 0 && named != invocation.arguments.len() {
        return Err(AnalyzeError::invalid_argument(
            "Named and positional arguments cannot be mixed",
            invocation.span,
        ));
    }
    let mut args = [None; N];
    for (pos, arg) in invocation.arguments.iter().enumerate() {
        let slot = if let Some(name) = &arg.name {
            let canonical = if name.quoted {
                name.value.clone()
            } else {
                name.value.to_ascii_uppercase()
            };
            parameters
                .iter()
                .position(|p| *p == canonical)
                .ok_or_else(|| {
                    AnalyzeError::invalid_function_argument(
                        format!("Unexpected argument name: {}", name.value),
                        name.span,
                    )
                })?
        } else if pos < parameters.len() {
            pos
        } else {
            return Err(AnalyzeError::invalid_argument(
                "Too many arguments for table function",
                invocation.span,
            ));
        };
        let ast::TableFunctionArgumentValue::Expression(expr) = &arg.value else {
            return Err(AnalyzeError::unsupported_expression(
                "table function arguments must be scalar",
                arg.span,
            ));
        };
        if args[slot].replace(expr).is_some() {
            return Err(AnalyzeError::invalid_function_argument(
                format!("Duplicate argument: {}", parameters[slot]),
                arg.span,
            ));
        }
    }
    if let Some(slot) = args.iter().position(Option::is_none) {
        return Err(AnalyzeError::missing_argument(
            format!("Missing required argument: {}", parameters[slot]),
            invocation.span,
        ));
    }
    Ok(args.map(|arg| arg.expect("all parameters are present")))
}

pub(super) enum CallSource<'a> {
    Query(
        &'a ast::Query,
        &'a super::CheckContext,
        &'a super::CheckSubject,
    ),
    Policy(
        &'a ast::Expr,
        &'a TableIdentity,
        &'a super::CheckContext,
        &'a super::CheckSubject,
    ),
}

pub(super) fn prepare_calls(
    source: CallSource<'_>,
    current_catalog: Option<&str>,
    current_database: &str,
    parameters: Option<&SqlPreparedParameters>,
    view: Option<&crate::catalog::SqlViewDefinition>,
    input: &TableChangesPlanningInput<'_>,
    first_id: u32,
) -> Result<Box<[TableChangesNeed]>, SqlCompileError> {
    struct Discovery<'a> {
        current_catalog: Option<&'a str>,
        current_database: &'a str,
        parameters: Option<&'a SqlPreparedParameters>,
        stored_view: Option<&'a TableIdentity>,
        context: super::CheckContext,
        catalog_subject: super::CheckSubject,
        semantics: &'a crate::sql_mode::SqlSemanticSettings,
        input: &'a TableChangesPlanningInput<'a>,
        next_id: u32,
        needs: Vec<TableChangesNeed>,
        error: Option<SqlCompileError>,
    }
    impl Discovery<'_> {
        fn record(
            &mut self,
            invocation: &ast::TableFunctionInvocation,
        ) -> Result<(), SqlCompileError> {
            let input = self.input;
            input.control.check()?;
            let catalog = catalog_candidate(&invocation.name, self.current_catalog)
                .ok_or_else(|| function_not_found(&invocation.name))?;
            let Some(CatalogQualification::Ready { connector, binding }) =
                input.qualifications.observation(&catalog)
            else {
                return Err(function_not_found(&invocation.name).into());
            };
            let query = invocation
                .name
                .parts
                .last()
                .is_some_and(|part| part.value.eq_ignore_ascii_case("query"));
            if !query && connector.as_str() != "iceberg" {
                return Err(function_not_found(&invocation.name).into());
            }
            if self.needs.iter().any(|need| {
                need.catalog_binding() == binding && need.invocation().syntax.as_ref() == invocation
            }) {
                return Ok(());
            }

            let prepare = |expr, target| {
                if let Some(parameters) = self.parameters
                    && parameters.is_description()
                    && let Some(span) = parameters.first_in_expression(expr)
                {
                    return Err(AnalyzeError::unsupported_query_shape(
                        "DESCRIBE requires bound table function arguments",
                        span,
                    )
                    .into());
                }
                crate::analyzer::constant_expression::prepare_table_argument(
                    RequiredConstantRequest {
                        input: match self.parameters {
                            Some(parameters) => RequiredConstantInput::PreparedExpression {
                                expression: expr,
                                parameters,
                            },
                            None => RequiredConstantInput::Expression(expr),
                        },
                        target,
                        catalog: input.catalog,
                        current_database: self.current_database,
                        functions: Arc::clone(&input.functions),
                        sealed_functions: Arc::clone(&input.sealed_functions),
                        sql_semantics: self.semantics,
                        constant_policy: input.policy,
                        control: input.control,
                    },
                )
            };
            let prepared = if query {
                let [sql] = bind_arguments(invocation, ["QUERY"])?;
                PreparedCall::Query(Box::new(prepare(sql, RequiredConstantTarget::Varchar)?))
            } else {
                let [schema, table, start, end] = bind_arguments(invocation, PARAMETERS)?;
                PreparedCall::Changes(Box::new([
                    prepare(schema, RequiredConstantTarget::Varchar)?,
                    prepare(table, RequiredConstantTarget::Varchar)?,
                    prepare(start, RequiredConstantTarget::Bigint)?,
                    prepare(end, RequiredConstantTarget::Bigint)?,
                ]))
            };
            let id = CompileNeedId::new(self.next_id);
            self.next_id = self.next_id.checked_add(1).ok_or_else(|| {
                SqlCompileError::InvalidRequest("Table function need identity overflow".into())
            })?;
            self.needs.push(TableChangesNeed {
                call: Arc::new(TableChangesCall {
                    id,
                    invocation: TableChangesInvocation {
                        catalog_subject: self.catalog_subject.clone(),
                        context: self.context.clone(),
                        catalog: binding.clone(),
                        syntax: Arc::new(invocation.clone()),
                        stored_view: self.stored_view.cloned(),
                    },
                    prepared,
                }),
            });
            Ok(())
        }
    }
    impl Visit for Discovery<'_> {
        fn visit_relation(&mut self, relation: &ast::Relation) {
            if self.error.is_some() {
                return;
            }
            if let ast::Relation::TableFunction(invocation) = relation
                && is_catalog_function(&invocation.name)
            {
                self.error = self.record(invocation).err();
                return;
            }
            ast::walk_relation(self, relation);
        }
    }
    let (stored_view, context, catalog_subject) = match &source {
        CallSource::Query(_, context, reader) => (
            view.map(|definition| &definition.identity),
            (*context).clone(),
            (*reader).clone(),
        ),
        CallSource::Policy(_, relation, context, reader) => {
            (Some(*relation), (*context).clone(), (*reader).clone())
        }
    };
    let settings = view.map(|definition| {
        context
            .subject
            .argument_settings(definition, input.semantics)
    });
    let mut discovery = Discovery {
        current_catalog,
        current_database,
        parameters,
        stored_view,
        context,
        catalog_subject,
        semantics: settings.as_ref().unwrap_or(input.semantics),
        input,
        next_id: first_id,
        needs: Vec::new(),
        error: None,
    };
    match source {
        CallSource::Query(query, ..) => discovery.visit_query(query),
        CallSource::Policy(expr, ..) => discovery.visit_expr(expr),
    }
    match discovery.error {
        Some(error) => Err(error),
        None => Ok(discovery.needs.into_boxed_slice()),
    }
}
