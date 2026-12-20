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

//! Semantic analyzer: converts typed parser `Query` values into `ResolvedQuery`.
//!
//! This module performs name resolution, type inference, and scope management
//! without producing any physical plan concepts (tuple_id, slot_id, etc.).

/// A view TypeId carries no value NULL promises. Reuse the original recursive
/// declaration author without changing the analyzed source or its domains.
pub(crate) fn view_value_type(
    value: &novarocks_scalar_types::FunctionValueType,
    control: &crate::compiler::SqlCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, crate::compiler::SqlCompileError> {
    declaration_widening::widen_declaration(value, control)
}

pub(crate) mod constant_expression;

pub(crate) mod functions;
mod helpers;
mod json_path;
mod json_syntax;
#[cfg(test)]
pub(crate) use helpers::sql_logical_projection;
pub(crate) mod declaration_widening;
mod definition_effects;
mod expression_typing;
pub(crate) use expression_typing::type_optimizer_operator;

#[cfg(test)]
use crate::column_value_type::ColumnValueType;
pub(crate) use definition_effects::FinalizedAnalysisCall;
use definition_effects::{BindingFinalizer, DefinitionEffects};
#[cfg(any(test, novarocks_dev_controls))]
pub(crate) use expression_typing::negation_for_test;
#[cfg(test)]
mod load_op_column;
mod logical_output;
#[allow(
    dead_code,
    reason = "The T4 typed-query contract flip wires this staged pre-analysis module."
)]
pub(crate) mod query_prepass;
mod recursive_cte;
mod resolve_expr;
pub(crate) use resolve_expr::{
    unsupported_call_facts, unsupported_control_expression_reason, unsupported_predicate_reason,
};
mod resolve_from;
mod value_conversion;
mod view;
pub(crate) mod write_assignment;
pub use resolve_from::TableNameView;
mod scope;
mod subquery_rewrite;

pub mod iceberg_metadata;
pub mod iceberg_ref;
pub(crate) mod mv_lineage;
mod mv_sketch_accuracy;

use arrow::datatypes::DataType;
use novarocks_sql_parser::ast;

use crate::analyze_error::AnalyzeError;
use crate::catalog::PlannerTableProvider;
use crate::column_id::ColumnId;

use crate::analysis::{
    AnalyzedOutputField as OutputColumn, AnalyzedProjectItem as ProjectItem, ExprKind, QueryBody,
    Relation, ResolvedQuery, ResolvedSelect, ResolvedSetOp, ResolvedValues, SetOpKind, SortItem,
    SubqueryInfo, TypedExpr,
};

use helpers::{expr_display_name, extract_limit, extract_offset};
use scope::AnalyzerScope;

#[cfg(test)]
pub(crate) fn display_expr_for_test(expr: &ast::Expr) -> String {
    helpers::expr_display_name(expr)
}

#[derive(Clone, Debug)]
struct RepeatGroupBySpec<'s> {
    grouping_sets: Vec<Vec<&'s ast::Expr>>,
    all_group_by_exprs: Vec<&'s ast::Expr>,
}

/// Borrow the actual plain grouping keys in their authored element/column order.
/// None as a return value denotes a profile owned by Repeat or unsupported syntax.
pub(crate) fn simple_group_by_expressions(
    group_by: &Option<ast::GroupBy>,
) -> Option<Vec<&ast::Expr>> {
    let Some(group_by) = group_by else {
        return Some(Vec::new());
    };
    if group_by.distinct || group_by.elements.is_empty() {
        return None;
    }
    let mut expressions = Vec::new();
    for element in &group_by.elements {
        let ast::GroupingElement::Simple(simple) = element else {
            return None;
        };
        if simple.columns.is_empty() {
            return None;
        }
        expressions.extend(simple.columns.iter());
    }
    Some(expressions)
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Analyze a parsed SQL query and produce a fully resolved query IR,
/// along with the bound CTE definitions and private recursion inputs.
#[cfg(test)]
pub(crate) fn analyze(
    authors: &dyn crate::compiler::SqlFunctionCatalog,
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_function_catalog(
        query,
        catalog,
        current_database,
        authors,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
}

/// Analyze using the immutable function semantics captured by the compiler
/// request.
pub(crate) fn analyze_with_function_catalog(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog(
        query,
        catalog,
        current_database,
        crate::column_id::ColumnRefFactory::new(),
        function_catalog,
        constant_policy,
        control,
    )
}

/// The resolved form of a definition that passed the original effect check.
pub(crate) struct AdmittedMvDefinition(
    ResolvedQuery,
    crate::analysis::cte::CTERegistry,
    crate::column_id::ColumnRefFactory,
    Vec<crate::catalog::SqlMvViewDependency>,
);

impl AdmittedMvDefinition {
    pub(crate) fn into_parts(
        self,
    ) -> (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
        Vec<crate::catalog::SqlMvViewDependency>,
    ) {
        (self.0, self.1, self.2, self.3)
    }
}

/// Analyze the defining query of a materialized view with its binding diagnostics.
pub(crate) fn analyze_mv_definition(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<AdmittedMvDefinition, AnalyzeError> {
    analyze_mv_definition_with_factory(
        query,
        catalog,
        current_database,
        crate::column_id::ColumnRefFactory::new(),
        function_catalog,
        constant_policy,
        control,
    )
}

pub(crate) fn analyze_mv_definition_with_factory(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    factory: crate::column_id::ColumnRefFactory,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<AdmittedMvDefinition, AnalyzeError> {
    let views = view::ViewAnalysisStack::recording();
    let (query, registry, factory) =
        analyze_with_factory_and_function_catalog_and_assignments_inner(
            query,
            catalog,
            current_database,
            factory,
            function_catalog,
            &crate::sql_mode::SqlSemanticSettings::default(),
            constant_policy,
            control,
            None,
            None,
            false,
            None,
            None,
            QueryAnalysisPurpose::MaterializedViewDefinition,
            None,
            views.clone(),
        )?;
    Ok(AdmittedMvDefinition(
        query,
        registry,
        factory,
        views.take_dependencies(),
    ))
}

/// Analyze using the semantic setting frozen by the SQL compiler.
#[cfg(test)]
pub(crate) fn analyze_with_function_catalog_and_sql_semantics(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_materialized_values_and_sql_semantics(
        query,
        catalog,
        current_database,
        function_catalog,
        sql_semantics,
        constant_policy,
        control,
        None,
    )
}

#[cfg(test)]
pub(crate) fn analyze_with_materialized_values_and_sql_semantics(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    materialized: Option<&crate::compiler::materialized_values::MaterializedValues>,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog_inner(
        query,
        catalog,
        current_database,
        crate::column_id::ColumnRefFactory::new(),
        function_catalog,
        sql_semantics,
        constant_policy,
        control,
        materialized,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Analysis receives the original statement, write, SHOW, and table argument inputs."
)]
pub(crate) fn analyze_with_write_assignments_and_sql_semantics(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    materialized: Option<&crate::compiler::materialized_values::MaterializedValues>,
    assignments: Option<&crate::compiler::SqlWriteAssignments>,
    root_session_admitted: bool,
    statement_relation: Option<&crate::compiler::StatementSystemRelationSource>,
    prepared_parameters: Option<&crate::compiler::SqlPreparedParameters>,
    table_sequence: Option<&crate::compiler::table_sequence::TableSequencePass>,
    purpose: QueryAnalysisPurpose,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog_and_assignments_inner(
        query,
        catalog,
        current_database,
        crate::column_id::ColumnRefFactory::new(),
        function_catalog,
        sql_semantics,
        constant_policy,
        control,
        materialized,
        assignments,
        root_session_admitted,
        statement_relation,
        prepared_parameters,
        purpose,
        table_sequence,
        view::ViewAnalysisStack::default(),
    )
}

/// Describe one effective query directly from semantic analysis and the captured schema.
#[expect(
    clippy::too_many_arguments,
    reason = "Original statement facts and analysis authority"
)]
pub(crate) fn describe_prepared_query(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    assignments: Option<&crate::compiler::SqlWriteAssignments>,
    materialized: Option<&crate::compiler::materialized_values::MaterializedValues>,
    parameters: &crate::compiler::SqlPreparedParameters,
    ctas_source: bool,
) -> Result<crate::compiler::SqlPreparedDescription, crate::compiler::SqlCompileError> {
    let mut description = crate::compiler::DescriptionAnalysis::new(
        parameters.positions().len(),
        constant_policy,
        control,
    )?;
    for need in parameters.contextual_needs(query) {
        if need.is_row_count() {
            let ordinal = parameters.ordinal(need.span()).ok_or_else(|| {
                AnalyzeError::internal("Row count parameter has no description occurrence")
            })?;
            description.coerce_parameter(
                ordinal,
                &novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            )?;
        }
    }
    let function_catalog =
        function_catalog.snapshot_for_description(description.parameter_backings(control)?);
    let mut factory = crate::column_id::ColumnRefFactory::new();
    factory.prepared_description = Some(Box::new(description));
    let (resolved, _, mut factory) =
        analyze_with_factory_and_function_catalog_and_assignments_inner(
            query,
            catalog,
            current_database,
            factory,
            function_catalog.as_ref(),
            sql_semantics,
            constant_policy,
            control,
            materialized,
            assignments,
            true,
            None,
            Some(parameters),
            QueryAnalysisPurpose::Ordinary,
            None,
            view::ViewAnalysisStack::default(),
        )?;
    if ctas_source {
        crate::analysis::schema::validate_definition_column_names(
            &resolved.output_columns,
            query.span,
        )?;
        crate::planning::mv::validate_persistable_output(&resolved, &factory)
            .map_err(crate::compiler::SqlCompileError::Compilation)?;
    }
    let description = factory
        .prepared_description
        .take()
        .expect("description state belongs to the original analysis");
    Ok(description.into_description(resolved.output_columns))
}

/// Test-only analysis helper that threads an existing [`ColumnRefFactory`] so that
/// ColumnIds allocated by this analysis never collide with ids the caller
/// already minted (used by MV rewrite candidate preparation, which analyzes
/// the MV defining SQL inside an already-planned user query).
#[cfg(test)]
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn analyze_with_factory(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    factory: crate::column_id::ColumnRefFactory,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog(
        query,
        catalog,
        current_database,
        factory,
        sql_catalog![Numeric],
        constant_policy,
        control,
    )
}

/// Analyze with an existing factory and the immutable function catalog
/// supplied by one compiler request.
pub(crate) fn analyze_with_factory_and_function_catalog(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    factory: crate::column_id::ColumnRefFactory,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog_inner(
        query,
        catalog,
        current_database,
        factory,
        function_catalog,
        &crate::sql_mode::SqlSemanticSettings::default(),
        constant_policy,
        control,
        None,
    )
}

fn analyze_with_factory_and_function_catalog_inner(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    factory: crate::column_id::ColumnRefFactory,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    materialized: Option<&crate::compiler::materialized_values::MaterializedValues>,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    analyze_with_factory_and_function_catalog_and_assignments_inner(
        query,
        catalog,
        current_database,
        factory,
        function_catalog,
        sql_semantics,
        constant_policy,
        control,
        materialized,
        None,
        false,
        None,
        None,
        QueryAnalysisPurpose::Ordinary,
        None,
        view::ViewAnalysisStack::default(),
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each argument is independently owned by the query analysis boundary"
)]
fn analyze_with_factory_and_function_catalog_and_assignments_inner(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    factory: crate::column_id::ColumnRefFactory,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    sql_semantics: &crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
    materialized: Option<&crate::compiler::materialized_values::MaterializedValues>,
    assignments: Option<&crate::compiler::SqlWriteAssignments>,
    root_session_admitted: bool,
    statement_relation: Option<&crate::compiler::StatementSystemRelationSource>,
    prepared_parameters: Option<&crate::compiler::SqlPreparedParameters>,
    purpose: QueryAnalysisPurpose,
    table_sequence: Option<&crate::compiler::table_sequence::TableSequencePass>,
    view_stack: view::ViewAnalysisStack,
) -> Result<
    (
        ResolvedQuery,
        crate::analysis::cte::CTERegistry,
        crate::column_id::ColumnRefFactory,
    ),
    AnalyzeError,
> {
    novarocks_scalar_types::PureCompileControl::checkpoint(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
        0,
    )
    .map_err(AnalyzeError::control)?;
    let query_semantics;
    let sql_semantics = if root_session_admitted {
        sql_semantics
    } else {
        query_semantics = crate::sql_mode::query_sql_semantics(sql_semantics, query)?;
        &query_semantics
    };
    let query = query_prepass::preanalyze(query.clone())?;
    let materialized_source = materialized
        .map(|source| source.loan(&query, control))
        .transpose()
        .map_err(|error| match error {
            crate::compiler::SqlCompileError::Cancelled => {
                AnalyzeError::control(novarocks_scalar_types::CompileControlError::Cancelled)
            }
            crate::compiler::SqlCompileError::DeadlineExceeded => {
                AnalyzeError::control(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
            }
            crate::compiler::SqlCompileError::ResourceExhausted => AnalyzeError::control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            ),
            other => AnalyzeError::internal(other.to_string()),
        })?;
    let materialized_values = materialized_source.as_ref().map(|source| source.view());
    let statement_relation = statement_relation
        .map(|source| {
            crate::compiler::statement_system_relation_site(&query)
                .map(|site| (site, source))
                .map_err(|error| AnalyzeError::internal(error.to_string()))
        })
        .transpose()?;
    let factory = std::rc::Rc::new(std::cell::RefCell::new(factory));
    let ctx = AnalyzerContext {
        grouping_scope: std::cell::RefCell::new(None),
        purpose,
        effects: if purpose.is_mv_definition() {
            DefinitionEffects::materialized_view()
        } else {
            DefinitionEffects::default()
        },
        catalog,
        current_database,
        function_catalog,
        constant_policy,
        materialized_values,
        statement_relation,
        prepared_parameters,
        table_sequence,
        control,
        sql_semantics: sql_semantics.clone(),
        factory: factory.clone(),
        view_stack,
        ctes: std::collections::HashMap::new(),
        pending_ctes: std::collections::HashSet::new(),
        next_subquery_id: std::cell::Cell::new(0),
        collected_subqueries: std::cell::RefCell::new(Vec::new()),
        cte_registry: std::cell::RefCell::new(crate::analysis::cte::CTERegistry::new()),
    };
    let resolved = ctx.analyze_query(&query)?;
    let resolved = match assignments {
        Some(assignments) => {
            if prepared_parameters
                .is_some_and(crate::compiler::SqlPreparedParameters::is_description)
            {
                ctx.check_described_write_width(&resolved, assignments, query.span)?;
            }
            ctx.bind_write_source_query(resolved, assignments, query.span)?
        }
        None => resolved,
    };
    ctx.check_control()?;
    ctx.effects.admit_definition()?;
    let registry = ctx.cte_registry.into_inner();
    let col_factory = std::rc::Rc::try_unwrap(factory)
        .map(|cell| cell.into_inner())
        .unwrap_or_else(|rc| rc.borrow().clone());
    Ok((resolved, registry, col_factory))
}

// ---------------------------------------------------------------------------
// Analyzer context
// ---------------------------------------------------------------------------

/// Analysis state belongs to one SELECT, never to an enclosing query's children.
struct GroupingAnalysis {
    /// Identity only, never dereferenced; the scoped immutable AST outlives this state.
    select: *const ast::Select,
    keys: Vec<ast::Expr>,
    repeat: bool,
    enabled: std::cell::Cell<bool>,
    next_mask_index: std::cell::Cell<usize>,
    from_scope: std::cell::RefCell<Option<AnalyzerScope>>,
    resolved_keys: std::cell::RefCell<Option<Vec<TypedExpr>>>,
    calls: std::cell::RefCell<Vec<GroupingCall>>,
}

#[derive(Clone)]
struct GroupingCall {
    syntax: GroupingSyntax,
    name: String,
    columns: Vec<String>,
    typed_arguments: Vec<TypedExpr>,
    column_id: Option<ColumnId>,
}

#[derive(Clone)]
enum GroupingSyntax {
    Call(ast::AstBox<ast::FunctionCall>),
    Operation(ast::GroupingOperation),
}
#[derive(Clone, Copy)]
pub(super) enum GroupingSyntaxRef<'a> {
    Call(&'a ast::FunctionCall),
    Operation(&'a ast::GroupingOperation),
}
impl<'a> GroupingSyntaxRef<'a> {
    fn len(self) -> usize {
        match self {
            Self::Call(call) => call.arguments.len(),
            Self::Operation(node) => node.grouping_columns.len(),
        }
    }
    fn span(self) -> novarocks_sql_parser::Span {
        match self {
            Self::Call(call) => call.span,
            Self::Operation(node) => node.span,
        }
    }
    fn arguments(self) -> Vec<&'a ast::Expr> {
        match self {
            Self::Call(call) => call.arguments.iter().map(|arg| &arg.value).collect(),
            Self::Operation(node) => node.grouping_columns.iter().collect(),
        }
    }
    fn grouping(self) -> bool {
        match self {
            Self::Call(call) => call.name.parts[0].value.eq_ignore_ascii_case("grouping"),
            Self::Operation(_) => true,
        }
    }
    fn owned(self) -> GroupingSyntax {
        match self {
            Self::Call(call) => GroupingSyntax::Call(ast::AstBox::new(call.clone())),
            Self::Operation(node) => GroupingSyntax::Operation(node.clone()),
        }
    }
}
impl GroupingSyntax {
    fn as_ref(&self) -> GroupingSyntaxRef<'_> {
        match self {
            Self::Call(call) => GroupingSyntaxRef::Call(call),
            Self::Operation(node) => GroupingSyntaxRef::Operation(node),
        }
    }
    fn matches(&self, input: GroupingSyntaxRef<'_>) -> bool {
        match (self, input) {
            (Self::Call(a), GroupingSyntaxRef::Call(b)) => a.as_ref() == b,
            (Self::Operation(a), GroupingSyntaxRef::Operation(b)) => a == b,
            _ => false,
        }
    }
    fn matches_expression(&self, expr: &ast::Expr) -> bool {
        match expr {
            ast::Expr::FunctionCall(call) => self.matches(GroupingSyntaxRef::Call(call)),
            ast::Expr::GroupingOperation(node) => self.matches(GroupingSyntaxRef::Operation(node)),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum QueryAnalysisPurpose {
    Ordinary,
    WriteSource,
    ViewDefinition,
    MaterializedViewDefinition,
    PrivateAggregateMaintenance,
}

impl QueryAnalysisPurpose {
    fn is_mv_definition(self) -> bool {
        matches!(self, Self::MaterializedViewDefinition)
    }

    fn is_view_definition(self) -> bool {
        matches!(self, Self::ViewDefinition)
    }

    fn materializes_mv_sketch_accuracy(self) -> bool {
        matches!(
            self,
            Self::MaterializedViewDefinition | Self::PrivateAggregateMaintenance
        )
    }
}

pub(super) struct AnalyzerContext<'a> {
    purpose: QueryAnalysisPurpose,
    effects: DefinitionEffects,
    grouping_scope: std::cell::RefCell<Option<std::rc::Rc<GroupingAnalysis>>>,
    view_stack: view::ViewAnalysisStack,
    pub(super) control: &'a crate::compiler::SqlCompileControl,
    pub(super) constant_policy: novarocks_functions::ConstantValidation,
    materialized_values: Option<crate::compiler::materialized_values::MaterializedValuesLoan<'a>>,
    statement_relation: Option<(
        &'a ast::Table,
        &'a crate::compiler::StatementSystemRelationSource,
    )>,
    prepared_parameters: Option<&'a crate::compiler::SqlPreparedParameters>,
    table_sequence: Option<&'a crate::compiler::table_sequence::TableSequencePass>,
    pub(super) catalog: &'a dyn PlannerTableProvider,
    pub(super) current_database: &'a str,
    pub(super) function_catalog: &'a dyn crate::compiler::SqlFunctionCatalog,
    pub(super) sql_semantics: crate::sql_mode::SqlSemanticSettings,
    /// Shared factory for allocating globally unique ColumnIds.
    pub(super) factory: std::rc::Rc<std::cell::RefCell<crate::column_id::ColumnRefFactory>>,
    /// Currently visible CTE definitions from outer scopes or earlier entries
    /// in the same WITH clause, keyed by lowercase name.
    pub(super) ctes: std::collections::HashMap<String, crate::analysis::cte::CteId>,
    /// Names declared by the current WITH clause but not yet visible because
    /// their definitions have not been analyzed.
    pub(super) pending_ctes: std::collections::HashSet<String>,
    /// Counter for generating unique subquery placeholder IDs.
    pub(super) next_subquery_id: std::cell::Cell<usize>,
    /// Counter for generating synthetic slot ids used only inside lambda expressions.
    /// Subqueries collected during expression analysis.
    /// Populated by `resolve_expr.rs`, consumed by `subquery_rewrite.rs`.
    pub(super) collected_subqueries: std::cell::RefCell<Vec<SubqueryInfo>>,
    /// Accumulated CTE registry for the current query analysis.
    pub(super) cte_registry: std::cell::RefCell<crate::analysis::cte::CTERegistry>,
}

impl<'a> AnalyzerContext<'a> {
    fn binding_finalizer(&self) -> BindingFinalizer<'_> {
        BindingFinalizer::new(
            self.function_catalog,
            &self.effects,
            self.sql_semantics.statement_time(),
            self.sql_semantics.sql_mode().decimal_overflow_policy(),
            self.control,
        )
    }

    fn scalar_effects(&self) -> crate::analysis::scalar_effects::ScalarEffectQuery<'_> {
        crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(self.function_catalog),
            control: self.control,
        }
    }

    pub(super) fn check_control(&self) -> Result<(), AnalyzeError> {
        novarocks_scalar_types::PureCompileControl::checkpoint(
            self.control,
            novarocks_scalar_types::CompilePhase::Validate,
            0,
        )
        .map_err(AnalyzeError::control)
    }

    /// The closure ensures restoration on every ordinary success/error exit.
    /// Owned AST/state avoids a borrow into a nested query or a RefCell loan
    /// across recursive expression analysis.
    fn with_grouping_scope<T>(
        &self,
        select: Option<&ast::Select>,
        analyze: impl FnOnce(&Self) -> Result<T, AnalyzeError>,
    ) -> Result<T, AnalyzeError> {
        let state = select
            .map(|select| -> Result<_, AnalyzeError> {
                let repeat = self.extract_repeat_from_group_by(select)?;
                let keys = if let Some(spec) = &repeat {
                    spec.all_group_by_exprs
                        .iter()
                        .map(|expr| (*expr).clone())
                        .collect()
                } else {
                    simple_group_by_expressions(&select.group_by)
                        .unwrap_or_default()
                        .into_iter()
                        .cloned()
                        .collect()
                };
                Ok(std::rc::Rc::new(GroupingAnalysis {
                    select,
                    keys,
                    repeat: repeat.is_some(),
                    enabled: std::cell::Cell::new(false),
                    next_mask_index: std::cell::Cell::new(0),
                    from_scope: std::cell::RefCell::new(None),
                    resolved_keys: std::cell::RefCell::new(None),
                    calls: std::cell::RefCell::new(Vec::new()),
                }))
            })
            .transpose()?;
        let previous = self.grouping_scope.replace(state);
        let result = analyze(self);
        self.grouping_scope.replace(previous);
        result
    }

    fn analyze_grouping_function(
        &self,
        function: &ast::FunctionCall,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.analyze_grouping_input(GroupingSyntaxRef::Call(function), scope)
    }
    fn analyze_grouping_input(
        &self,
        input: GroupingSyntaxRef<'_>,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use crate::analysis::LiteralValue;
        use novarocks_scalar_types::FunctionValueType;
        let grouping = input.grouping();
        let count = input.len();
        // Count occurrences, including duplicate arguments, before analyzing
        // an argument. This is Trino's GROUPING width/arity decision point.
        if grouping && count > 63 {
            return Err(AnalyzeError::too_many_arguments(
                "GROUPING supports at most 63 arguments",
                input.span(),
            ));
        }
        if count == 0 {
            return Err(AnalyzeError::invalid_argument(
                "GROUPING requires at least one argument",
                input.span(),
            ));
        }
        let state = self.grouping_scope.borrow().clone().ok_or_else(|| {
            AnalyzeError::invalid_argument("GROUPING requires a GROUP BY clause", input.span())
        })?;
        if !state.enabled.get() || state.keys.is_empty() {
            return Err(AnalyzeError::invalid_argument(
                "GROUPING arguments must be grouping columns",
                input.span(),
            ));
        }
        let from_scope = state.from_scope.borrow().clone();
        let argument_scope = from_scope.as_ref().unwrap_or(scope);
        let arguments = input.arguments();
        let mut typed_arguments = Vec::with_capacity(count);
        for argument in &arguments {
            self.check_control()?;
            typed_arguments.push(self.analyze_expr(argument, argument_scope)?);
        }
        let public_type = if grouping && count <= 31 {
            DataType::Int32
        } else {
            DataType::Int64
        };
        // Retries for alias/HAVING/ORDER BY resolution reuse only the same
        // original call occurrence, including its arguments and source span.
        let existing = state
            .calls
            .borrow()
            .iter()
            .find(|call| call.syntax.matches(input))
            .cloned();
        let call = if let Some(call) = existing {
            call
        } else {
            let index = state.next_mask_index.get();
            state.next_mask_index.set(index + 1);
            let name = format!("__grouping_fn_{index}");
            let column_id = state.repeat.then(|| {
                self.alloc_column_id(
                    None,
                    name.clone(),
                    FunctionValueType::new(DataType::Int64, false),
                )
            });
            let call = GroupingCall {
                syntax: input.owned(),
                name,
                columns: Vec::new(),
                typed_arguments,
                column_id,
            };
            state.calls.borrow_mut().push(call.clone());
            call
        };
        if !state.repeat {
            return Ok(TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Int(0)),
                value_type: FunctionValueType::new(public_type, false),
            });
        }
        let mask = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: call.column_id.expect("Repeat call has an internal mask"),
                qualifier: None,
                column: call.name,
            },
            value_type: FunctionValueType::new(DataType::Int64, false),
        };
        if public_type == DataType::Int64 {
            return Ok(mask);
        }
        // A mask for at most 31 grouping arguments fits the public INTEGER.
        // The internal Repeat slot keeps its own required BIGINT declaration.
        self.cast_with_trino_mode(
            mask,
            FunctionValueType::new(public_type, false),
            novarocks_scalar_types::TrinoCastMode::Explicit,
            input.span(),
        )
    }

    /// Reuse the completed GROUP BY author's actual expressions, including
    /// ordinal/alias expansion. Public types are already fixed before parent
    /// binding; this step grants membership and canonical Repeat key identity.
    fn validate_grouping_calls(&self, group_by: &[TypedExpr]) -> Result<(), AnalyzeError> {
        let Some(state) = self.grouping_scope.borrow().clone() else {
            return Ok(());
        };
        let existing = state.resolved_keys.borrow().clone();
        let keys = if let Some(keys) = existing {
            keys
        } else {
            let keys = group_by.to_vec();
            *state.resolved_keys.borrow_mut() = Some(keys.clone());
            keys
        };
        let mut calls = state.calls.borrow().clone();
        for call in &mut calls {
            call.columns.clear();
            for (argument, syntax) in call
                .typed_arguments
                .iter()
                .zip(call.syntax.as_ref().arguments())
            {
                let mut matched = None;
                for (index, key) in keys.iter().enumerate() {
                    self.check_control()?;
                    let equal = match (&argument.kind, &key.kind) {
                        (
                            ExprKind::ColumnRef {
                                column_id: left, ..
                            },
                            ExprKind::ColumnRef {
                                column_id: right, ..
                            },
                        ) => left == right,
                        _ => crate::analysis::expr_identity::typed_expr_semantically_eq(
                            argument,
                            key,
                            self.control,
                        )
                        .map_err(|error| {
                            use crate::compiler::SqlCompileError;
                            use novarocks_scalar_types::CompileControlError;
                            match error {
                                SqlCompileError::Cancelled => {
                                    AnalyzeError::control(CompileControlError::Cancelled)
                                }
                                SqlCompileError::DeadlineExceeded => {
                                    AnalyzeError::control(CompileControlError::DeadlineExceeded)
                                }
                                SqlCompileError::ResourceExhausted => {
                                    AnalyzeError::control(CompileControlError::ResourceExhausted)
                                }
                                SqlCompileError::Analyze(error) => error,
                                SqlCompileError::CompilationSource(source) => {
                                    AnalyzeError::shared_domain_source(source)
                                }
                                other => AnalyzeError::internal(other.to_string()),
                            }
                        })?,
                    };
                    if equal {
                        matched = Some(index);
                        break;
                    }
                }
                let Some(index) = matched else {
                    return Err(AnalyzeError::invalid_argument(
                        "GROUPING arguments must be grouping columns",
                        syntax.span(),
                    ));
                };
                let canonical = state.keys.get(index).map(expr_syntax_key).ok_or_else(|| {
                    AnalyzeError::internal("GROUP BY key ordinal is missing its original syntax")
                })??;
                call.columns.push(canonical);
            }
        }
        *state.calls.borrow_mut() = calls;
        Ok(())
    }

    fn append_grouping_calls(&self, select: &mut ResolvedSelect) {
        let state = self.grouping_scope.borrow().clone();
        let Some(state) = state else {
            return;
        };
        let Some(repeat) = &mut select.repeat else {
            return;
        };
        for call in state.calls.borrow().iter() {
            if repeat
                .grouping_fn_ids
                .iter()
                .any(|(_, id)| Some(*id) == call.column_id)
            {
                continue;
            }
            let Some(column_id) = call.column_id else {
                continue;
            };
            repeat
                .grouping_fn_args
                .push((call.name.clone(), call.columns.clone()));
            repeat.grouping_fn_ids.push((call.name.clone(), column_id));
            select.group_by.push(TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id,
                    qualifier: None,
                    column: call.name.clone(),
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            });
        }
    }

    fn grouping_display_name(&self, expression: &ast::Expr) -> String {
        let state = self.grouping_scope.borrow().clone();
        let Some(state) = state else {
            return expr_display_name(expression);
        };
        if !state.repeat {
            return expr_display_name(expression);
        }
        let calls = state.calls.borrow().clone();
        let mut display = GroupingDisplayFolder { calls: &calls };
        expr_display_name(&ast::Fold::fold_expr(&mut display, expression.clone()))
    }

    fn absorb_semantic_scope(&self, child: &Self) {
        self.next_subquery_id.set(child.next_subquery_id.get());
        self.collected_subqueries
            .borrow_mut()
            .extend(child.collected_subqueries.borrow_mut().drain(..));
        *self.cte_registry.borrow_mut() = child.cte_registry.borrow().clone();
    }

    /// Create a new empty AnalyzerScope sharing this context's factory.
    #[expect(
        private_interfaces,
        reason = "The stable SQL shape intentionally carries a crate-private implementation detail."
    )]
    pub(super) fn new_scope(&self) -> scope::AnalyzerScope {
        scope::AnalyzerScope::new(self.factory.clone())
    }

    /// Allocate a fresh ColumnId from the shared factory.
    pub(super) fn alloc_column_id(
        &self,
        qualifier: Option<String>,
        name: String,
        value_type: novarocks_scalar_types::FunctionValueType,
    ) -> crate::column_id::ColumnId {
        self.factory
            .borrow_mut()
            .create(qualifier, name, value_type)
    }

    /// Allocate a unique subquery placeholder ID.
    pub(super) fn alloc_subquery_id(&self) -> usize {
        let id = self.next_subquery_id.get();
        self.next_subquery_id.set(id + 1);
        id
    }

    fn build_with_clause_context(
        &self,
        with_clause: &ast::With,
        owner: &ast::Query,
    ) -> Result<(AnalyzerContext<'a>, Vec<crate::analysis::cte::CteId>), AnalyzeError> {
        let mut pending_ctes = self.pending_ctes.clone();
        for cte in &with_clause.ctes {
            self.check_control()?;
            pending_ctes.insert(cte.name.value.to_lowercase());
        }

        let mut child_ctx = AnalyzerContext {
            grouping_scope: std::cell::RefCell::new(None),
            purpose: self.purpose,
            effects: self.effects.clone(),
            control: self.control,
            constant_policy: self.constant_policy,
            materialized_values: self.materialized_values,
            statement_relation: self.statement_relation,
            prepared_parameters: self.prepared_parameters,
            table_sequence: self.table_sequence,
            catalog: self.catalog,
            current_database: self.current_database,
            function_catalog: self.function_catalog,
            sql_semantics: self.sql_semantics.clone(),
            factory: self.factory.clone(),
            view_stack: self.view_stack.clone(),
            ctes: self.ctes.clone(),
            pending_ctes: pending_ctes.clone(),
            next_subquery_id: std::cell::Cell::new(self.next_subquery_id.get()),
            collected_subqueries: std::cell::RefCell::new(Vec::new()),
            cte_registry: std::cell::RefCell::new(self.cte_registry.borrow().clone()),
        };
        let mut local_cte_ids = Vec::with_capacity(with_clause.ctes.len());

        for (index, cte) in with_clause.ctes.iter().enumerate() {
            self.check_control()?;
            let name = cte.name.value.to_lowercase();
            pending_ctes.remove(&name);
            child_ctx.pending_ctes = pending_ctes.clone();

            if cte.columns.as_ref().is_some_and(Vec::is_empty) {
                return Err(AnalyzeError::unsupported_query_shape(
                    "empty CTE column aliases are not supported",
                    cte.span,
                ));
            }
            let definition = if with_clause.recursive {
                query_prepass::recursive_cte_definition(cte)?
            } else {
                None
            };
            let mut resolved_cte = match definition {
                Some(definition) => child_ctx.analyze_recursive_cte(
                    cte,
                    definition,
                    query_prepass::cte_is_used(&name, &with_clause.ctes[index + 1..], owner),
                )?,
                None => child_ctx.analyze_query(&cte.query)?,
            };
            crate::analysis::schema::apply_column_aliases(
                &mut resolved_cte.output_columns,
                cte.columns.as_deref().unwrap_or(&[]),
                cte.span,
            )?;

            let output_columns = resolved_cte.output_columns.clone();
            let cte_id = child_ctx.cte_registry.borrow_mut().register(
                name.clone(),
                resolved_cte,
                output_columns,
            )?;

            child_ctx.ctes.insert(name, cte_id);
            local_cte_ids.push(cte_id);
        }

        Ok((child_ctx, local_cte_ids))
    }

    /// Top-level query analysis.
    fn analyze_query(&self, query: &ast::Query) -> Result<ResolvedQuery, AnalyzeError> {
        self.check_control()?;
        self.analyze_query_in_semantic_scope(query)
    }

    fn analyze_query_in_semantic_scope(
        &self,
        query: &ast::Query,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let modifiers = helpers::query_modifiers(query)?;
        let (maybe_child_ctx, local_cte_ids) = if let Some(ref with_clause) = query.with {
            let (child_ctx, local_cte_ids) = self.build_with_clause_context(with_clause, query)?;
            (Some(child_ctx), local_cte_ids)
        } else {
            (None, Vec::new())
        };
        let ctx = maybe_child_ctx.as_ref().unwrap_or(self);
        let result = ctx.analyze_query_body(&query.body, modifiers, query.span, local_cte_ids);
        if let Some(child_ctx) = maybe_child_ctx {
            self.absorb_semantic_scope(&child_ctx);
        }
        result
    }

    fn analyze_query_body(
        &self,
        set_expr: &ast::SetExpr,
        modifiers: &ast::QueryModifiers,
        span: novarocks_sql_parser::Span,
        local_cte_ids: Vec<crate::analysis::cte::CteId>,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let select = match set_expr {
            ast::SetExpr::Select(select) => Some(select.as_ref()),
            _ => None,
        };
        self.with_grouping_scope(select, |ctx| {
            // Analyze body (SELECT / SetOperation / VALUES)
            let (mut body, body_output) = ctx.analyze_set_expr(set_expr)?;

            // Analyze ORDER BY
            let mut order_by = ctx.analyze_order_by(
                modifiers.order_by.as_ref(),
                select,
                span,
                &body_output,
                &body,
            )?;
            if let QueryBody::Select(select) = &mut body {
                ctx.rewrite_order_aggregate_subqueries(select, &mut order_by)?;
                ctx.validate_grouping_calls(&select.group_by)?;
                ctx.append_grouping_calls(select);
            }

            // Extract LIMIT / OFFSET
            let limit = extract_limit(modifiers, ctx.prepared_parameters)?;
            let offset = extract_offset(modifiers, ctx.prepared_parameters)?;

            // Build output columns from the body
            let output_columns = body_output;

            Ok(ResolvedQuery {
                body,
                order_by,
                limit,
                offset,
                output_columns,
                local_cte_ids,
            })
        })
    }

    /// Analyze a SetExpr and return (QueryBody, output_columns).
    #[recursive::recursive]
    fn analyze_set_expr(
        &self,
        set_expr: &ast::SetExpr,
    ) -> Result<(QueryBody, Vec<OutputColumn>), AnalyzeError> {
        match set_expr {
            ast::SetExpr::Select(s) => {
                let same_select = self
                    .grouping_scope
                    .borrow()
                    .as_ref()
                    .is_some_and(|state| std::ptr::eq(state.select, s.as_ref()));
                if !same_select {
                    return self.with_grouping_scope(Some(s), |ctx| ctx.analyze_set_expr(set_expr));
                }
                // Check if GROUP BY contains ROLLUP/CUBE/GROUPING SETS.
                if let Some(repeat_spec) = self.extract_repeat_from_group_by(s)? {
                    return self.resolve_repeat_group_by(s, &repeat_spec);
                }
                let (sel, cols) = self.analyze_select(s)?;
                Ok((QueryBody::Select(sel), cols))
            }
            ast::SetExpr::Table(table) => {
                let (from, scope) = self.analyze_table_query(table)?;
                let mut projection = Vec::new();
                let mut columns = Vec::new();
                self.append_wildcard_projection(&scope, &mut projection, &mut columns)?;
                Ok((
                    QueryBody::Select(ResolvedSelect {
                        from: Some(from),
                        filter: None,
                        group_by: Vec::new(),
                        having: None,
                        projection,
                        has_aggregation: false,
                        distinct: false,
                        repeat: None,
                        apply_specs: (Vec::new()).into(),
                        predicate_apply_specs: (Vec::new()).into(),
                    }),
                    columns,
                ))
            }
            ast::SetExpr::SetOperation(_) => self.analyze_set_operation_chain(set_expr),
            ast::SetExpr::Values(values) => {
                let (resolved_values, cols) = self.analyze_values(values)?;
                Ok((QueryBody::Values(resolved_values), cols))
            }
            ast::SetExpr::Query(q) => {
                let resolved = self.analyze_query(&q.query)?;
                let cols = resolved.output_columns.clone();
                if resolved.order_by.is_empty()
                    && resolved.limit.is_none()
                    && resolved.offset.is_none()
                    && resolved.local_cte_ids.is_empty()
                {
                    return Ok((resolved.body, cols));
                }
                // A parenthesized query has its own suffix and CTE scope.
                // Retain that query under an ordinary subquery relation;
                // passthrough projection reuses its fields and ColumnIds.
                let mut projection = Vec::with_capacity(cols.len());
                for column in &cols {
                    self.check_control()?;
                    projection.push(crate::analysis::AnalyzedProjectItem {
                        expr: TypedExpr {
                            kind: ExprKind::ColumnRef {
                                column_id: column.column_id,
                                qualifier: None,
                                column: column.name.clone(),
                            },
                            value_type: column.value_type.clone(),
                        },
                        output_name: column.name.clone(),
                        field_name: column.field_name.clone(),
                        output_column_id: column.column_id,
                    });
                }
                Ok((
                    QueryBody::Select(ResolvedSelect {
                        from: Some(Relation::Subquery {
                            query: novarocks_sql_parser::ast::AstBox::new(resolved),
                            alias: String::new(),
                            output_columns: cols.clone(),
                        }),
                        filter: None,
                        group_by: vec![],
                        having: None,
                        projection,
                        has_aggregation: false,
                        distinct: false,
                        repeat: None,
                        apply_specs: (vec![]).into(),
                        predicate_apply_specs: (vec![]).into(),
                    }),
                    cols,
                ))
            }
        }
    }

    /// Lower ordered syntax inputs into the existing pairwise semantic IR.
    /// The left spine is consumed iteratively, preserving widening and names.
    fn analyze_set_operation_chain(
        &self,
        set_expr: &ast::SetExpr,
    ) -> Result<(QueryBody, Vec<OutputColumn>), AnalyzeError> {
        let mut operations = Vec::new();
        let mut leftmost = set_expr;
        while let ast::SetExpr::SetOperation(operation) = leftmost {
            self.check_control()?;
            if operation.corresponding.is_some() {
                return Err(AnalyzeError::unsupported_expression(
                    "CORRESPONDING set operations are not supported",
                    operation.span,
                ));
            }
            let unsupported_all = match (operation.operator, operation.distinct) {
                (ast::SetOperator::Intersect, false) => Some("INTERSECT ALL is not supported"),
                (ast::SetOperator::Except, false) => Some("EXCEPT ALL is not supported"),
                _ => None,
            };
            if let Some(message) = unsupported_all {
                return Err(AnalyzeError::unsupported_query_shape(
                    message,
                    operation.span,
                ));
            }
            let Some(first) = operation.inputs.first() else {
                return Err(AnalyzeError::invalid_query_shape(
                    "set operation has no input",
                    operation.span,
                ));
            };
            if operation.inputs.len() < 2
                || (!(operation.operator == ast::SetOperator::Union
                    && !operation.distinct
                    && operation.corresponding.is_none())
                    && operation.inputs.len() != 2)
            {
                return Err(AnalyzeError::invalid_query_shape(
                    "invalid set operation input count",
                    operation.span,
                ));
            }
            for right in operation.inputs.iter().skip(1).rev() {
                self.check_control()?;
                operations.push((
                    operation.operator,
                    operation.distinct,
                    right,
                    operation.span,
                ));
            }
            leftmost = first;
        }
        operations.reverse();
        let mut left_query = self.analyze_set_operand(leftmost)?;
        for (operator, distinct, right, span) in operations {
            self.check_control()?;
            let right_query = self.analyze_set_operand(right)?;
            left_query =
                self.combine_set_operands(left_query, right_query, operator, distinct, span)?;
        }
        Ok((left_query.body, left_query.output_columns))
    }

    fn combine_set_operands(
        &self,
        left_query: ResolvedQuery,
        right_query: ResolvedQuery,
        operator: ast::SetOperator,
        distinct: bool,
        span: novarocks_sql_parser::Span,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let left_cols = &left_query.output_columns;
        let right_cols = &right_query.output_columns;
        if left_cols.len() != right_cols.len() {
            return Err(AnalyzeError::invalid_query_shape(
                format!(
                    "set operation column count mismatch: left has {}, right has {}",
                    left_cols.len(),
                    right_cols.len()
                ),
                span,
            ));
        }
        let mut output_cols = Vec::new();
        output_cols.try_reserve(left_cols.len()).map_err(|_| {
            AnalyzeError::control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
        })?;
        self.factory
            .borrow_mut()
            .try_reserve_columns(left_cols.len())
            .map_err(AnalyzeError::control)?;
        for (ordinal, (lc, rc)) in left_cols.iter().zip(right_cols).enumerate() {
            self.check_control()?;
            let value_type = helpers::assignment_common_value_type(
                &lc.value_type,
                &rc.value_type,
                self.control,
            )?;
            if value_type.value_type().contains_json_path_leaf()
                && (operator != ast::SetOperator::Union || distinct)
            {
                return Err(AnalyzeError::type_mismatch(
                    "Set comparison cannot use a non-comparable JsonPath key",
                    span,
                ));
            }
            if value_type.value_type().contains_json_leaf()
                && (operator != ast::SetOperator::Union
                    || distinct
                        && value_type.logical_type()
                            != novarocks_scalar_types::ValueLogicalType::Json)
            {
                let operation = match operator {
                    ast::SetOperator::Union => "UNION DISTINCT",
                    ast::SetOperator::Intersect => "INTERSECT",
                    ast::SetOperator::Except => "EXCEPT",
                };
                return Err(AnalyzeError::unsupported_query_shape(
                    format!(
                        "{operation} output column {} has an unsupported JSON key type",
                        ordinal + 1
                    ),
                    span,
                ));
            }
            let column_id = self.alloc_column_id(None, lc.name.clone(), value_type.clone());
            if let Some(description) = &mut self.factory.borrow_mut().prepared_description {
                description.copy_origin(lc.column_id, column_id);
            }
            output_cols.push(OutputColumn {
                aliased: lc.aliased,
                field_name: lc.field_name.clone(),
                column_id,
                name: lc.name.clone(),
                value_type,
                is_internal: false,
            });
        }
        let kind = match operator {
            ast::SetOperator::Union => SetOpKind::Union,
            ast::SetOperator::Intersect => SetOpKind::Intersect,
            ast::SetOperator::Except => SetOpKind::Except,
        };
        let all = !distinct;
        Ok(ResolvedQuery {
            body: QueryBody::SetOperation(ResolvedSetOp {
                kind,
                all,
                right_recursion_probe_depth: None,
                left: novarocks_sql_parser::ast::AstBox::new(left_query),
                right: novarocks_sql_parser::ast::AstBox::new(right_query),
            }),
            order_by: vec![],
            limit: None,
            offset: None,
            output_columns: output_cols,
            local_cte_ids: vec![],
        })
    }

    fn analyze_set_operand(&self, set_expr: &ast::SetExpr) -> Result<ResolvedQuery, AnalyzeError> {
        match set_expr {
            ast::SetExpr::Query(q) => self.analyze_query(&q.query),
            _ => {
                let empty = ast::QueryModifiers::default();
                let modifiers = match set_expr {
                    ast::SetExpr::Select(select) => &select.modifiers,
                    _ => &empty,
                };
                self.analyze_query_body(set_expr, modifiers, set_expr.span(), vec![])
            }
        }
    }

    fn analyze_values(
        &self,
        values: &ast::Values,
    ) -> Result<(ResolvedValues, Vec<OutputColumn>), AnalyzeError> {
        let scope = self.new_scope();
        if values.rows.is_empty() {
            return Err(AnalyzeError::unsupported_expression(
                "empty VALUES rows are not supported",
                values.span,
            ));
        }
        let row_count = values.rows.len();
        let mut resolved_rows = Vec::with_capacity(row_count);
        let mut column_types = Vec::new();
        for row_idx in 0..row_count {
            self.check_control()?;
            let row = &values.rows[row_idx];
            let cells = ast::ValuesRowCells::new(row);
            if cells.is_empty() || cells.has_named_fields() {
                return Err(AnalyzeError::unsupported_expression(
                    "empty or named VALUES rows are not supported",
                    row.span(),
                ));
            }
            let mut resolved_row = Vec::with_capacity(cells.len());
            for (col_idx, expression) in cells.iter().enumerate() {
                self.check_control()?;
                let typed = self.analyze_expr(expression, &scope)?;
                if !matches!(row, ast::Expr::Row(_))
                    && matches!(typed.value_type.data_type(), DataType::Struct(_))
                {
                    return Err(AnalyzeError::unsupported_expression(
                        "generic row-valued VALUES expressions are not supported",
                        row.span(),
                    ));
                }
                if col_idx < column_types.len() {
                    column_types[col_idx] = helpers::assignment_common_value_type(
                        &column_types[col_idx],
                        &typed.value_type,
                        self.control,
                    )?;
                } else {
                    // Even a singleton VALUES column has a common SQL layout.
                    // The original cell is converted only during lowering.
                    column_types.push(helpers::assignment_common_value_type(
                        &typed.value_type,
                        &typed.value_type,
                        self.control,
                    )?);
                }
                resolved_row.push(typed);
            }
            resolved_rows.push(resolved_row);
        }
        let output_cols = column_types
            .iter()
            .enumerate()
            .map(|(i, ty)| {
                self.check_control()?;
                let name = format!("column_{i}");
                let value_type = helpers::with_nullability(ty.clone(), true);
                let column_id = self.alloc_column_id(None, name.clone(), value_type.clone());
                Ok(OutputColumn {
                    aliased: false,
                    field_name: None,
                    column_id,
                    name,
                    value_type,
                    is_internal: false,
                })
            })
            .collect::<Result<Vec<_>, AnalyzeError>>()?;
        for (ordinal, column) in output_cols.iter().enumerate() {
            let temporal = column.value_type.value_type().temporal().is_some();
            let temporal_array = matches!(
                column.value_type.value_type().kind(),
                novarocks_scalar_types::ValueKind::List(item) if item.contains_temporal()
            );
            if !temporal && !temporal_array && self.factory.borrow().prepared_description.is_none()
            {
                continue;
            }
            for (row, source) in resolved_rows.iter_mut().zip(values.rows.iter()) {
                self.check_control()?;
                let Some(cell) = row.get_mut(ordinal) else {
                    continue;
                };
                // The VALUES coercion is attached to the original row expression.
                if !matches!(source, ast::Expr::Row(_)) {
                    self.observe_implicit_type(cell, &column.value_type)?;
                }
                if temporal_array
                    && matches!(cell.value_type.data_type(), DataType::List(_))
                    && !cell.value_type.same_value_domain(&column.value_type)
                    && novarocks_scalar_types::array_common_coercion_types_valid_observed(
                        &cell.value_type,
                        &column.value_type,
                        || self.check_control(),
                    )?
                {
                    // Freeze the exact conversion of UNKNOWN array elements before
                    // lowering VALUES. A physical carrier cast cannot author a
                    // nested temporal declaration.
                    *cell = value_conversion::coerce_array_common_argument(
                        &self.binding_finalizer(),
                        cell.clone(),
                        &column.value_type,
                        self.constant_policy,
                        source.span(),
                    )?;
                } else if temporal && !cell.value_type.same_value_domain(&column.value_type) {
                    *cell = self.cast_to_value_type(
                        cell.clone(),
                        column.value_type.clone(),
                        values.span,
                    )?;
                }
            }
        }
        Ok((
            ResolvedValues {
                rows: resolved_rows,
                output_columns: output_cols.clone(),
            },
            output_cols,
        ))
    }

    /// Analyze a SELECT statement.
    fn analyze_select(
        &self,
        select: &ast::Select,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        self.analyze_select_in_semantic_scope(select, None)
    }

    fn analyze_select_in_semantic_scope(
        &self,
        select: &ast::Select,
        group_by_override: Option<&[&ast::Expr]>,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        // --- FROM clause ---
        let (from, scope) = if let Some(relation) = &select.from {
            let (relation, scope) = self.analyze_from(relation)?;
            (Some(relation), scope)
        } else {
            (None, self.new_scope())
        };

        // Finish FROM recursion before allocating the SELECT analysis frame.
        // Nested derived tables must not retain every outer projection,
        // grouping and subquery-rewrite temporary on the planning stack.
        self.analyze_select_after_from(select, from, scope, group_by_override)
    }

    #[inline(never)]
    fn analyze_select_after_from(
        &self,
        select: &ast::Select,
        from: Option<Relation>,
        scope: AnalyzerScope,
        group_by_override: Option<&[&ast::Expr]>,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        // --- WHERE clause ---
        let filter = match &select.selection {
            Some(expr) => Some(self.require_boolean_predicate(
                self.analyze_expr(expr, &scope)?,
                "WHERE clause",
                expr.span(),
            )?),
            None => None,
        };

        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            *state.from_scope.borrow_mut() = Some(scope.clone());
            state.enabled.set(true);
        }
        // --- SELECT list (before GROUP BY so aliases are available) ---
        let (projection, mut output_columns) =
            self.analyze_projection(&select.projection, &scope)?;

        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            state.enabled.set(false);
        }
        // --- GROUP BY (with SELECT alias fallback) ---
        let group_by_exprs = match group_by_override {
            Some(expressions) => expressions.to_vec(),
            None => simple_group_by_expressions(&select.group_by).ok_or_else(|| {
                AnalyzeError::internal(
                    "internal error: repeat GROUP BY must be expanded before select analysis",
                )
            })?,
        };
        let mut group_by = Vec::with_capacity(group_by_exprs.len());
        for gb_expr in group_by_exprs {
            if let ast::Expr::Literal(ast::Literal {
                kind:
                    ast::LiteralKind::Long {
                        parsed_value: n, ..
                    },
                ..
            }) = gb_expr
            {
                let pos = usize::try_from(*n).map_err(|e| {
                    AnalyzeError::invalid_literal(
                        format!("invalid GROUP BY position: {e}"),
                        gb_expr.span(),
                    )
                })?;
                if pos == 0 || pos > projection.len() {
                    return Err(AnalyzeError::invalid_argument(
                        format!(
                            "GROUP BY position {pos} is out of range (1..{})",
                            projection.len()
                        ),
                        gb_expr.span(),
                    ));
                }
                let select_item = select.projection.get(pos - 1).ok_or_else(|| {
                    AnalyzeError::invalid_argument(
                        format!("GROUP BY position {pos} is out of range"),
                        gb_expr.span(),
                    )
                })?;
                let select_expr = match select_item {
                    ast::SelectItem::SingleColumn(column) => &column.expression,
                    _ => {
                        return Err(AnalyzeError::invalid_argument(
                            format!("GROUP BY position {pos} must reference a select expression"),
                            gb_expr.span(),
                        ));
                    }
                };
                if self.expr_contains_aggregate(select_expr) {
                    return Err(AnalyzeError::invalid_argument(
                        format!("GROUP BY position {pos} cannot reference an aggregate expression"),
                        gb_expr.span(),
                    ));
                }
                if contains_subquery_placeholder(&projection[pos - 1].expr) {
                    return Err(AnalyzeError::unsupported_query_shape(
                        "subquery is not supported in GROUP BY",
                        gb_expr.span(),
                    ));
                }
                group_by.push(projection[pos - 1].expr.clone());
                continue;
            }
            match self
                .effects
                .try_scope(|| self.analyze_expr(gb_expr, &scope))
            {
                Ok(typed) => {
                    self.effects.admit_selected_scope()?;
                    if contains_subquery_placeholder(&typed) {
                        return Err(AnalyzeError::unsupported_query_shape(
                            "subquery is not supported in GROUP BY",
                            gb_expr.span(),
                        ));
                    }
                    group_by.push(typed);
                }
                Err(error) if error.control_error().is_some() => return Err(error),
                Err(_) => {
                    // Try SELECT aliases: GROUP BY alias_name
                    let mut alias_scope = scope.clone();
                    for item in &projection {
                        if let Some(name) = &item.field_name {
                            alias_scope.add_column(None, name, item.expr.value_type.clone());
                        }
                    }
                    let typed = self
                        .effects
                        .try_scope(|| self.analyze_expr(gb_expr, &alias_scope))?;
                    self.effects.admit_selected_scope()?;
                    // Substitute alias ref with original expression
                    let typed = self.substitute_select_aliases(typed, &projection);
                    if contains_subquery_placeholder(&typed) {
                        return Err(AnalyzeError::unsupported_query_shape(
                            "subquery is not supported in GROUP BY",
                            gb_expr.span(),
                        ));
                    }
                    group_by.push(typed);
                }
            }
        }

        // BITMAP / HLL columns cannot participate in GROUP BY because they
        // have no comparable scalar identity. Reject upfront so the user
        // sees a clear error before lowering / codegen.
        for (ordinal, gb) in group_by.iter().enumerate() {
            if gb.value_type.value_type().contains_json_path_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    "GROUP BY cannot use a non-comparable JsonPath key",
                    select.span,
                ));
            }
            if gb.value_type.value_type().contains_json_leaf()
                && gb.value_type.logical_type() != novarocks_scalar_types::ValueLogicalType::Json
            {
                return Err(AnalyzeError::unsupported_query_shape(
                    format!("GROUP BY key {} contains a nested JSON value", ordinal + 1),
                    select.span,
                ));
            }
            if let Some(logical) = scope.logical_type_of_expr(gb).filter(is_bitmap_or_hll_type) {
                return Err(AnalyzeError::invalid_argument(
                    format!(
                        "BITMAP/HLL columns cannot appear in GROUP BY (column has type {logical:?})"
                    ),
                    select.span,
                ));
            }
        }

        // --- Detect aggregation ---
        let has_agg_in_select = self.select_has_aggregate_functions(&select.projection);
        let has_aggregation = !group_by.is_empty()
            || has_agg_in_select
            || select
                .having
                .as_ref()
                .is_some_and(|expr| self.expr_contains_aggregate(expr));

        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            state.enabled.set(true);
        }
        // --- HAVING ---
        // Resolve against the FROM scope. If a HAVING reference matches a SELECT
        // alias, substitute with the aliased expression so the emitter sees the
        // real aggregate call (e.g. `total` → `sum(v)`).
        let having = match &select.having {
            Some(expr) => {
                let prior_subqueries = self.collected_subqueries.borrow().len();
                let analyzed = self.effects.try_scope(|| self.analyze_expr(expr, &scope));
                match analyzed {
                    Ok(h) => {
                        self.effects.admit_selected_scope()?;
                        Some(self.require_boolean_predicate(h, "HAVING clause", expr.span())?)
                    }
                    Err(error) if error.control_error().is_some() => return Err(error),
                    Err(_) => {
                        self.collected_subqueries
                            .borrow_mut()
                            .truncate(prior_subqueries);
                        // Maybe references a SELECT alias — build alias scope
                        let mut alias_scope = scope.clone();
                        for item in &projection {
                            self.check_control()?;
                            if let Some(name) = &item.field_name {
                                alias_scope.add_column(None, name, item.expr.value_type.clone());
                            }
                        }
                        let h = self
                            .effects
                            .try_scope(|| self.analyze_expr(expr, &alias_scope))?;
                        self.effects.admit_selected_scope()?;
                        // Substitute alias refs with real expressions
                        Some(self.require_boolean_predicate(
                            self.substitute_select_aliases(h, &projection),
                            "HAVING clause",
                            expr.span(),
                        )?)
                    }
                }
            }
            None => None,
        };

        // --- DISTINCT ---
        self.validate_grouping_calls(&group_by)?;

        let distinct = select.distinct;
        if distinct {
            for (ordinal, item) in projection.iter().enumerate() {
                let ty = &item.expr.value_type;
                if ty.value_type().contains_json_path_leaf() {
                    return Err(AnalyzeError::type_mismatch(
                        "SELECT DISTINCT cannot use a non-comparable JsonPath key",
                        select.span,
                    ));
                }
                if ty.value_type().contains_json_leaf()
                    && ty.logical_type() != novarocks_scalar_types::ValueLogicalType::Json
                {
                    return Err(AnalyzeError::unsupported_query_shape(
                        format!(
                            "SELECT DISTINCT output column {} contains a nested JSON value",
                            ordinal + 1
                        ),
                        select.span,
                    ));
                }
            }
        }

        let mut resolved_select = ResolvedSelect {
            from,
            filter,
            group_by,
            having,
            projection,
            has_aggregation,
            distinct,
            repeat: None,
            apply_specs: (Vec::new()).into(),
            predicate_apply_specs: (Vec::new()).into(),
        };

        // --- Subquery rewriting ---
        // If the WHERE or HAVING clause contained subqueries (recorded as
        // SubqueryPlaceholder nodes), rewrite them into JOINs now.
        let has_subqueries = !self.collected_subqueries.borrow().is_empty();
        if has_subqueries {
            let mut mutable_scope = scope;
            self.rewrite_subqueries(&mut resolved_select, &mut mutable_scope)?;
            sync_output_columns_from_projection(&mut output_columns, &resolved_select.projection);
        }

        Ok((resolved_select, output_columns))
    }

    /// Replace ColumnRef nodes that match SELECT aliases with the aliased expression.
    fn substitute_select_aliases(&self, expr: TypedExpr, projection: &[ProjectItem]) -> TypedExpr {
        self.substitute_select_aliases_inner(expr, projection, false)
    }

    /// Like [`substitute_select_aliases`] but only rewrites a `ColumnRef`
    /// when the name does NOT also resolve as a column from the FROM scope.
    /// SELECT items reference table columns far more often than they
    /// reference earlier aliases, so suppress the rewrite whenever the
    /// FROM column is in scope to avoid breaking semantics for queries
    /// like `SELECT n + 1 AS n, (n + 1) * (n + 1) AS sq FROM t`.
    fn substitute_select_aliases_for_select(
        &self,
        expr: TypedExpr,
        projection: &[ProjectItem],
        from_scope: &AnalyzerScope,
    ) -> TypedExpr {
        self.substitute_select_aliases_for_select_inner(expr, projection, from_scope, false)
    }

    #[recursive::recursive]
    fn substitute_select_aliases_for_select_inner(
        &self,
        expr: TypedExpr,
        projection: &[ProjectItem],
        from_scope: &AnalyzerScope,
        inside_agg: bool,
    ) -> TypedExpr {
        match expr.kind {
            ExprKind::ColumnRef {
                ref qualifier,
                ref column,
                ..
            } if qualifier.is_none() && !inside_agg => {
                if from_scope.resolve(None, column).is_ok() {
                    // The FROM clause already binds this column; do not
                    // shadow it with an earlier SELECT alias.
                    return expr;
                }
                let col_lower = column.to_lowercase();
                for item in projection {
                    if item
                        .field_name
                        .as_ref()
                        .is_some_and(|name| name.to_lowercase() == col_lower)
                    {
                        return item.expr.clone();
                    }
                }
                expr
            }
            ExprKind::BooleanConnective { left, op, right } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::BooleanConnective {
                    left: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_for_select_inner(
                            left.into_inner(),
                            projection,
                            from_scope,
                            inside_agg,
                        ),
                    ),
                    op,
                    right: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_for_select_inner(
                            right.into_inner(),
                            projection,
                            from_scope,
                            inside_agg,
                        ),
                    ),
                },
            },
            ExprKind::FunctionCall {
                name,
                args,
                distinct,
                binding,
                volatility,
            } => {
                let is_agg =
                    crate::analyzer::functions::is_aggregate_function(self.function_catalog, &name);
                TypedExpr {
                    value_type: expr.value_type.clone(),

                    kind: ExprKind::FunctionCall {
                        name,
                        args: args
                            .into_iter()
                            .map(|arg| {
                                self.substitute_select_aliases_for_select_inner(
                                    arg,
                                    projection,
                                    from_scope,
                                    inside_agg || is_agg,
                                )
                            })
                            .collect(),
                        distinct,
                        binding,
                        volatility,
                    },
                }
            }
            ExprKind::LambdaFunction { params, body } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::LambdaFunction {
                    params,
                    body: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_for_select_inner(
                            body.into_inner(),
                            projection,
                            from_scope,
                            inside_agg,
                        ),
                    ),
                },
            },
            ExprKind::AggregateCall {
                occurrence,
                filter,
                name,
                args,
                distinct,
                order_by,
                resolved,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::AggregateCall {
                    occurrence,
                    filter,
                    name,
                    args: args
                        .into_iter()
                        .map(|arg| {
                            self.substitute_select_aliases_for_select_inner(
                                arg, projection, from_scope, true,
                            )
                        })
                        .collect(),
                    distinct,
                    order_by: order_by
                        .into_iter()
                        .map(|item| SortItem {
                            expr: self.substitute_select_aliases_for_select_inner(
                                item.expr, projection, from_scope, true,
                            ),
                            ..item
                        })
                        .collect(),
                    resolved,
                },
            },
            ExprKind::Cast {
                cast_mode,
                expr: inner,
                target,
                decimal_overflow_policy,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Cast {
                    cast_mode,
                    expr: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_for_select_inner(
                            inner.into_inner(),
                            projection,
                            from_scope,
                            inside_agg,
                        ),
                    ),
                    target,
                    decimal_overflow_policy,
                },
            },
            ExprKind::Nested(inner) => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(
                    self.substitute_select_aliases_for_select_inner(
                        inner.into_inner(),
                        projection,
                        from_scope,
                        inside_agg,
                    ),
                )),
            },
            ExprKind::IsNull {
                expr: inner,
                negated,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::IsNull {
                    expr: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_for_select_inner(
                            inner.into_inner(),
                            projection,
                            from_scope,
                            inside_agg,
                        ),
                    ),
                    negated,
                },
            },
            ExprKind::Case {
                ieee_float_equality,
                operand,
                when_then,
                else_expr,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Case {
                    ieee_float_equality,
                    operand: operand.map(|expr| {
                        novarocks_sql_parser::ast::AstBox::new(
                            self.substitute_select_aliases_for_select_inner(
                                expr.into_inner(),
                                projection,
                                from_scope,
                                inside_agg,
                            ),
                        )
                    }),
                    when_then: when_then
                        .into_iter()
                        .map(|(when, then)| {
                            (
                                self.substitute_select_aliases_for_select_inner(
                                    when, projection, from_scope, inside_agg,
                                ),
                                self.substitute_select_aliases_for_select_inner(
                                    then, projection, from_scope, inside_agg,
                                ),
                            )
                        })
                        .collect(),
                    else_expr: else_expr.map(|expr| {
                        novarocks_sql_parser::ast::AstBox::new(
                            self.substitute_select_aliases_for_select_inner(
                                expr.into_inner(),
                                projection,
                                from_scope,
                                inside_agg,
                            ),
                        )
                    }),
                },
            },
            _ => expr,
        }
    }

    #[recursive::recursive]
    fn substitute_select_aliases_inner(
        &self,
        expr: TypedExpr,
        projection: &[ProjectItem],
        inside_agg: bool,
    ) -> TypedExpr {
        match expr.kind {
            ExprKind::ColumnRef {
                ref qualifier,
                ref column,
                ..
            } if qualifier.is_none() && !inside_agg => {
                // Check if this column name matches a SELECT alias
                let col_lower = column.to_lowercase();
                for item in projection {
                    if item
                        .field_name
                        .as_ref()
                        .is_some_and(|name| name.to_lowercase() == col_lower)
                    {
                        return item.expr.clone();
                    }
                }
                expr
            }
            ExprKind::BooleanConnective { left, op, right } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::BooleanConnective {
                    left: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_inner(
                            left.into_inner(),
                            projection,
                            inside_agg,
                        ),
                    ),
                    op,
                    right: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_inner(
                            right.into_inner(),
                            projection,
                            inside_agg,
                        ),
                    ),
                },
            },
            ExprKind::FunctionCall {
                name,
                args,
                distinct,
                binding,
                volatility,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::FunctionCall {
                    name,
                    args: args
                        .into_iter()
                        .map(|arg| {
                            self.substitute_select_aliases_inner(arg, projection, inside_agg)
                        })
                        .collect(),
                    distinct,
                    binding,
                    volatility,
                },
            },
            ExprKind::LambdaFunction { params, body } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::LambdaFunction {
                    params,
                    body: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_inner(
                            body.into_inner(),
                            projection,
                            inside_agg,
                        ),
                    ),
                },
            },
            ExprKind::AggregateCall {
                occurrence,
                filter,
                name,
                args,
                distinct,
                order_by,
                resolved,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::AggregateCall {
                    occurrence,
                    filter,
                    name,
                    args: args
                        .into_iter()
                        .map(|arg| self.substitute_select_aliases_inner(arg, projection, true))
                        .collect(),
                    distinct,
                    order_by: order_by
                        .into_iter()
                        .map(|item| SortItem {
                            expr: self.substitute_select_aliases_inner(item.expr, projection, true),
                            ..item
                        })
                        .collect(),
                    resolved,
                },
            },
            ExprKind::Cast {
                cast_mode,
                expr: inner,
                target,
                decimal_overflow_policy,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Cast {
                    cast_mode,
                    expr: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_inner(
                            inner.into_inner(),
                            projection,
                            inside_agg,
                        ),
                    ),
                    target,
                    decimal_overflow_policy,
                },
            },
            ExprKind::Nested(inner) => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(
                    self.substitute_select_aliases_inner(
                        inner.into_inner(),
                        projection,
                        inside_agg,
                    ),
                )),
            },
            ExprKind::IsNull {
                expr: inner,
                negated,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::IsNull {
                    expr: novarocks_sql_parser::ast::AstBox::new(
                        self.substitute_select_aliases_inner(
                            inner.into_inner(),
                            projection,
                            inside_agg,
                        ),
                    ),
                    negated,
                },
            },
            ExprKind::Case {
                ieee_float_equality,
                operand,
                when_then,
                else_expr,
            } => TypedExpr {
                value_type: expr.value_type.clone(),

                kind: ExprKind::Case {
                    ieee_float_equality,
                    operand: operand.map(|expr| {
                        novarocks_sql_parser::ast::AstBox::new(
                            self.substitute_select_aliases_inner(
                                expr.into_inner(),
                                projection,
                                inside_agg,
                            ),
                        )
                    }),
                    when_then: when_then
                        .into_iter()
                        .map(|(when, then)| {
                            (
                                self.substitute_select_aliases_inner(when, projection, inside_agg),
                                self.substitute_select_aliases_inner(then, projection, inside_agg),
                            )
                        })
                        .collect(),
                    else_expr: else_expr.map(|expr| {
                        novarocks_sql_parser::ast::AstBox::new(
                            self.substitute_select_aliases_inner(
                                expr.into_inner(),
                                projection,
                                inside_agg,
                            ),
                        )
                    }),
                },
            },
            // For other node types, return as-is
            _ => expr,
        }
    }

    /// Check if a SELECT's GROUP BY clause contains ROLLUP/CUBE/GROUPING SETS.
    /// Returns the explicit grouping-set levels plus the full GROUP BY key list.
    fn extract_repeat_from_group_by<'s>(
        &self,
        select: &'s ast::Select,
    ) -> Result<Option<RepeatGroupBySpec<'s>>, AnalyzeError> {
        let Some(group_by) = &select.group_by else {
            return Ok(None);
        };
        if group_by.distinct {
            return Err(AnalyzeError::unsupported_expression(
                "GROUP BY DISTINCT is not supported",
                group_by.span,
            ));
        }
        if group_by.elements.is_empty() || group_by.elements.iter().any(|element| matches!(element, ast::GroupingElement::Simple(simple) if simple.columns.is_empty())) {
            return Err(AnalyzeError::unsupported_expression("empty simple GROUP BY profiles are not supported", group_by.span));
        }
        if group_by
            .elements
            .iter()
            .all(|element| matches!(element, ast::GroupingElement::Simple(_)))
        {
            return Ok(None);
        }
        let [ast::GroupingElement::Sets(sets)] = group_by.elements.as_slice() else {
            return Err(AnalyzeError::unsupported_expression(
                "mixed or AUTO GROUP BY elements are not supported",
                group_by.span,
            ));
        };
        let groups = sets
            .sets
            .iter()
            .map(|group| group.as_slice())
            .collect::<Vec<_>>();
        let grouping_sets = match sets.kind {
            ast::GroupingSetsKind::Explicit => {
                groups.iter().map(|group| group.iter().collect()).collect()
            }
            ast::GroupingSetsKind::Rollup => rollup_grouping_sets(&groups),
            ast::GroupingSetsKind::Cube => cube_grouping_sets(&groups),
        };
        let all_group_by_exprs = if sets.kind == ast::GroupingSetsKind::Explicit {
            unique_exprs_in_order(groups.iter().flat_map(|group| group.iter()))?
        } else {
            flatten_grouping_groups(&groups)
        };
        Ok(Some(RepeatGroupBySpec {
            grouping_sets,
            all_group_by_exprs,
        }))
    }

    /// Resolve `GROUP BY ROLLUP/CUBE/GROUPING SETS` into a single SELECT with
    /// RepeatInfo instead of rewriting to UNION ALL branches.
    ///
    /// The SELECT is analyzed once with the union of all grouping keys in the
    /// GROUP BY. RepeatInfo records the per-level null patterns and grouping_id
    /// bitmaps so the Repeat operator can replay the grouping-set semantics.
    fn resolve_repeat_group_by(
        &self,
        select: &ast::Select,
        repeat_spec: &RepeatGroupBySpec<'_>,
    ) -> Result<(QueryBody, Vec<OutputColumn>), AnalyzeError> {
        use crate::analysis::RepeatInfo;

        let all_rollup_columns: Vec<String> = repeat_spec
            .all_group_by_exprs
            .iter()
            .map(|expr| expr_syntax_key(expr))
            .collect::<Result<_, _>>()?;

        // StarRocks uses the last grouping argument as the least-significant
        // bit, so for GROUPING_ID(a, b) nulling b yields 0b01, not 0b10.
        let total_grouping_columns = all_rollup_columns.len();
        let mut repeat_column_ref_list: Vec<Vec<String>> =
            Vec::with_capacity(repeat_spec.grouping_sets.len());
        let mut grouping_ids: Vec<u64> = Vec::with_capacity(repeat_spec.grouping_sets.len());

        for grouping_set in &repeat_spec.grouping_sets {
            let non_null_cols: Vec<String> = grouping_set
                .iter()
                .map(|expr| expr_syntax_key(expr))
                .collect::<Result<_, _>>()?;
            let active_cols: std::collections::HashSet<String> =
                non_null_cols.iter().cloned().collect();
            repeat_column_ref_list.push(non_null_cols);

            let mut bitmap: u64 = 0;
            for (idx, col_name) in all_rollup_columns.iter().enumerate() {
                if !active_cols.contains(col_name) {
                    let bit_pos = total_grouping_columns - 1 - idx;
                    bitmap |= 1u64 << bit_pos;
                }
            }
            grouping_ids.push(bitmap);
        }

        // Analyze the original expressions with real, query-local mask
        // references. Only the GROUP BY key union is expanded for Repeat.
        let (mut sel, mut cols) =
            self.analyze_select_in_semantic_scope(select, Some(&repeat_spec.all_group_by_exprs))?;
        let state = self
            .grouping_scope
            .borrow()
            .clone()
            .expect("SELECT grouping scope installed");
        let calls = state.calls.borrow().clone();
        let mut grouping_fn_args: Vec<_> = calls
            .iter()
            .map(|call| (call.name.clone(), call.columns.clone()))
            .collect();
        let mut grouping_fn_ids: Vec<_> = calls
            .iter()
            .map(|call| (call.name.clone(), call.column_id.expect("Repeat call mask")))
            .collect();
        if calls.is_empty() && !all_rollup_columns.is_empty() {
            let name = "__grouping_fn_0".to_string();
            state.next_mask_index.set(1);
            let id = self.alloc_column_id(
                None,
                name.clone(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            );
            grouping_fn_args.push((name.clone(), all_rollup_columns.clone()));
            grouping_fn_ids.push((name, id));
        }
        for (name, column_id) in &grouping_fn_ids {
            sel.group_by.push(TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: *column_id,
                    qualifier: None,
                    column: name.clone(),
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            });
        }

        // A grouping key that some level's grouping set leaves out holds NULL
        // in that level's rows, so every place that names it -- the key
        // itself, the projection item that reads it, and this query's output
        // column -- has to say so. The logical build widens the materialized
        // Repeat slot for the same reason; if only that layer widened, a
        // query wrapped in a CTE would hand a nullable child to a
        // non-nullable declared output and be refused while adapting it.
        let nulled_keys: std::collections::HashSet<crate::column_id::ColumnId> = grouping_ids
            .iter()
            .flat_map(|bitmap| {
                (0..total_grouping_columns).filter(move |idx| {
                    let bit = total_grouping_columns - 1 - *idx;
                    bitmap & (1u64 << bit) != 0
                })
            })
            .filter(|idx| {
                matches!(
                    sel.group_by.get(*idx).map(|key| &key.kind),
                    Some(ExprKind::ColumnRef { .. })
                )
            })
            .map(|idx| match &sel.group_by[idx].kind {
                ExprKind::ColumnRef { column_id, .. } => *column_id,
                _ => unreachable!("filtered grouping key is a column reference"),
            })
            .collect();
        if !nulled_keys.is_empty() {
            for key in &mut sel.group_by {
                if let ExprKind::ColumnRef { column_id, .. } = &key.kind
                    && nulled_keys.contains(column_id)
                {
                    key.value_type = key
                        .value_type
                        .with_nullable(true)
                        .expect("validated root NULL contract");
                }
            }
            let mut nulled_outputs = std::collections::HashSet::new();
            for item in &mut sel.projection {
                if let ExprKind::ColumnRef { column_id, .. } = &item.expr.kind
                    && nulled_keys.contains(column_id)
                {
                    item.expr.value_type = item
                        .expr
                        .value_type
                        .with_nullable(true)
                        .expect("validated root NULL contract");
                    nulled_outputs.insert(item.output_column_id);
                }
            }
            for column in &mut cols {
                if nulled_outputs.contains(&column.column_id) {
                    column.value_type = column
                        .value_type
                        .with_nullable(true)
                        .expect("validated root NULL contract");
                }
            }
        }

        // Attach RepeatInfo to the resolved SELECT.
        sel.repeat = Some(RepeatInfo {
            repeat_column_ref_list,
            repeat_column_ref_ids: Vec::new(),
            grouping_ids,
            all_rollup_columns,
            all_rollup_column_ids: Vec::new(),
            grouping_fn_args,
            grouping_fn_arg_ids: Vec::new(),
            grouping_fn_ids,
        });

        Ok((QueryBody::Select(sel), cols))
    }

    fn keeps_described_projection_origin(
        &self,
        expression: &ast::Expr,
        scope: &AnalyzerScope,
    ) -> bool {
        if self.factory.borrow().prepared_description.is_none() {
            return true;
        }
        match expression {
            ast::Expr::Identifier(identifier) => {
                scope.computed_column_for(&identifier.value).is_none()
            }
            ast::Expr::Dereference(_) => true,
            _ => false,
        }
    }

    /// Analyze the SELECT projection list.
    fn analyze_projection(
        &self,
        items: &[ast::SelectItem],
        scope: &AnalyzerScope,
    ) -> Result<(Vec<ProjectItem>, Vec<OutputColumn>), AnalyzeError> {
        let mut projection: Vec<ProjectItem> = Vec::new();
        let mut output_columns = Vec::new();
        // StarRocks allows later SELECT items to reference earlier item
        // aliases by name. Track those aliases in a parallel scope so name
        // resolution succeeds; afterwards we rewrite every `ColumnRef` that
        // matches an earlier alias to the alias's already-analyzed
        // expression, so the codegen sees inlined expressions instead of
        // unbound projection slot references.
        let mut effective_scope = scope.clone();

        for item in items {
            self.check_control()?;
            match item {
                ast::SelectItem::SingleColumn(column) => {
                    let expr = &column.expression;
                    if let Some(alias) = &column.alias {
                        let typed = self.analyze_expr(expr, &effective_scope)?;
                        let typed =
                            self.substitute_select_aliases_for_select(typed, &projection, scope);
                        let name = alias.value.clone();
                        let projection_origin =
                            self.keeps_described_projection_origin(expr, &effective_scope);
                        let column_id = match &typed.kind {
                            ExprKind::ColumnRef { column_id, .. }
                                if projection_origin
                                    && !matches!(expr, ast::Expr::Cast(_))
                                    && !is_grouping_call(expr) =>
                            {
                                *column_id
                            }
                            _ => self.alloc_column_id(None, name.clone(), typed.value_type.clone()),
                        };
                        // A direct reference keeps its original source record. New
                        // occurrences retain the exact producer's complete witness
                        // before planner symbol rewrites hand it to the root owner.
                        // A same-carrier explicit CAST may simplify to a reference,
                        // but still owns a separate output domain occurrence.
                        if !projection_origin
                            || !matches!(&typed.kind, ExprKind::ColumnRef { .. })
                            || matches!(expr, ast::Expr::Cast(_))
                            || is_grouping_call(expr)
                        {
                            let logical =
                                self.logical_output_type(Some(expr), &typed, &effective_scope)?;
                            self.factory
                                .borrow_mut()
                                .set_logical_type(column_id, logical);
                        }
                        output_columns.push(OutputColumn {
                            aliased: true,
                            field_name: Some(name.clone()),
                            column_id,
                            name: name.clone(),
                            value_type: typed.value_type.clone(),

                            is_internal: false,
                        });
                        // Make the alias visible to later items in the same
                        // projection list, but only if it does not already
                        // collide with a column from the FROM scope; otherwise
                        // the alias would shadow the underlying column and
                        // future items would resolve to the alias expression
                        // instead of the FROM column.
                        if scope.resolve(None, &name).is_err() {
                            effective_scope.add_column_with_id(
                                None,
                                &name,
                                column_id,
                                typed.value_type.clone(),
                            );
                        }
                        projection.push(ProjectItem {
                            field_name: Some(name.clone()),
                            expr: typed,
                            output_name: name,
                            output_column_id: column_id,
                        });
                    } else {
                        let typed = self.analyze_expr(expr, &effective_scope)?;
                        let typed =
                            self.substitute_select_aliases_for_select(typed, &projection, scope);
                        let projection_origin =
                            self.keeps_described_projection_origin(expr, &effective_scope);
                        let (name, column_id) = match &typed.kind {
                            ExprKind::ColumnRef {
                                column_id, column, ..
                            } if projection_origin
                                && !matches!(expr, ast::Expr::Cast(_))
                                && !is_grouping_call(expr) =>
                            {
                                (column.clone(), *column_id)
                            }
                            _ => {
                                let n = self.grouping_display_name(expr);
                                let id =
                                    self.alloc_column_id(None, n.clone(), typed.value_type.clone());
                                (n, id)
                            }
                        };
                        // A direct reference keeps its original source record. New
                        // occurrences retain the exact producer's complete witness
                        // before planner symbol rewrites hand it to the root owner.
                        // A same-carrier explicit CAST may simplify to a reference,
                        // but still owns a separate output domain occurrence.
                        if !projection_origin
                            || !matches!(&typed.kind, ExprKind::ColumnRef { .. })
                            || matches!(expr, ast::Expr::Cast(_))
                            || is_grouping_call(expr)
                        {
                            let logical =
                                self.logical_output_type(Some(expr), &typed, &effective_scope)?;
                            self.factory
                                .borrow_mut()
                                .set_logical_type(column_id, logical);
                        }
                        output_columns.push(OutputColumn {
                            aliased: false,
                            field_name: natural_field_name(expr),
                            column_id,
                            name: name.clone(),
                            value_type: typed.value_type.clone(),

                            is_internal: false,
                        });
                        projection.push(ProjectItem {
                            field_name: natural_field_name(expr),
                            expr: typed,
                            output_name: name,
                            output_column_id: column_id,
                        });
                    }
                }
                ast::SelectItem::AllColumns(columns) => {
                    if !columns.aliases.is_empty() {
                        return Err(AnalyzeError::unsupported_expression(
                            "wildcard column aliases are not supported",
                            columns.span,
                        ));
                    }
                    let Some(target) = &columns.target else {
                        self.append_wildcard_projection(
                            scope,
                            &mut projection,
                            &mut output_columns,
                        )?;
                        continue;
                    };
                    let chain = ast::identifier_chain_observed(target, |_| self.check_control())?
                        .ok_or_else(|| {
                        AnalyzeError::unsupported_expression(
                            "computed wildcard targets are not supported",
                            columns.span,
                        )
                    })?;
                    let mut prefix = chain.iter_rev().collect::<Vec<_>>();
                    prefix.reverse();
                    let qualifier_str = prefix
                        .iter()
                        .map(|ident| ident.value.as_str())
                        .collect::<Vec<_>>()
                        .join(".");
                    // Tables are registered under their alias (or bare table
                    // name) in scope, but users can address them with the
                    // multi-part name they typed (e.g. `db.t0.*`). Fall back
                    // to the last identifier segment when the full string
                    // does not match anything, so `<db>.<tbl>.*` finds the
                    // same columns as `<tbl>.*`.
                    let fallback_qualifier = qualifier_str
                        .rsplit('.')
                        .next()
                        .unwrap_or(&qualifier_str)
                        .to_string();
                    let mut found = false;
                    for (qualifier, col_name, col_id, value_type, field_name) in
                        scope.iter_qualified_columns(&qualifier_str).chain(
                            if fallback_qualifier != qualifier_str {
                                Some(scope.iter_qualified_columns(&fallback_qualifier))
                            } else {
                                None
                            }
                            .into_iter()
                            .flatten(),
                        )
                    {
                        self.check_control()?;
                        found = true;
                        let typed = TypedExpr {
                            kind: ExprKind::ColumnRef {
                                column_id: *col_id,
                                qualifier: qualifier.clone(),
                                column: col_name.clone(),
                            },
                            value_type: value_type.clone(),
                        };
                        output_columns.push(OutputColumn {
                            aliased: false,
                            field_name: field_name.clone(),
                            column_id: *col_id,
                            name: col_name.clone(),
                            value_type: value_type.clone(),

                            is_internal: false,
                        });
                        projection.push(ProjectItem {
                            field_name: field_name.clone(),
                            expr: typed,
                            output_name: col_name.clone(),
                            output_column_id: *col_id,
                        });
                    }
                    if !found {
                        return Err(AnalyzeError::unknown_table(
                            format!("no columns found for qualifier `{qualifier_str}`"),
                            columns.span,
                        ));
                    }
                }
            }
        }

        Ok((projection, output_columns))
    }

    fn append_wildcard_projection(
        &self,
        scope: &AnalyzerScope,
        projection: &mut Vec<ProjectItem>,
        output_columns: &mut Vec<OutputColumn>,
    ) -> Result<(), AnalyzeError> {
        for (qualifier, col_name, col_id, value_type, field_name) in scope.iter_columns() {
            self.check_control()?;
            let (typed, id) = if let Some(expr) = field_name
                .as_deref()
                .and_then(|name| scope.computed_column_for(name))
            {
                let id = self.alloc_column_id(None, col_name.clone(), expr.value_type.clone());
                let logical = self.logical_output_type(None, expr, scope)?;
                self.factory.borrow_mut().set_logical_type(id, logical);
                (expr.clone(), id)
            } else {
                (
                    TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id: *col_id,
                            qualifier: qualifier.clone(),
                            column: col_name.clone(),
                        },
                        value_type: value_type.clone(),
                    },
                    *col_id,
                )
            };
            output_columns.push(OutputColumn {
                aliased: false,
                field_name: field_name.clone(),
                column_id: id,
                name: col_name.clone(),
                value_type: typed.value_type.clone(),

                is_internal: false,
            });
            projection.push(ProjectItem {
                field_name: field_name.clone(),
                expr: typed,
                output_name: col_name.clone(),
                output_column_id: id,
            });
        }
        Ok(())
    }

    /// Like `analyze_projection` but uses `wildcard_scope` for `SELECT *`
    /// expansion and `expr_scope` for all other expression resolution.
    /// This prevents outer scope columns from leaking into wildcard expansion
    /// inside correlated subqueries.
    fn analyze_projection_with_wildcard_scope(
        &self,
        items: &[ast::SelectItem],
        expr_scope: &AnalyzerScope,
        wildcard_scope: &AnalyzerScope,
    ) -> Result<(Vec<ProjectItem>, Vec<OutputColumn>), AnalyzeError> {
        let mut projection = Vec::new();
        let mut output_columns = Vec::new();

        for item in items {
            self.check_control()?;
            match item {
                ast::SelectItem::AllColumns(columns) if columns.target.is_none() => {
                    if !columns.aliases.is_empty() {
                        return Err(AnalyzeError::unsupported_expression(
                            "wildcard column aliases are not supported",
                            columns.span,
                        ));
                    }
                    for (qualifier, col_name, col_id, value_type, field_name) in
                        wildcard_scope.iter_columns()
                    {
                        self.check_control()?;
                        let typed = TypedExpr {
                            kind: ExprKind::ColumnRef {
                                column_id: *col_id,
                                qualifier: qualifier.clone(),
                                column: col_name.clone(),
                            },
                            value_type: value_type.clone(),
                        };
                        output_columns.push(OutputColumn {
                            aliased: false,
                            field_name: field_name.clone(),
                            column_id: *col_id,
                            name: col_name.clone(),
                            value_type: value_type.clone(),

                            is_internal: false,
                        });
                        projection.push(ProjectItem {
                            field_name: field_name.clone(),
                            expr: typed,
                            output_name: col_name.clone(),
                            output_column_id: *col_id,
                        });
                    }
                }
                // All other items use the full scope (including outer for correlation)
                _ => {
                    let (mut p, mut o) =
                        self.analyze_projection(std::slice::from_ref(item), expr_scope)?;
                    projection.append(&mut p);
                    output_columns.append(&mut o);
                }
            }
        }

        Ok((projection, output_columns))
    }

    /// Rebuild the FROM scope from an already-resolved Relation tree.
    /// Used by ORDER BY fallback when the expression doesn't match projection columns.
    fn rebuild_from_scope(&self, relation: &Relation) -> Result<((), AnalyzerScope), AnalyzeError> {
        let mut scope = self.new_scope();
        self.collect_relation_scope(relation, &mut scope)?;
        Ok(((), scope))
    }

    #[recursive::recursive]
    fn collect_relation_scope(
        &self,
        relation: &Relation,
        scope: &mut AnalyzerScope,
    ) -> Result<(), AnalyzeError> {
        match relation {
            Relation::SystemTable {
                alias,
                declaration,
                output_columns,
                required_columns,
                ..
            } => self.add_system_table_scope_fields(
                scope,
                alias,
                declaration,
                output_columns,
                required_columns,
            ),
            Relation::Scan(scan) => {
                let mut local_scope = self.new_scope();
                let qualifier = scan.alias.as_deref().unwrap_or(&scan.table.name);
                let base_len = scan.table.columns.len();
                let meta_len = scan.table.iceberg_row_lineage_metadata_columns.len();
                if scan.column_ids.len() >= base_len {
                    local_scope.add_table_with_ids(
                        Some(qualifier),
                        &scan.table.columns,
                        &scan.column_ids[..base_len],
                        self.control,
                    )?;
                } else {
                    local_scope.add_table(Some(qualifier), &scan.table.columns, self.control)?;
                }
                if !scan.table.iceberg_row_lineage_metadata_columns.is_empty() {
                    if scan.column_ids.len() == base_len + meta_len {
                        local_scope.add_iceberg_metadata_columns_with_ids(
                            qualifier,
                            &scan.table.iceberg_row_lineage_metadata_columns,
                            &scan.column_ids[base_len..],
                            self.control,
                        )?;
                    } else {
                        local_scope.add_iceberg_metadata_columns(
                            qualifier,
                            &scan.table.iceberg_row_lineage_metadata_columns,
                            self.control,
                        )?;
                    }
                }
                local_scope.apply_column_aliases(&scan.column_aliases, scan.alias_span)?;
                scope.merge(&local_scope);
                Ok(())
            }
            Relation::Subquery {
                alias,
                output_columns,
                ..
            } => {
                for col in output_columns {
                    scope.add_field(Some(alias.as_str()), col);
                }
                Ok(())
            }
            Relation::Join(join_rel) => {
                self.collect_relation_scope(&join_rel.left, scope)?;
                self.collect_relation_scope(&join_rel.right, scope)?;
                Ok(())
            }
            Relation::GenerateSeries(gs) => {
                let qualifier = gs.alias.as_deref();
                scope.add_column_with_id(
                    qualifier,
                    &gs.column_name,
                    gs.output_column_id,
                    novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                );
                Ok(())
            }
            Relation::Unnest(unnest) => {
                let qualifier = unnest.alias.as_deref().unwrap_or("unnest");
                for col in &unnest.output_columns {
                    scope.add_field(Some(qualifier), col);
                }
                Ok(())
            }
            Relation::CTEConsume {
                alias,
                output_columns,
                ..
            } => {
                for col in output_columns {
                    scope.add_field(Some(alias.as_str()), col);
                }
                Ok(())
            }
            Relation::IcebergMetadataScan(rel) => {
                // The relation already carries the resolved schema, including
                // the schema-derived partition and bound columns a frozen
                // shape cannot know about. Re-deriving the frozen shape here
                // would leave a partitioned table's `partition` unresolvable on
                // this path only.
                let qualifier = rel.alias.as_deref().unwrap_or(&rel.table.name);
                // ORDER BY-only columns must reference the original scan
                // bindings, just as ordinary Scan columns do above.
                scope.add_table_with_ids(
                    Some(qualifier),
                    &rel.table.columns,
                    &rel.column_ids,
                    self.control,
                )?;
                Ok(())
            }
            Relation::IcebergDeltaScan(rel) => {
                // Mirror Scan: expose base columns + row-lineage metadata
                // columns under the alias (or table name).
                let qualifier = rel.alias.as_deref().unwrap_or(&rel.table.name);
                let base_len = rel.table.columns.len();
                let meta_len = rel.table.iceberg_row_lineage_metadata_columns.len();
                if rel.column_ids.len() >= base_len {
                    scope.add_table_with_ids(
                        Some(qualifier),
                        &rel.table.columns,
                        &rel.column_ids[..base_len],
                        self.control,
                    )?;
                } else {
                    scope.add_table(Some(qualifier), &rel.table.columns, self.control)?;
                }
                if rel.column_ids.len() == base_len + meta_len {
                    scope.add_iceberg_metadata_columns_with_ids(
                        qualifier,
                        &rel.table.iceberg_row_lineage_metadata_columns,
                        &rel.column_ids[base_len..],
                        self.control,
                    )?;
                } else {
                    scope.add_iceberg_metadata_columns(
                        qualifier,
                        &rel.table.iceberg_row_lineage_metadata_columns,
                        self.control,
                    )?;
                }
                Ok(())
            }
        }
    }

    fn rewrite_order_aggregate_subqueries(
        &self,
        select: &mut ResolvedSelect,
        order_by: &mut [SortItem],
    ) -> Result<(), AnalyzeError> {
        use subquery_rewrite::expr_contains_placeholder;

        self.collected_subqueries.borrow_mut().retain(|subquery| {
            order_by
                .iter()
                .any(|sort| expr_contains_placeholder(&sort.expr, subquery.id))
        });
        if self.collected_subqueries.borrow().is_empty() {
            return Ok(());
        }
        let mut scope = self
            .grouping_scope
            .borrow()
            .as_ref()
            .and_then(|state| state.from_scope.borrow().clone())
            .ok_or_else(|| {
                AnalyzeError::internal("ORDER BY aggregate has no original input scope")
            })?;

        // Route input scalar queries through the same Apply author used for
        // SELECT and HAVING. The original sort items retain their output roles.
        let visible = select.projection.len();
        select
            .projection
            .extend(order_by.iter().map(|sort| ProjectItem {
                expr: sort.expr.clone(),
                output_name: String::new(),
                field_name: None,
                output_column_id: ColumnId::UNSET,
            }));
        self.rewrite_subqueries(select, &mut scope)?;
        for (sort, item) in order_by.iter_mut().zip(select.projection.drain(visible..)) {
            sort.expr = item.expr;
        }
        Ok(())
    }

    /// Analyze ORDER BY clause.
    fn analyze_order_by(
        &self,
        order_by: Option<&ast::OrderBy>,
        ast_select: Option<&ast::Select>,
        span: novarocks_sql_parser::Span,
        body_output: &[OutputColumn],
        body: &QueryBody,
    ) -> Result<Vec<SortItem>, AnalyzeError> {
        let Some(order_by) = order_by else {
            return Ok(vec![]);
        };
        if order_by.items.is_empty() {
            return Err(AnalyzeError::invalid_argument(
                "ORDER BY requires a sort key",
                order_by.span,
            ));
        }
        let order_by_exprs = &order_by.items;

        // Build a projection scope from body output columns for ORDER BY resolution.
        let mut projection_scope = self.new_scope();
        for col in body_output {
            projection_scope.add_field(None, col);
        }
        // Also register qualified column refs from projection items
        // so ORDER BY a.id works when SELECT has a.id
        if let QueryBody::Select(sel) = body {
            for item in &sel.projection {
                if let ExprKind::ColumnRef {
                    column_id,
                    qualifier: Some(ref q),
                    ref column,
                } = item.expr.kind
                {
                    projection_scope.add_column_with_id(
                        Some(q),
                        column,
                        column_id,
                        item.expr.value_type.clone(),
                    );
                }
            }
        }

        // Pre-aggregation (FROM) scope used to rebind aggregate arguments
        // below. An ORDER BY aggregate's argument must reference a base column,
        // not a projection alias of the same name. Built once; rebuilding it
        // from base-table scans reuses their ColumnIds (no minting), so it has
        // no effect on non-aggregate ORDER BY items.
        let order_by_from_scope: Option<AnalyzerScope> = match body {
            QueryBody::Select(sel) => match sel
                .from
                .as_ref()
                .map(|rel| self.rebuild_from_scope(rel))
                .transpose()
            {
                Ok(scope) => scope.map(|(_, scope)| scope),
                Err(error) if error.control_error().is_some() => return Err(error),
                Err(_) => None,
            },
            _ => None,
        };

        let mut sort_items = Vec::with_capacity(order_by_exprs.len());
        for ob in order_by_exprs {
            // Try resolving against the projection scope first, then fall back
            // to a numeric literal reference (ORDER BY 1, 2, ...)
            let typed = match &ob.sort_key {
                ast::Expr::Literal(ast::Literal {
                    kind:
                        ast::LiteralKind::Long {
                            parsed_value: n, ..
                        },
                    ..
                }) => {
                    // Positional reference: ORDER BY 1
                    let pos: usize = usize::try_from(*n).map_err(|e| {
                        AnalyzeError::invalid_literal(
                            format!("invalid ORDER BY position: {e}"),
                            ob.sort_key.span(),
                        )
                    })?;
                    if pos == 0 || pos > body_output.len() {
                        return Err(AnalyzeError::invalid_argument(
                            format!(
                                "ORDER BY position {pos} is out of range (1..{})",
                                body_output.len()
                            ),
                            ob.sort_key.span(),
                        ));
                    }
                    let col = &body_output[pos - 1];
                    TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id: col.column_id,
                            qualifier: None,
                            column: col.name.clone(),
                        },
                        value_type: col.value_type.clone(),
                    }
                }
                _ => {
                    // First: check if the ORDER BY expression textually matches
                    // a SELECT list expression. If so, resolve as a reference to
                    // the output alias. This handles ORDER BY count(x) matching
                    // SELECT count(x) as alias.
                    let ob_text = expr_syntax_key(&ob.sort_key)?;
                    let mut matched_alias = None;
                    // Match ORDER BY expression text against SELECT item
                    // expressions (not aliases). This handles ORDER BY
                    // count(distinct x) matching SELECT count(distinct x) as y.
                    if let QueryBody::Select(sel) = body
                        && let Some(ast_sel) = ast_select
                    {
                        // Bare-identifier ORDER BY (`ORDER BY k1`) must prefer
                        // the projection's output alias over the SELECT item's
                        // underlying analyzed expression: the SELECT item may
                        // analyse to a synthetic expression that's no longer
                        // valid in the post-Project scope (FULL OUTER USING
                        // expands `k1` into `coalesce(t1.k1, t2.k1)`, which
                        // references columns the SORT operator can no longer
                        // see). Promote the alias-match path to fire first
                        // for plain identifiers; AST-text matching is still
                        // useful for `ORDER BY a.c` echoing `SELECT a.c`,
                        // where preserving qualifiers matters.
                        let ob_is_bare_ident = matches!(ob.sort_key, ast::Expr::Identifier(_));
                        for (ast_item, ir_item) in
                            ast_sel.projection.iter().zip(sel.projection.iter())
                        {
                            if ob_is_bare_ident
                                && ir_item
                                    .field_name
                                    .as_ref()
                                    .is_some_and(|name| name.to_lowercase() == ob_text)
                            {
                                let col_id = select_item_output_column_id(
                                    ir_item,
                                    self,
                                    &ir_item.output_name,
                                );
                                matched_alias = Some(TypedExpr {
                                    kind: ExprKind::ColumnRef {
                                        column_id: col_id,
                                        qualifier: None,
                                        column: ir_item.output_name.clone(),
                                    },
                                    value_type: ir_item.expr.value_type.clone(),
                                });
                                break;
                            }
                            let ast_expr_text = match ast_item {
                                ast::SelectItem::SingleColumn(column) => {
                                    expr_syntax_key(&column.expression)?
                                }
                                _ => continue,
                            };
                            // Exact AST match means the user wrote the
                            // same expression as the SELECT item: reuse the
                            // analyzed expression directly so qualifiers and
                            // sub-expressions are preserved. Without this,
                            // `SELECT a.c, b.c ... ORDER BY a.c, b.c` would
                            // produce two unqualified `c` refs and collapse
                            // both keys onto the first projection slot.
                            let separately_evaluated_aggregate = if matches!(
                                ast_item,
                                ast::SelectItem::SingleColumn(column)
                                    if self.expr_contains_aggregate(&column.expression)
                            ) {
                                !self
                                    .scalar_effects()
                                    .typed(&ir_item.expr)
                                    .map_err(crate::analysis::scalar_effects::as_analyze_error)?
                                    .can_share()
                            } else {
                                false
                            };
                            if ast_expr_text == ob_text && !separately_evaluated_aggregate {
                                matched_alias = Some(ir_item.expr.clone());
                                break;
                            }
                            // Output-name (alias) match: the user is
                            // referring to the projection's *output* column
                            // by name. Use a synthetic unqualified ColumnRef
                            // so post-aggregation contexts (GROUP BY,
                            // HAVING) can resolve the alias against the
                            // projection-output scope rather than against
                            // the pre-aggregation FROM-scope.
                            if ir_item
                                .field_name
                                .as_ref()
                                .is_some_and(|name| name.to_lowercase() == ob_text)
                            {
                                let col_id = select_item_output_column_id(
                                    ir_item,
                                    self,
                                    &ir_item.output_name,
                                );
                                matched_alias = Some(TypedExpr {
                                    kind: ExprKind::ColumnRef {
                                        column_id: col_id,
                                        qualifier: None,
                                        column: ir_item.output_name.clone(),
                                    },
                                    value_type: ir_item.expr.value_type.clone(),
                                });
                                break;
                            }
                        }
                    }
                    if let Some(alias_ref) = matched_alias {
                        alias_ref
                    } else {
                        // Try projection scope first, then fall back to FROM scope
                        match self
                            .effects
                            .try_scope(|| self.analyze_expr(&ob.sort_key, &projection_scope))
                        {
                            Ok(typed) => {
                                self.effects.admit_selected_scope()?;
                                if let QueryBody::Select(sel) = body {
                                    self.substitute_select_aliases(typed, &sel.projection)
                                } else {
                                    typed
                                }
                            }
                            Err(error) if error.control_error().is_some() => return Err(error),
                            Err(proj_err) => {
                                if let QueryBody::Select(sel) = body {
                                    if let Some(ref from_rel) = sel.from {
                                        let (_, from_scope) = self.rebuild_from_scope(from_rel)?;
                                        match self.effects.try_scope(|| self.analyze_expr(&ob.sort_key, &from_scope)) {
                                            Ok(typed) => {
                                                self.effects.admit_selected_scope()?;
                                                self.substitute_select_aliases(typed, &sel.projection)
                                            }
                                            Err(error) if error.control_error().is_some() => {
                                                return Err(error);
                                            }
                                            Err(error)
                                                if matches!(error.kind(),
                                                    crate::analyze_error::AnalyzeErrorKind::TypeMismatch
                                                    | crate::analyze_error::AnalyzeErrorKind::FunctionNotAggregate
                                                    | crate::analyze_error::AnalyzeErrorKind::ExpressionNotScalar
                                                    | crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression) =>
                                            {
                                                return Err(error);
                                            }
                                            Err(_) => {
                                                let mut alias_scope = from_scope.clone();
                                                for item in &sel.projection {
                                                    let col_id = select_item_output_column_id(
                                                        item,
                                                        self,
                                                        &item.output_name,
                                                    );
                                                    if let Some(name) = &item.field_name {
                                                        alias_scope.add_column_with_id(
                                                            None,
                                                            name,
                                                            col_id,
                                                            item.expr.value_type.clone(),
                                                        );
                                                    }
                                                }
                                                match self.effects.try_scope(|| self.analyze_expr(&ob.sort_key, &alias_scope))
                                                {
                                                    Ok(typed) => {
                                                        self.effects.admit_selected_scope()?;
                                                        self.substitute_select_aliases(typed, &sel.projection)
                                                    }
                                                    Err(error)
                                                        if error.control_error().is_some() =>
                                                    {
                                                        return Err(error);
                                                    }
                                                    Err(_) => return Err(proj_err),
                                                }
                                            }
                                        }
                                    } else {
                                        return Err(proj_err);
                                    }
                                } else {
                                    return Err(proj_err);
                                }
                            }
                        }
                    }
                }
            };

            // Rebind columns inside aggregate arguments to the base FROM scope.
            // The projection-scope resolution above can mis-bind a column
            // *inside* an aggregate (e.g. `v1` in `ORDER BY abs(min(v1)) +
            // abs(v1)` where `min(v1) AS v1` shadows the base column), minting a
            // phantom ColumnId the aggregate's child scope never produces. Only
            // aggregate args are touched; top-level references are unchanged.
            let typed = match &order_by_from_scope {
                Some(from_scope) => self.rebind_order_by_agg_args(typed, from_scope, false),
                None => typed,
            };
            if typed.value_type.value_type().contains_json_path_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    "ORDER BY cannot use a non-comparable JsonPath key",
                    ob.sort_key.span(),
                ));
            }
            if typed.value_type.value_type().contains_json_leaf() {
                return Err(AnalyzeError::type_mismatch(
                    "ORDER BY requires an orderable type; the sort key contains JSON",
                    ob.sort_key.span(),
                ));
            }
            if contains_subquery_placeholder(&typed)
                && (!matches!(body, QueryBody::Select(select) if !select.distinct)
                    || !self
                        .collected_subqueries
                        .borrow()
                        .iter()
                        .filter(|subquery| {
                            subquery_rewrite::expr_contains_placeholder(&typed, subquery.id)
                        })
                        .all(|subquery| {
                            matches!(subquery.kind, crate::analysis::SubqueryKind::Scalar)
                                && subquery_rewrite::placeholder_is_aggregate_input(
                                    &typed,
                                    subquery.id,
                                )
                        }))
            {
                return Err(AnalyzeError::unsupported_query_shape(
                    "subquery is not supported in ORDER BY",
                    ob.span,
                ));
            }

            let (asc, nulls_first) = helpers::sort_item_flags(ob);

            sort_items.push(SortItem {
                expr: typed,
                asc,
                nulls_first,
            });
        }

        // BITMAP / HLL columns cannot participate in ORDER BY because they
        // are opaque blobs with no ordering. Check the projection scope for
        // alias references, then the FROM scope for direct column refs.
        let from_scope_for_check: Option<AnalyzerScope> = if let QueryBody::Select(sel) = body {
            match sel
                .from
                .as_ref()
                .map(|rel| self.rebuild_from_scope(rel))
                .transpose()
            {
                Ok(scope) => scope.map(|(_, scope)| scope),
                Err(error) if error.control_error().is_some() => return Err(error),
                Err(_) => None,
            }
        } else {
            None
        };
        for item in &sort_items {
            let logical = projection_scope
                .logical_type_of_expr(&item.expr)
                .filter(is_bitmap_or_hll_type)
                .or_else(|| {
                    from_scope_for_check
                        .as_ref()
                        .and_then(|s| s.logical_type_of_expr(&item.expr))
                        .filter(is_bitmap_or_hll_type)
                });
            if let Some(logical) = logical {
                return Err(AnalyzeError::invalid_argument(
                    format!(
                        "BITMAP/HLL columns cannot appear in ORDER BY (column has type {logical:?})"
                    ),
                    span,
                ));
            }
        }

        Ok(sort_items)
    }

    /// Rebind `ColumnRef`s that occur inside an aggregate argument to the
    /// pre-aggregation `from_scope`, so an ORDER BY aggregate binds its
    /// argument to the base column rather than a SELECT alias of the same
    /// name. Aggregates cannot nest, so once `inside_agg` is set every
    /// `ColumnRef` reached is an aggregate argument and is re-resolved by name
    /// against the FROM scope (kept as-is when the name is not a base column).
    /// Top-level references (`inside_agg == false`) are returned unchanged —
    /// they may legitimately point at projection outputs (for example a FULL
    /// OUTER USING coalesce column that is only valid above the Project).
    #[recursive::recursive]
    fn rebind_order_by_agg_args(
        &self,
        expr: TypedExpr,
        from_scope: &AnalyzerScope,
        inside_agg: bool,
    ) -> TypedExpr {
        let TypedExpr {
            kind,
            mut value_type,
        } = expr;
        let kind = match kind {
            ExprKind::Let {
                binding,
                initializer,
                body,
            } => ExprKind::Let {
                binding,
                initializer: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    initializer.into_inner(),
                    from_scope,
                    inside_agg,
                )),
                body: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    body.into_inner(),
                    from_scope,
                    inside_agg,
                )),
            },
            ExprKind::ColumnRef {
                column_id,
                qualifier,
                column,
            } => {
                let column_id = if inside_agg {
                    match from_scope.resolve_value_type(qualifier.as_deref(), &column) {
                        Ok((base_id, base_type)) => {
                            value_type = base_type;
                            base_id
                        }
                        Err(_) => column_id,
                    }
                } else {
                    column_id
                };
                ExprKind::ColumnRef {
                    column_id,
                    qualifier,
                    column,
                }
            }
            ExprKind::AggregateCall {
                occurrence,
                filter,
                name,
                args,
                distinct,
                order_by,
                resolved,
            } => ExprKind::AggregateCall {
                occurrence,
                filter,
                name,
                args: args
                    .into_iter()
                    .map(|arg| self.rebind_order_by_agg_args(arg, from_scope, true))
                    .collect(),
                distinct,
                order_by: order_by
                    .into_iter()
                    .map(|item| SortItem {
                        expr: self.rebind_order_by_agg_args(item.expr, from_scope, true),
                        asc: item.asc,
                        nulls_first: item.nulls_first,
                    })
                    .collect(),
                resolved,
            },
            ExprKind::BooleanConnective { left, op, right } => ExprKind::BooleanConnective {
                left: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    left.into_inner(),
                    from_scope,
                    inside_agg,
                )),
                op,
                right: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    right.into_inner(),
                    from_scope,
                    inside_agg,
                )),
            },
            ExprKind::FunctionCall {
                name,
                args,
                distinct,
                binding,
                volatility,
            } => ExprKind::FunctionCall {
                name,
                args: args
                    .into_iter()
                    .map(|arg| self.rebind_order_by_agg_args(arg, from_scope, inside_agg))
                    .collect(),
                distinct,
                binding,
                volatility,
            },
            ExprKind::Cast {
                cast_mode,
                expr: inner,
                target,
                decimal_overflow_policy,
            } => ExprKind::Cast {
                cast_mode,
                expr: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    inner.into_inner(),
                    from_scope,
                    inside_agg,
                )),
                target,
                decimal_overflow_policy,
            },
            ExprKind::IsNull {
                expr: inner,
                negated,
            } => ExprKind::IsNull {
                expr: novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                    inner.into_inner(),
                    from_scope,
                    inside_agg,
                )),
                negated,
            },
            ExprKind::Nested(inner) => ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(
                self.rebind_order_by_agg_args(inner.into_inner(), from_scope, inside_agg),
            )),
            ExprKind::Case {
                ieee_float_equality,
                operand,
                when_then,
                else_expr,
            } => ExprKind::Case {
                ieee_float_equality,
                operand: operand.map(|e| {
                    novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                        e.into_inner(),
                        from_scope,
                        inside_agg,
                    ))
                }),
                when_then: when_then
                    .into_iter()
                    .map(|(when, then)| {
                        (
                            self.rebind_order_by_agg_args(when, from_scope, inside_agg),
                            self.rebind_order_by_agg_args(then, from_scope, inside_agg),
                        )
                    })
                    .collect(),
                else_expr: else_expr.map(|e| {
                    novarocks_sql_parser::ast::AstBox::new(self.rebind_order_by_agg_args(
                        e.into_inner(),
                        from_scope,
                        inside_agg,
                    ))
                }),
            },
            // Leaves and node kinds that cannot carry an aggregate argument
            // needing a base-column rebind (Literal, LambdaParamRef,
            // SubqueryPlaceholder, WindowCall, LambdaFunction, Lambda): keep
            // as-is. This mirrors substitute_select_aliases_inner's coverage.
            other => other,
        };
        TypedExpr { kind, value_type }
    }
}

#[recursive::recursive]
fn contains_subquery_placeholder(expr: &TypedExpr) -> bool {
    match &expr.kind {
        ExprKind::SubqueryPlaceholder { .. } => true,
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => contains_subquery_placeholder(left) || contains_subquery_placeholder(right),
        ExprKind::Cast { expr, .. } | ExprKind::IsNull { expr, .. } => {
            contains_subquery_placeholder(expr)
        }
        ExprKind::FunctionCall { args, .. } => args.iter().any(contains_subquery_placeholder),
        ExprKind::LambdaFunction { body, .. } | ExprKind::Lambda { body, .. } => {
            contains_subquery_placeholder(body)
        }
        ExprKind::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => args
            .iter()
            .chain(order_by.iter().map(|item| &item.expr))
            .chain(filter.as_deref())
            .any(contains_subquery_placeholder),
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .as_ref()
                .is_some_and(|expr| contains_subquery_placeholder(expr))
                || when_then.iter().any(|(when, then)| {
                    contains_subquery_placeholder(when) || contains_subquery_placeholder(then)
                })
                || else_expr
                    .as_ref()
                    .is_some_and(|expr| contains_subquery_placeholder(expr))
        }
        ExprKind::Nested(inner) => contains_subquery_placeholder(inner),
        ExprKind::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter().any(contains_subquery_placeholder)
                || partition_by.iter().any(contains_subquery_placeholder)
                || order_by
                    .iter()
                    .any(|item| contains_subquery_placeholder(&item.expr))
        }
        ExprKind::ColumnRef { .. }
        | ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_) => false,
    }
}

fn select_item_output_column_id(
    item: &ProjectItem,
    ctx: &AnalyzerContext<'_>,
    fallback_name: &str,
) -> crate::column_id::ColumnId {
    if item.output_column_id != crate::column_id::ColumnId::UNSET {
        return item.output_column_id;
    }
    match &item.expr.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        _ => ctx.alloc_column_id(
            None,
            fallback_name.to_string(),
            item.expr.value_type.clone(),
        ),
    }
}

fn is_grouping_call(expression: &ast::Expr) -> bool {
    matches!(expression, ast::Expr::GroupingOperation(_))
        || matches!(expression, ast::Expr::FunctionCall(function)
        if function.name.parts.len() == 1
        && function.name.parts[0].value.eq_ignore_ascii_case("grouping"))
}

fn expr_syntax_key(expr: &ast::Expr) -> Result<String, AnalyzeError> {
    novarocks_sql_parser::printer::print_expression(expr)
        .map(|sql| sql.to_lowercase())
        .map_err(|error| AnalyzeError::unsupported_expression(error.to_string(), expr.span()))
}

/// Keep historical planner labels while all value/type binding uses the
/// original GROUPING call. Numeric user syntax never enters this substitution.
struct GroupingDisplayFolder<'a> {
    calls: &'a [GroupingCall],
}
impl ast::Fold for GroupingDisplayFolder<'_> {
    fn fold_query(&mut self, query: ast::Query) -> ast::Query {
        query
    }
    fn fold_expr(&mut self, expression: ast::Expr) -> ast::Expr {
        if let Some(index) = self
            .calls
            .iter()
            .position(|call| call.syntax.matches_expression(&expression))
        {
            return ast::Expr::Literal(ast::Literal {
                kind: ast::LiteralKind::Long {
                    spelling: (-9000 - index as i64).to_string(),
                    parsed_value: -9000 - index as i64,
                },
                span: expression.span(),
            });
        }
        ast::fold_expr(self, expression)
    }
}

fn flatten_grouping_groups<'s>(groups: &[&'s [ast::Expr]]) -> Vec<&'s ast::Expr> {
    groups.iter().flat_map(|group| group.iter()).collect()
}

fn unique_exprs_in_order<'s, I>(exprs: I) -> Result<Vec<&'s ast::Expr>, AnalyzeError>
where
    I: IntoIterator<Item = &'s ast::Expr>,
{
    let mut seen = std::collections::HashSet::new();
    let mut result = Vec::new();
    for expr in exprs {
        let key = expr_syntax_key(expr)?;
        if seen.insert(key) {
            result.push(expr);
        }
    }
    Ok(result)
}

fn rollup_grouping_sets<'s>(groups: &[&'s [ast::Expr]]) -> Vec<Vec<&'s ast::Expr>> {
    let mut grouping_sets = Vec::with_capacity(groups.len() + 1);
    for active_count in (0..=groups.len()).rev() {
        grouping_sets.push(
            groups
                .iter()
                .take(active_count)
                .flat_map(|group| group.iter())
                .collect(),
        );
    }
    grouping_sets
}

fn cube_grouping_sets<'s>(groups: &[&'s [ast::Expr]]) -> Vec<Vec<&'s ast::Expr>> {
    let group_count = groups.len();
    let total = 1usize.checked_shl(group_count as u32).unwrap_or(0);
    let mut grouping_sets = Vec::with_capacity(total);
    for mask in (0..total).rev() {
        grouping_sets.push(
            groups
                .iter()
                .enumerate()
                .filter(|(idx, _)| mask & (1usize << idx) != 0)
                .flat_map(|(_, group)| group.iter())
                .collect(),
        );
    }
    grouping_sets
}

fn is_bitmap_or_hll_type(sql_type: &novarocks_catalog_types::schema::SqlType) -> bool {
    matches!(
        sql_type,
        novarocks_catalog_types::schema::SqlType::Bitmap
            | novarocks_catalog_types::schema::SqlType::Hll
    )
}

fn sync_output_columns_from_projection(
    output_columns: &mut [OutputColumn],
    projection: &[ProjectItem],
) {
    for (output, item) in output_columns.iter_mut().zip(projection.iter()) {
        output.value_type = item.expr.value_type.clone();
    }
}

/// A computed-base dereference never acquires a SQL field name from its suffix.
fn natural_field_name(expr: &ast::Expr) -> Option<String> {
    let mut current = expr;
    let mut terminal = None;
    loop {
        match current {
            ast::Expr::Identifier(ident) => {
                return Some(terminal.unwrap_or(ident).value.clone());
            }
            ast::Expr::Dereference(node) => {
                let field = node.field.as_ref()?;
                terminal.get_or_insert(field);
                current = &node.base;
            }
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests;
