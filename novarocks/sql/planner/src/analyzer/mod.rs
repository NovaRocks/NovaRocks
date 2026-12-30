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

pub(crate) mod access_columns;

/// A view TypeId carries no value NULL promises. Reuse the original recursive
/// declaration author without changing the analyzed source or its domains.
pub(crate) fn view_value_type(
    value: &novarocks_scalar_types::FunctionValueType,
    control: &crate::compiler::SqlCompileControl,
) -> Result<novarocks_scalar_types::FunctionValueType, crate::compiler::SqlCompileError> {
    declaration_widening::widen_declaration(value, control)
}

pub(crate) mod constant_expression;

mod auto_grouping;
pub(crate) mod functions;
mod grouping_sets;
mod helpers;
mod json_path;
mod json_syntax;
pub(crate) mod json_table;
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
mod order_by;
#[allow(
    dead_code,
    reason = "The T4 typed-query contract flip wires this staged pre-analysis module."
)]
pub(crate) mod query_prepass;
mod recursive_cte;
pub(crate) mod references;
mod resolve_expr;
mod window_inputs;
pub(crate) use resolve_expr::{
    unsupported_call_facts, unsupported_control_expression_reason, unsupported_predicate_reason,
};
mod pivot;
mod policy;
mod resolve_from;
mod row_pattern;
mod sampling;
pub(crate) mod table_expansion;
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

use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::catalog::PlannerTableProvider;
use crate::column_id::ColumnId;

use crate::analysis::{
    AnalyzedOutputField as OutputColumn, AnalyzedProjectItem as ProjectItem, ExprKind, QueryBody,
    Relation, ResolvedQuery, ResolvedSelect, ResolvedSetOp, ResolvedValues, SetOpKind,
    SubqueryInfo, TypedExpr,
};

use auto_grouping::is_auto_group_by;
use grouping_sets::{GroupingKey, GroupingSpec};
use helpers::{expr_display_name, extract_limit, extract_offset, limit_keeps_ties};
use scope::AnalyzerScope;

#[cfg(test)]
#[cfg(test)]
pub(crate) fn display_expr_for_test(expr: &ast::Expr) -> String {
    helpers::expr_display_name(expr, crate::optimizer::test_optimizer_control()).unwrap()
}

/// Borrow the actual plain grouping keys in their authored element/column order.
/// None denotes grouping sets, a clause without any key, or unsupported syntax.
pub(crate) fn simple_group_by_expressions(
    group_by: &Option<ast::GroupBy>,
) -> Option<Vec<&ast::Expr>> {
    let Some(group_by) = group_by else {
        return Some(Vec::new());
    };
    let mut expressions = Vec::new();
    for element in &group_by.elements {
        let ast::GroupingElement::Simple(simple) = element else {
            return None;
        };
        expressions.extend(simple.columns.iter());
    }
    // `GROUP BY ()` still groups, unlike a query without the clause.
    (!expressions.is_empty()).then_some(expressions)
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

    pub(crate) fn take_access(&mut self) -> Vec<access_columns::AccessRecord> {
        self.2.access.take()
    }

    pub(crate) fn take_references(&mut self) -> references::StatementReferences {
        std::mem::take(&mut self.2.access.references)
    }
}

/// Analyze the defining query of a materialized view with its binding diagnostics.
/// Reads outside view bodies are recorded for `subject`.
pub(crate) fn analyze_mv_policies(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    subject: access_columns::CheckSubject,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<crate::compiler::SqlMvPolicyAnalysis, AnalyzeError> {
    let mut factory = crate::column_id::ColumnRefFactory::new();
    factory.access = Box::new(access_columns::AccessColumns::starting_as(subject));
    factory.access.mv_policy = Some(Default::default());
    let sequence = function_catalog
        .execution_seal()
        .cloned()
        .map(crate::compiler::relation_arguments::RelationArgumentPass::SchemaOnly);
    let (resolved, registry, mut factory) =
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
            QueryAnalysisPurpose::Ordinary,
            sequence.as_ref(),
            Default::default(),
        )?;
    let mut report = factory.access.take_mv_policy();
    report.references = std::mem::take(&mut factory.access.references);
    report.simple_scan = crate::planning::mv::expanded_simple_scan(&resolved, &registry)
        && !report.non_deterministic
        && report.bindings.is_empty()
        && report.views.is_empty()
        && !report.unversioned;
    Ok(report)
}

pub(crate) fn analyze_mv_definition(
    query: &ast::Query,
    catalog: &dyn PlannerTableProvider,
    current_database: &str,
    subject: access_columns::CheckSubject,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &crate::compiler::SqlCompileControl,
) -> Result<AdmittedMvDefinition, AnalyzeError> {
    let mut factory = crate::column_id::ColumnRefFactory::new();
    factory.access = Box::new(access_columns::AccessColumns::starting_as(subject));
    analyze_mv_definition_with_factory(
        query,
        catalog,
        current_database,
        factory,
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
    let sequence = function_catalog
        .execution_seal()
        .cloned()
        .map(crate::compiler::relation_arguments::RelationArgumentPass::SchemaOnly);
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
            sequence.as_ref(),
            views.clone(),
        )?;
    if let Some(name) = factory.access.physical_definition_column() {
        return Err(AnalyzeError::unsupported_expression_without_span(format!(
            "Materialized view definition cannot reference physical column '{name}'"
        )));
    }
    let dependencies = views.take_dependencies();
    Ok(AdmittedMvDefinition(query, registry, factory, dependencies))
}

/// A persistence decision follows access checks on the complete expansion.
pub(crate) fn validate_mv_view_origins(
    dependencies: &[crate::planning::catalog::SqlMvViewDependency],
) -> Result<(), AnalyzeError> {
    if let Some(view) = dependencies
        .iter()
        .find(|view| view.iceberg_version().is_none())
    {
        return Err(AnalyzeError::unsupported_expression_without_span(format!(
            "Materialized view definition cannot reference session view '{}'",
            view.identity().fqn()
        )));
    }
    Ok(())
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
    relation_arguments: Option<&crate::compiler::relation_arguments::RelationArgumentPass>,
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
        relation_arguments,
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
    let access = factory.access.take();
    let references = std::mem::take(&mut factory.access.references);
    Ok(description.into_description(resolved.output_columns, access, references))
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
    relation_arguments: Option<&crate::compiler::relation_arguments::RelationArgumentPass>,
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
    // A policy on a later UNION arm must not discard evidence from earlier arms.
    let mut factory = factory;
    factory.access.collect_reader_filters |= catalog.policy_bindings().is_some_and(|p| p.applied());
    let factory = std::rc::Rc::new(std::cell::RefCell::new(factory));
    let ctx = AnalyzerContext {
        grouping_scope: std::cell::RefCell::new(None),
        purpose,
        effects: if factory.borrow().access.mv_policy.is_some() {
            DefinitionEffects::policy()
        } else if purpose.is_mv_definition() {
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
        relation_arguments,
        control,
        sql_semantics: sql_semantics.clone(),
        factory: factory.clone(),
        view_stack,
        ctes: std::collections::HashMap::new(),
        pending_ctes: std::collections::HashSet::new(),
        next_subquery_id: std::cell::Cell::new(0),
        collected_subqueries: std::cell::RefCell::new(Vec::new()),
        cte_registry: std::cell::RefCell::new(crate::analysis::cte::CTERegistry::new()),
        enclosing: None,
    };
    let resolved = ctx.analyze_query(&query).map_err(|error| {
        // A generated column list on the INSERT projection names the source
        // by position. Keep a user's own relation aliases and their locations.
        if assignments.is_some_and(|sites| sites.insert_source)
            && error.kind() == crate::analyze_error::AnalyzeErrorKind::MismatchedColumnAliases
            && error.span() == Some(query.span)
        {
            return crate::analyze_error::AnalyzeError::type_mismatch(
                "INSERT source width does not match the target column list",
                query.span,
            );
        }
        error
    })?;
    let resolved = match assignments {
        Some(assignments) => {
            if assignments.insert_source
                || prepared_parameters
                    .is_some_and(crate::compiler::SqlPreparedParameters::is_description)
            {
                ctx.check_described_write_width(&resolved, assignments, query.span)?;
            }
            ctx.bind_write_source_query(resolved, assignments, &query)?
        }
        None => resolved,
    };
    ctx.check_control()?;
    ctx.effects.admit_definition()?;
    if let Some(report) = &mut factory.borrow_mut().access.mv_policy {
        report.non_deterministic = ctx.effects.non_deterministic();
    }
    let registry = ctx.cte_registry.into_inner();
    let col_factory = std::rc::Rc::try_unwrap(factory)
        .map(|cell| cell.into_inner())
        .unwrap_or_else(|rc| rc.borrow().clone());
    Ok((resolved, registry, col_factory))
}

// ---------------------------------------------------------------------------
// Analyzer context
// ---------------------------------------------------------------------------

/// Repeat numbers the grouping sets of a query in this column.
const GROUPING_SET_ORDINAL: &str = "__grouping_set";

/// Analysis state belongs to one SELECT, never to an enclosing query's children.
struct GroupingAnalysis {
    /// Identity only, never dereferenced; the scoped immutable AST outlives this state.
    select: *const ast::Select,
    keys: Vec<ast::Expr>,
    /// `GROUP BY AUTO` leaves `keys` empty until the SELECT list is analyzed.
    auto: bool,
    /// What an expression after `GROUP BY AUTO` can read: the derived keys and
    /// the columns of enclosing queries.
    auto_keys: std::cell::RefCell<Option<Vec<TypedExpr>>>,
    repeat: bool,
    /// The names of the distinct keys that grouping sets select from.
    key_names: std::cell::RefCell<Vec<String>>,
    enabled: std::cell::Cell<bool>,
    next_mask_index: std::cell::Cell<usize>,
    from_scope: std::cell::RefCell<Option<AnalyzerScope>>,
    resolved_keys: std::cell::RefCell<Option<Vec<TypedExpr>>>,
    grouped: std::cell::Cell<bool>,
    windows: std::cell::RefCell<std::collections::HashMap<String, resolve_expr::ResolvedWindow>>,
    calls: std::cell::RefCell<Vec<GroupingCall>>,
    /// The query has an ORDER BY that compares its keys with the SELECT items.
    sorted: bool,
    /// Aggregate inputs that hold a subquery are computed below the aggregation.
    projects_aggregate_inputs: std::cell::Cell<bool>,
    select_items: std::cell::RefCell<Option<order_by::SelectItems>>,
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
    relation_arguments: Option<&'a crate::compiler::relation_arguments::RelationArgumentPass>,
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
    /// The columns that every query block of this context can read from outside:
    /// the left side of the LATERAL that holds it, then that side's own outer
    /// columns.
    enclosing: Option<std::rc::Rc<scope::AnalyzerScope>>,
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
        sorted: bool,
        analyze: impl FnOnce(&Self) -> Result<T, AnalyzeError>,
    ) -> Result<T, AnalyzeError> {
        let state = select
            .map(|select| -> Result<_, AnalyzeError> {
                let repeat = GroupingSpec::from_clause(&select.group_by)?;
                let keys: Vec<_> = if let Some(spec) = &repeat {
                    spec.keys.iter().map(|key| key.syntax.clone()).collect()
                } else {
                    simple_group_by_expressions(&select.group_by)
                        .unwrap_or_default()
                        .into_iter()
                        .cloned()
                        .collect()
                };
                self.reject_windows(
                    select.selection.iter(),
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "WHERE clause cannot contain window functions",
                )?;
                self.reject_windows(
                    keys.iter(),
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "GROUP BY clause cannot contain window functions",
                )?;
                self.reject_windows(
                    select.having.iter(),
                    AnalyzeErrorKind::NestedWindow,
                    "HAVING clause cannot contain window functions",
                )?;
                Ok(std::rc::Rc::new(GroupingAnalysis {
                    select,
                    keys,
                    auto: is_auto_group_by(&select.group_by),
                    auto_keys: std::cell::RefCell::new(None),
                    repeat: repeat.is_some(),
                    key_names: std::cell::RefCell::default(),
                    enabled: std::cell::Cell::new(false),
                    next_mask_index: std::cell::Cell::new(0),
                    from_scope: std::cell::RefCell::new(None),
                    resolved_keys: std::cell::RefCell::new(None),
                    grouped: std::cell::Cell::new(false),
                    windows: std::cell::RefCell::default(),
                    calls: std::cell::RefCell::new(Vec::new()),
                    sorted,
                    projects_aggregate_inputs: std::cell::Cell::new(false),
                    select_items: std::cell::RefCell::new(None),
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
        if !state.enabled.get() || (state.keys.is_empty() && !state.auto) {
            return Err(AnalyzeError::invalid_argument(
                "GROUPING arguments must be grouping columns",
                input.span(),
            ));
        }
        let arguments = input.arguments();
        let mut typed_arguments = Vec::with_capacity(count);
        for argument in &arguments {
            self.check_control()?;
            typed_arguments.push(self.analyze_expr(argument, scope)?);
        }
        let public_type = if grouping && count <= 31 {
            DataType::Int32
        } else {
            DataType::Int64
        };
        // A repeated analysis reuses only the same original call occurrence,
        // including its arguments and source span.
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
                    if self.is_same_grouping_key(argument, key)? {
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
                if state.repeat {
                    let names = state.key_names.borrow();
                    call.columns.push(names.get(index).cloned().ok_or_else(|| {
                        AnalyzeError::internal("a grouping key has no name in its grouping sets")
                    })?);
                }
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

    fn grouping_display_name(&self, expression: &ast::Expr) -> Result<String, AnalyzeError> {
        let state = self.grouping_scope.borrow().clone();
        let Some(state) = state else {
            return expr_display_name(expression, self.control);
        };
        if !state.repeat {
            return expr_display_name(expression, self.control);
        }
        let calls = state.calls.borrow().clone();
        let mut display = GroupingDisplayFolder { calls: &calls };
        expr_display_name(
            &ast::Fold::fold_expr(&mut display, expression.clone()),
            self.control,
        )
    }

    fn absorb_semantic_scope(&self, child: &Self) {
        self.next_subquery_id.set(child.next_subquery_id.get());
        self.collected_subqueries
            .borrow_mut()
            .extend(child.collected_subqueries.borrow_mut().drain(..));
        *self.cte_registry.borrow_mut() = child.cte_registry.borrow().clone();
    }

    /// A context for a query block nested in this one. The caller absorbs what
    /// the block registers, unless it only inspects the result.
    fn nested_context(
        &self,
        enclosing: Option<std::rc::Rc<scope::AnalyzerScope>>,
    ) -> AnalyzerContext<'a> {
        AnalyzerContext {
            grouping_scope: std::cell::RefCell::new(None),
            purpose: self.purpose,
            effects: self.effects.clone(),
            control: self.control,
            constant_policy: self.constant_policy,
            materialized_values: self.materialized_values,
            statement_relation: self.statement_relation,
            prepared_parameters: self.prepared_parameters,
            relation_arguments: self.relation_arguments,
            catalog: self.catalog,
            current_database: self.current_database,
            function_catalog: self.function_catalog,
            sql_semantics: self.sql_semantics.clone(),
            factory: self.factory.clone(),
            view_stack: self.view_stack.clone(),
            ctes: self.ctes.clone(),
            pending_ctes: self.pending_ctes.clone(),
            next_subquery_id: std::cell::Cell::new(self.next_subquery_id.get()),
            collected_subqueries: std::cell::RefCell::new(Vec::new()),
            cte_registry: std::cell::RefCell::new(self.cte_registry.borrow().clone()),
            enclosing,
        }
    }

    /// Whether this column belongs to a relation outside the current LATERAL.
    fn is_enclosing_column(&self, column_id: crate::column_id::ColumnId) -> bool {
        self.enclosing
            .as_ref()
            .is_some_and(|scope| scope.contains_column_id(column_id))
    }

    /// The enclosing columns that `query` reads itself. Columns read through
    /// a WITH query are recorded where that query is referenced.
    fn enclosing_reads(&self, query: &ResolvedQuery) -> Vec<crate::column_id::ColumnId> {
        use crate::analysis::walk;
        let Some(enclosing) = &self.enclosing else {
            return Vec::new();
        };
        let mut reads = Vec::new();
        let walked =
            walk::try_for_each_query_expression::<std::convert::Infallible>(query, &mut |expr| {
                Ok(walk::walk_expression(expr, &mut |expr| {
                    if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                        && enclosing.contains_column_id(*column_id)
                    {
                        reads.push(*column_id);
                    }
                    walk::Visit::Continue
                }))
            });
        debug_assert!(matches!(walked, Ok(true)));
        reads
    }

    /// The names that a relation may read when it follows `siblings` in FROM.
    fn visible_to_relation(
        &self,
        siblings: Option<&scope::AnalyzerScope>,
    ) -> Option<scope::AnalyzerScope> {
        match (siblings, self.enclosing.as_deref()) {
            (None, None) => None,
            (Some(scope), None) | (None, Some(scope)) => Some(scope.clone()),
            (Some(siblings), Some(enclosing)) => {
                let mut scope = siblings.clone();
                scope.include_outer(enclosing);
                Some(scope)
            }
        }
    }

    /// Add the enclosing names to a query level. Its own names hide them, and
    /// star expansion keeps to its own fields.
    fn with_enclosing(&self, mut scope: scope::AnalyzerScope) -> scope::AnalyzerScope {
        if let Some(enclosing) = &self.enclosing {
            scope.bind_enclosing(enclosing);
        }
        scope
    }

    /// A column that a query block exposes under a new identity when the value
    /// comes from outside the block. A LEFT join can then clear one side only.
    fn projected_column_id(
        &self,
        column_id: crate::column_id::ColumnId,
        name: &str,
        value_type: &novarocks_scalar_types::FunctionValueType,
    ) -> Result<crate::column_id::ColumnId, AnalyzeError> {
        if !self.is_enclosing_column(column_id) {
            return Ok(column_id);
        }
        let id = self.alloc_column_id(None, name.to_string(), value_type.clone());
        self.factory
            .borrow_mut()
            .transfer_value_provenance(column_id, id)
            .map_err(AnalyzeError::internal)?;
        Ok(id)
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

        let mut child_ctx = self.nested_context(self.enclosing.clone());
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
            let reads_before = child_ctx.cte_registry.borrow().correlated_reads.len();
            let recursive = definition.is_some();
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
            let mut reads = child_ctx.enclosing_reads(&resolved_cte);
            let mut registry = child_ctx.cte_registry.borrow_mut();
            reads.extend(registry.correlated_reads.drain(reads_before..));
            let correlated = !reads.is_empty();
            if correlated && recursive {
                return Err(AnalyzeError::unsupported_query_shape(
                    "Recursive WITH query cannot read columns outside its LATERAL subquery",
                    cte.span,
                ));
            }
            let cte_id = if correlated {
                registry.register_correlated(name.clone(), resolved_cte, output_columns, reads)?
            } else {
                registry.register(name.clone(), resolved_cte, output_columns)?
            };
            drop(registry);

            child_ctx.ctes.insert(name, cte_id);
            // A correlated definition is planned where the query reads it.
            if !correlated {
                local_cte_ids.push(cte_id);
            }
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
        let result = ctx.analyze_query_body(&query.body, modifiers, local_cte_ids);
        if let Some(child_ctx) = maybe_child_ctx {
            self.absorb_semantic_scope(&child_ctx);
        }
        result
    }

    fn analyze_query_body(
        &self,
        set_expr: &ast::SetExpr,
        modifiers: &ast::QueryModifiers,
        local_cte_ids: Vec<crate::analysis::cte::CteId>,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let select = match set_expr {
            ast::SetExpr::Select(select) => Some(select.as_ref()),
            _ => None,
        };
        self.with_grouping_scope(select, modifiers.order_by.is_some(), |ctx| {
            // Analyze body (SELECT / SetOperation / VALUES)
            let (mut body, body_output) = ctx.analyze_set_expr(set_expr)?;

            // Analyze ORDER BY
            let mut order_by =
                ctx.analyze_order_by(modifiers.order_by.as_ref(), set_expr, &body_output, &body)?;
            if let QueryBody::Select(select) = &mut body {
                ctx.rewrite_order_aggregate_subqueries(select, &mut order_by)?;
                ctx.validate_grouping_calls(&select.group_by)?;
                ctx.append_grouping_calls(select);
            }

            // Extract LIMIT / OFFSET
            let limit = extract_limit(modifiers, ctx.prepared_parameters)?;
            let with_ties = limit_keeps_ties(modifiers)?;
            let offset = extract_offset(modifiers, ctx.prepared_parameters)?;

            // Build output columns from the body
            let output_columns = body_output;

            Ok(ResolvedQuery {
                body,
                order_by,
                limit,
                with_ties,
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
                    return self
                        .with_grouping_scope(Some(s), false, |ctx| ctx.analyze_set_expr(set_expr));
                }
                // Check if GROUP BY contains ROLLUP/CUBE/GROUPING SETS.
                if let Some(spec) = GroupingSpec::from_clause(&s.group_by)? {
                    return self.resolve_repeat_group_by(s, &spec);
                }
                let (sel, cols) = self.analyze_select(s)?;
                Ok((QueryBody::Select(sel), cols))
            }
            ast::SetExpr::Table(table) => {
                let (from, scope) = self.analyze_table_query(table)?;
                let mut projection = Vec::new();
                let mut columns = Vec::new();
                self.append_wildcard_projection(table.span, &scope, &mut projection, &mut columns)?;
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
            return Err(AnalyzeError::type_mismatch(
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
            if let Some(leaf) = value_type.value_type().non_comparable_leaf()
                && (operator != ast::SetOperator::Union || distinct)
            {
                return Err(AnalyzeError::type_mismatch(
                    format!("Set comparison cannot use a non-comparable {leaf} key"),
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
            with_ties: false,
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
                self.analyze_query_body(set_expr, modifiers, vec![])
            }
        }
    }

    fn analyze_values(
        &self,
        values: &ast::Values,
    ) -> Result<(ResolvedValues, Vec<OutputColumn>), AnalyzeError> {
        let scope = self.with_enclosing(self.new_scope());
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
        grouping: Option<&GroupingSpec<'_>>,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        // --- FROM clause ---
        let (from, scope) = if let Some(relation) = &select.from {
            let (relation, scope) = self.analyze_from(relation)?;
            (Some(relation), scope)
        } else {
            (None, self.new_scope())
        };
        let scope = self.with_enclosing(scope);

        // Finish FROM recursion before allocating the SELECT analysis frame.
        // Nested derived tables must not retain every outer projection,
        // grouping and subquery-rewrite temporary on the planning stack.
        self.analyze_select_after_from(select, from, scope, grouping)
    }

    /// Definitions use input columns, even if the only reference appears in
    /// ORDER BY where SELECT aliases are also visible. Only referenced
    /// windows can introduce implicit grouping.
    fn analyze_select_inputs(
        &self,
        select: &ast::Select,
        scope: &AnalyzerScope,
        has_group_by: bool,
    ) -> Result<bool, AnalyzeError> {
        let state = self.grouping_scope.borrow().clone().expect("SELECT scope");
        *state.from_scope.borrow_mut() = Some(scope.clone());
        state.enabled.set(true);
        self.analyze_window_definitions(&select.windows, scope)?;
        let grouped = has_group_by
            || self.select_has_aggregate_functions(&select.projection)
            || select
                .having
                .as_ref()
                .is_some_and(|expr| self.expr_contains_aggregate(expr));
        state.grouped.set(grouped);
        Ok(grouped)
    }

    #[inline(never)]
    fn analyze_select_after_from(
        &self,
        select: &ast::Select,
        from: Option<Relation>,
        mut scope: AnalyzerScope,
        grouping: Option<&GroupingSpec<'_>>,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        let (mut resolved_select, mut output_columns) =
            self.analyze_select_clauses(select, from, &scope, grouping)?;

        // --- Subquery rewriting ---
        // If the WHERE or HAVING clause contained subqueries (recorded as
        // SubqueryPlaceholder nodes), rewrite them into JOINs now.
        let has_subqueries = !self.collected_subqueries.borrow().is_empty();
        if has_subqueries {
            self.retain_select_items(&resolved_select.projection);
            self.rewrite_subqueries(&mut resolved_select, &mut scope)?;
            self.check_auto_grouped_subqueries(&resolved_select, select.span)?;
            sync_output_columns_from_projection(&mut output_columns, &resolved_select.projection);
        }
        Ok((resolved_select, output_columns))
    }

    /// Bind the clauses of a SELECT over its FROM relation. The subqueries that
    /// they contain stay in `collected_subqueries`.
    #[inline(never)]
    fn analyze_select_clauses(
        &self,
        select: &ast::Select,
        from: Option<Relation>,
        scope: &AnalyzerScope,
        grouping: Option<&GroupingSpec<'_>>,
    ) -> Result<(ResolvedSelect, Vec<OutputColumn>), AnalyzeError> {
        // --- WHERE clause ---
        let filter = match &select.selection {
            Some(expr) => Some(self.require_boolean_predicate(
                self.analyze_expr(expr, scope)?,
                "WHERE clause",
                expr.span(),
            )?),
            None => None,
        };

        if let Some(predicate) = &filter {
            self.factory
                .borrow_mut()
                .access
                .record_reader_filter(predicate);
        }
        let auto = is_auto_group_by(&select.group_by);
        let group_by_keys = match grouping {
            Some(spec) => spec.keys.clone(),
            None if auto => Vec::new(),
            None => simple_group_by_expressions(&select.group_by)
                .ok_or_else(|| {
                    AnalyzeError::internal("grouping sets must be expanded with their SELECT")
                })?
                .into_iter()
                .map(|syntax| GroupingKey {
                    syntax,
                    column_only: false,
                })
                .collect(),
        };
        let has_aggregation =
            self.analyze_select_inputs(select, scope, select.group_by.is_some())?;
        // --- SELECT list (before GROUP BY so ordinals and AUTO can reuse its items) ---
        let (projection, output_columns, output_spans) = self
            .analyze_spanned_projection(&select.projection, |items| {
                self.analyze_projection(items, scope)
            })?;

        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            state.enabled.set(false);
        }
        // --- GROUP BY ---
        if let Some(spec) = grouping {
            spec.check_count()?;
        }
        let mut group_by = Vec::with_capacity(group_by_keys.len());
        // Repeated ordinals name one key. Grouping sets bind every occurrence
        // and find the repeated keys themselves.
        let mut seen_ordinals = std::collections::HashSet::new();
        for GroupingKey {
            syntax: gb_expr,
            column_only,
        } in group_by_keys
        {
            if column_only {
                let typed = self.analyze_expr(gb_expr, scope)?;
                self.check_grouping_column(gb_expr, &typed)?;
                group_by.push(typed);
                continue;
            }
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
                if grouping.is_none() && !seen_ordinals.insert(pos) {
                    continue;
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
                self.reject_windows(
                    std::iter::once(select_expr),
                    AnalyzeErrorKind::ExpressionNotScalar,
                    "GROUP BY clause cannot contain window functions",
                )?;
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
            let typed = self.analyze_expr(gb_expr, scope)?;
            if contains_subquery_placeholder(&typed) {
                return Err(AnalyzeError::unsupported_query_shape(
                    "subquery is not supported in GROUP BY",
                    gb_expr.span(),
                ));
            }
            group_by.push(typed);
        }
        if auto {
            group_by = self.derive_auto_group_keys(&projection, &output_spans, None)?;
        }

        for (ordinal, gb) in group_by.iter().enumerate() {
            if let Some(error) = group_key_type_error(ordinal, &gb.value_type, select.span) {
                return Err(error);
            }
        }
        let grouping_sets = match grouping {
            Some(spec) => {
                let expanded = self.expand_grouping_sets(spec, std::mem::take(&mut group_by))?;
                group_by = expanded.keys.clone();
                if let Some(state) = self.grouping_scope.borrow().as_ref() {
                    *state.key_names.borrow_mut() = expanded.names.clone();
                }
                Some(expanded)
            }
            None => None,
        };

        if has_aggregation {
            self.check_grouped_window_definitions(&select.windows, &group_by)?;
            for item in &projection {
                self.check_grouped_window_inputs(&item.expr, &group_by, select.span, false)?;
            }
        }

        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            state.enabled.set(true);
        }
        // --- HAVING ---
        let having = match &select.having {
            Some(expr) => Some(self.require_boolean_predicate(
                self.analyze_expr(expr, scope)?,
                "HAVING clause",
                expr.span(),
            )?),
            None => None,
        };
        if let (Some(having), Some(syntax)) = (&having, &select.having) {
            self.check_auto_grouped(having, syntax.span())?;
        }

        // --- DISTINCT ---
        self.validate_grouping_calls(&group_by)?;

        let distinct = select.distinct;
        if distinct {
            for (ordinal, item) in projection.iter().enumerate() {
                let ty = &item.expr.value_type;
                if let Some(leaf) = ty.value_type().non_comparable_leaf() {
                    return Err(AnalyzeError::type_mismatch(
                        format!("SELECT DISTINCT cannot use a non-comparable {leaf} key"),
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

        let resolved_select = ResolvedSelect {
            from,
            filter,
            group_by,
            having,
            projection,
            has_aggregation,
            distinct,
            repeat: grouping_sets.map(grouping_sets::GroupingSets::into_repeat),
            apply_specs: (Vec::new()).into(),
            predicate_apply_specs: (Vec::new()).into(),
        };

        Ok((resolved_select, output_columns))
    }

    /// Analyze a SELECT with grouping sets once. Its GROUP BY holds the distinct
    /// keys of all sets, followed by the columns that Repeat adds to each row.
    fn resolve_repeat_group_by(
        &self,
        select: &ast::Select,
        spec: &GroupingSpec<'_>,
    ) -> Result<(QueryBody, Vec<OutputColumn>), AnalyzeError> {
        let (mut sel, mut cols) = self.analyze_select_in_semantic_scope(select, Some(spec))?;
        self.finish_grouping_sets(&mut sel, &mut cols)?;
        Ok((QueryBody::Select(sel), cols))
    }

    /// Add the keys that only Repeat computes, and let the written keys be NULL
    /// where a set leaves them out.
    fn finish_grouping_sets(
        &self,
        sel: &mut ResolvedSelect,
        cols: &mut [OutputColumn],
    ) -> Result<(), AnalyzeError> {
        let mut repeat = sel
            .repeat
            .take()
            .ok_or_else(|| AnalyzeError::internal("grouping sets were not expanded"))?;
        let state = self
            .grouping_scope
            .borrow()
            .clone()
            .expect("SELECT grouping scope installed");
        let calls = state.calls.borrow().clone();
        repeat.grouping_fn_args = calls
            .iter()
            .map(|call| (call.name.clone(), call.columns.clone()))
            .collect();
        repeat.grouping_fn_ids = calls
            .iter()
            .map(|call| (call.name.clone(), call.column_id.expect("Repeat call mask")))
            .collect();
        // Two sets can hold the same keys, or differ only in keys whose value
        // is NULL anyway. The ordinal keeps their groups apart.
        let ordinal = self.alloc_column_id(
            None,
            GROUPING_SET_ORDINAL.to_string(),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );
        repeat
            .grouping_fn_args
            .push((GROUPING_SET_ORDINAL.to_string(), Vec::new()));
        repeat
            .grouping_fn_ids
            .push((GROUPING_SET_ORDINAL.to_string(), ordinal));
        for (name, column_id) in &repeat.grouping_fn_ids {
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
        let nulled_keys: std::collections::HashSet<crate::column_id::ColumnId> = repeat
            .all_rollup_columns
            .iter()
            .zip(&sel.group_by)
            .filter(|(name, _)| {
                repeat
                    .repeat_column_ref_list
                    .iter()
                    .any(|set| !set.contains(name))
            })
            .filter_map(|(_, key)| match &key.kind {
                ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
                _ => None,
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
            for column in cols {
                if nulled_outputs.contains(&column.column_id) {
                    column.value_type = column
                        .value_type
                        .with_nullable(true)
                        .expect("validated root NULL contract");
                }
            }
        }

        sel.repeat = Some(repeat);
        Ok(())
    }

    /// The aggregates of the current SELECT read their inputs from a projection
    /// that `pivot` places below them, where any scalar subquery form works.
    fn project_aggregate_inputs(&self) {
        if let Some(state) = self.grouping_scope.borrow().as_ref() {
            state.projects_aggregate_inputs.set(true);
        }
    }

    fn projects_aggregate_inputs(&self) -> bool {
        self.grouping_scope
            .borrow()
            .as_ref()
            .is_some_and(|state| state.projects_aggregate_inputs.get())
    }

    fn keeps_described_projection_origin(&self, expression: &ast::Expr) -> bool {
        self.factory.borrow().prepared_description.is_none()
            || matches!(
                expression,
                ast::Expr::Identifier(_) | ast::Expr::Dereference(_)
            )
    }

    /// Analyze the SELECT projection list.
    fn analyze_projection(
        &self,
        items: &[ast::SelectItem],
        scope: &AnalyzerScope,
    ) -> Result<(Vec<ProjectItem>, Vec<OutputColumn>), AnalyzeError> {
        let mut projection: Vec<ProjectItem> = Vec::new();
        let mut output_columns = Vec::new();
        for item in items {
            self.check_control()?;
            match item {
                ast::SelectItem::SingleColumn(column) => {
                    let expr = &column.expression;
                    if let Some(alias) = &column.alias {
                        let typed = self.analyze_expr(expr, scope)?;
                        let name = alias.value.clone();
                        let projection_origin = self.keeps_described_projection_origin(expr);
                        let column_id = match &typed.kind {
                            ExprKind::ColumnRef { column_id, .. }
                                if projection_origin
                                    && !matches!(expr, ast::Expr::Cast(_))
                                    && !is_grouping_call(expr) =>
                            {
                                self.projected_column_id(*column_id, &name, &typed.value_type)?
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
                            let logical = self.logical_output_type(Some(expr), &typed, scope)?;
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
                        projection.push(ProjectItem {
                            expr: typed,
                            output_name: name,
                            output_column_id: column_id,
                        });
                    } else {
                        let typed = self.analyze_expr(expr, scope)?;
                        let projection_origin = self.keeps_described_projection_origin(expr);
                        let (name, column_id) = match &typed.kind {
                            ExprKind::ColumnRef {
                                column_id, column, ..
                            } if projection_origin
                                && !matches!(expr, ast::Expr::Cast(_))
                                && !is_grouping_call(expr) =>
                            {
                                let id = self.projected_column_id(
                                    *column_id,
                                    column,
                                    &typed.value_type,
                                )?;
                                (column.clone(), id)
                            }
                            _ => {
                                let n = self.grouping_display_name(expr)?;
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
                            let logical = self.logical_output_type(Some(expr), &typed, scope)?;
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
                            columns.span,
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
                    let scope =
                        match self.enclosing.as_deref() {
                            Some(enclosing)
                                if [&qualifier_str, &fallback_qualifier].into_iter().all(
                                    |name| scope.iter_qualified_columns(name).next().is_none(),
                                ) =>
                            {
                                enclosing
                            }
                            _ => scope,
                        };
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
                        self.factory
                            .borrow_mut()
                            .access
                            .reference(*col_id, columns.span);
                        let typed = TypedExpr {
                            kind: ExprKind::ColumnRef {
                                column_id: *col_id,
                                qualifier: qualifier.clone(),
                                column: col_name.clone(),
                            },
                            value_type: value_type.clone(),
                        };
                        let output_id = self.projected_column_id(*col_id, col_name, value_type)?;
                        output_columns.push(OutputColumn {
                            aliased: false,
                            field_name: field_name.clone(),
                            column_id: output_id,
                            name: col_name.clone(),
                            value_type: value_type.clone(),

                            is_internal: false,
                        });
                        projection.push(ProjectItem {
                            expr: typed,
                            output_name: col_name.clone(),
                            output_column_id: output_id,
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
        span: novarocks_sql_parser::Span,
        scope: &AnalyzerScope,
        projection: &mut Vec<ProjectItem>,
        output_columns: &mut Vec<OutputColumn>,
    ) -> Result<(), AnalyzeError> {
        for (qualifier, col_name, col_id, value_type, field_name) in scope.iter_columns() {
            self.check_control()?;
            self.factory.borrow_mut().access.reference(*col_id, span);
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
                value_type: typed.value_type.clone(),

                is_internal: false,
            });
            projection.push(ProjectItem {
                expr: typed,
                output_name: col_name.clone(),
                output_column_id: *col_id,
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
                        self.factory
                            .borrow_mut()
                            .access
                            .reference(*col_id, columns.span);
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

    /// The names that an already resolved relation gives to its query.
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
            Relation::Sampled(sampled) => self.collect_relation_scope(&sampled.input, scope),
            Relation::RowPattern(pattern) => self.collect_relation_scope(&pattern.input, scope),
            Relation::Join(join_rel) => {
                let mut left = self.new_scope();
                self.collect_relation_scope(&join_rel.left, &mut left)?;
                let mut right = self.new_scope();
                self.collect_relation_scope(&join_rel.right, &mut right)?;
                scope.merge(&AnalyzerScope::join(
                    left,
                    right,
                    join_rel.join_type,
                    &join_rel.using,
                ));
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
                for col in &unnest.output_columns {
                    scope.add_field(unnest.alias.as_deref(), col);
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
}

#[recursive::recursive]
/// Why a value cannot be a grouping key, counting keys from zero.
fn group_key_type_error(
    ordinal: usize,
    value_type: &novarocks_scalar_types::FunctionValueType,
    span: novarocks_sql_parser::Span,
) -> Option<AnalyzeError> {
    if let Some(leaf) = value_type.value_type().non_comparable_leaf() {
        return Some(AnalyzeError::type_mismatch(
            format!("GROUP BY cannot use a non-comparable {leaf} key"),
            span,
        ));
    }
    (value_type.value_type().contains_json_leaf()
        && value_type.logical_type() != novarocks_scalar_types::ValueLogicalType::Json)
        .then(|| {
            AnalyzeError::unsupported_query_shape(
                format!("GROUP BY key {} contains a nested JSON value", ordinal + 1),
                span,
            )
        })
}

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

fn is_grouping_call(expression: &ast::Expr) -> bool {
    matches!(expression, ast::Expr::GroupingOperation(_))
        || matches!(expression, ast::Expr::FunctionCall(function)
        if function.name.parts.len() == 1
        && function.name.parts[0].value.eq_ignore_ascii_case("grouping"))
}

/// Comparing two typed expressions can only fail for the statement's own reasons.
fn semantic_comparison_error(error: crate::compiler::SqlCompileError) -> AnalyzeError {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::CompileControlError;
    match error {
        SqlCompileError::Cancelled => AnalyzeError::control(CompileControlError::Cancelled),
        SqlCompileError::DeadlineExceeded => {
            AnalyzeError::control(CompileControlError::DeadlineExceeded)
        }
        SqlCompileError::ResourceExhausted => {
            AnalyzeError::control(CompileControlError::ResourceExhausted)
        }
        SqlCompileError::Analyze(error) => error,
        SqlCompileError::CompilationSource(source) => AnalyzeError::shared_domain_source(source),
        other => AnalyzeError::internal(other.to_string()),
    }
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

fn project_query(from: Relation, output_columns: Vec<OutputColumn>) -> ResolvedQuery {
    let projection = output_columns
        .iter()
        .map(|field| ProjectItem {
            expr: field.column_ref(),
            output_name: field.name.clone(),
            output_column_id: field.column_id,
        })
        .collect();
    ResolvedQuery {
        body: QueryBody::Select(ResolvedSelect {
            from: Some(from),
            filter: None,
            group_by: vec![],
            having: None,
            projection,
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: Vec::new().into(),
            predicate_apply_specs: Vec::new().into(),
        }),
        order_by: vec![],
        limit: None,
        with_ties: false,
        offset: None,
        output_columns,
        local_cte_ids: vec![],
    }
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
