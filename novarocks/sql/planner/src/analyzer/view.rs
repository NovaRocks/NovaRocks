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

//! Stored-view analysis in its own saved context and declaration boundary.

use super::{AnalyzerContext, definition_effects::DefinitionEffects, scope::AnalyzerScope};
use crate::analysis::{
    AnalyzedOutputField, AnalyzedProjectItem, ExprKind, QueryBody, Relation, ResolvedQuery,
    ResolvedSelect, TypedExpr,
};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use crate::catalog::{
    PlannerTableProvider, QuotedMetadataTable, ResolvedAnalyzerTable, SqlMvViewDependency,
    SqlViewDefinition,
};
use crate::planner::table::{
    ScanSource, SqlMetadataTableKind as MetadataTableKind, SqlScanKind, SqlTableVersionSelector,
};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, ValueKind as K, ValueTypeRef};
use novarocks_sql_parser::{Span, ast};
use std::cell::Cell;

#[derive(Clone, Default)]
pub(super) struct ViewAnalysisStack(std::rc::Rc<std::cell::RefCell<ActiveViews>>);

#[derive(Default)]
struct ActiveViews {
    stack: Vec<(
        novarocks_catalog_types::naming::TableIdentity,
        std::sync::Arc<str>,
    )>,
    dependencies: Option<Vec<SqlMvViewDependency>>,
}

impl ViewAnalysisStack {
    pub(super) fn recording() -> Self {
        Self(std::rc::Rc::new(std::cell::RefCell::new(ActiveViews {
            stack: Vec::new(),
            dependencies: Some(Vec::new()),
        })))
    }

    pub(super) fn take_dependencies(&self) -> Vec<SqlMvViewDependency> {
        self.0.borrow_mut().dependencies.take().unwrap_or_default()
    }

    fn contains(&self, view: &SqlViewDefinition) -> bool {
        self.0
            .borrow()
            .stack
            .iter()
            .any(|(identity, version)| identity == &view.identity && version == &view.version)
    }

    fn push(&self, view: &SqlViewDefinition, span: Span) -> Result<(), AnalyzeError> {
        let mut active = self.0.borrow_mut();
        let depth = active.stack.len() + 1;
        if let Some(dependencies) = &mut active.dependencies {
            let depth = u32::try_from(depth).map_err(|_| {
                AnalyzeError::internal("View dependency depth is not representable")
            })?;
            let dependency = SqlMvViewDependency::try_from_definition(view, depth)
                .map_err(|message| AnalyzeError::unsupported_expression(message, span))?;
            dependencies.push(dependency);
        }
        active
            .stack
            .push((view.identity.clone(), view.version.clone()));
        Ok(())
    }

    fn pop(&self) {
        self.0.borrow_mut().stack.pop();
    }
}

impl AnalyzerContext<'_> {
    pub(super) fn analyze_view_relation(
        &self,
        view: &SqlViewDefinition,
        alias: Option<super::resolve_from::RelationAlias<'_>>,
        relation_name: &str,
        span: Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.check_control()?;
        view.validate().map_err(AnalyzeError::internal)?;
        if self.catalog.view_definition_target() == Some(&view.identity)
            || self.view_stack.contains(view)
        {
            return Err(AnalyzeError::view_is_recursive(
                format!("View '{}' is recursive", view.identity.fqn()),
                span,
            ));
        }
        let query = novarocks_sql_parser::parser::parse_query(&view.raw_sql).map_err(|error| {
            AnalyzeError::stored_definition_parse_failure(
                crate::analyze_error::StoredDefinition::view(view.identity.fqn()),
                view.raw_sql.clone(),
                error,
                Some(span),
            )
        })?;
        crate::sql_mode::validate_persisted_query_semantics_typed(&query, &self.sql_semantics)
            .map_err(|error| stored_body_error(view, error, span))?;
        let query = super::query_prepass::preanalyze(query)
            .map_err(|error| stored_body_error(view, error, span))?;
        let catalog = SavedViewCatalog {
            factory: &self.factory,
            inner: self.catalog.policy_catalog().unwrap_or(self.catalog),
            catalog: &view.default_catalog,
            identity: &view.identity,
        };
        self.view_stack.push(view, span)?;
        self.factory.borrow_mut().access.enter_view(
            view,
            span,
            self.catalog,
            &self.sql_semantics,
        )?;
        let result = self.analyze_isolated_view_body(
            &query,
            &catalog,
            &view.default_database,
            self.effects.in_view(view.raw_sql.clone(), span),
        );
        self.view_stack.pop();
        let mut resolved = result.map_err(|error| stored_body_error(view, error, span))?;
        let source = resolved
            .output_columns
            .iter()
            .filter(|field| !field.is_internal)
            .collect::<Vec<_>>();
        if source.len() != view.columns.len() {
            return Err(AnalyzeError::view_is_stale(
                format!("View '{}' output width changed", view.identity.fqn()),
                span,
            ));
        }
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let mut passthrough_columns = Vec::with_capacity(source.len());
        for (ordinal, (field, declared)) in source.iter().zip(view.columns.iter()).enumerate() {
            work.step().map_err(AnalyzeError::control)?;
            let passthrough = field
                .value_type
                .same_semantics_ignoring_nullability_observed::<novarocks_functions::FunctionBindingError>(
                    &declared.value_type,
                    || {
                        work.step()
                            .map_err(novarocks_functions::FunctionBindingError::from)
                    },
                )
                .map_err(AnalyzeError::function_binding)?;
            passthrough_columns.push(passthrough);
            let fits = passthrough
                || field
                    .value_type
                    .fits_value_type_observed::<novarocks_functions::FunctionBindingError>(
                        &declared.value_type,
                        || {
                            work.step()
                                .map_err(novarocks_functions::FunctionBindingError::from)
                        },
                    )
                    .map_err(AnalyzeError::function_binding)?;
            if !same_public_name(field.field_name.as_deref(), &declared.name, &mut work)?
                || (!fits
                    && !novarocks_scalar_types::trino_can_store_assign(
                        field.value_type.value_type(),
                        declared.value_type.value_type(),
                        &mut work,
                    )
                    .map_err(AnalyzeError::control)?)
            {
                return Err(AnalyzeError::view_is_stale(
                    format!(
                        "View '{}' declaration changed at column {}",
                        view.identity.fqn(),
                        ordinal + 1
                    ),
                    span,
                ));
            }
        }
        work.finish().map_err(AnalyzeError::control)?;
        // Different public view names can project the same input symbol.
        // Give repeated outputs their own identity so selecting one name
        // never authorizes (or implicitly selects) its sibling.
        let mut exposed = std::collections::HashSet::new();
        let passthrough = passthrough_columns.iter().all(|passthrough| *passthrough)
            && source.iter().all(|field| exposed.insert(field.column_id));
        if passthrough {
            for (field, declared) in resolved
                .output_columns
                .iter_mut()
                .filter(|field| !field.is_internal)
                .zip(view.columns.iter())
            {
                field.field_name = Some(declared.name.to_string());
            }
        } else {
            exposed.clear();
            let inner_alias = "__stored_view_body".to_string();
            let input_columns = resolved.output_columns.clone();
            let mut projection = Vec::with_capacity(view.columns.len());
            let mut output_columns = Vec::with_capacity(view.columns.len());
            for ((field, declared), passthrough) in source
                .iter()
                .zip(view.columns.iter())
                .zip(passthrough_columns)
            {
                self.check_control()?;
                let expression = TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: field.column_id,
                        qualifier: Some(inner_alias.clone()),
                        column: field.name.clone(),
                    },
                    value_type: field.value_type.clone(),
                };
                // A view TypeId does not rewrite an existing runtime binding's
                // NULL facts or physical layout. Only a logical conversion
                // may introduce a cast and a new value occurrence.
                let target = if passthrough {
                    field.value_type.clone()
                } else {
                    declared.value_type.clone()
                };
                if !passthrough {
                    // Existing Struct CAST may select by name. An assignment
                    // needing a different ordinal mapping has no such authority.
                    let mut cast_work =
                        CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
                            .map_err(AnalyzeError::control)?;
                    let reorders = name_reordering_cast(
                        field.value_type.value_type(),
                        target.value_type(),
                        &mut cast_work,
                    )?;
                    cast_work.finish().map_err(AnalyzeError::control)?;
                    if reorders {
                        return Err(unsupported_assignment(
                            "Stored-view ROW assignment requires an ordinal conversion not implemented by the current CAST author",
                            span,
                        ));
                    }
                }
                let expression = if passthrough {
                    expression
                } else {
                    self.cast_with_trino_mode(
                        expression,
                        target,
                        novarocks_scalar_types::TrinoCastMode::StoreAssignment,
                        span,
                    )?
                };
                let value_type = expression.value_type.clone();
                let id = if passthrough && exposed.insert(field.column_id) {
                    field.column_id
                } else if passthrough {
                    let id = self.alloc_column_id(None, field.name.clone(), value_type.clone());
                    self.factory
                        .borrow_mut()
                        .transfer_value_provenance(field.column_id, id)
                        .map_err(AnalyzeError::internal)?;
                    id
                } else {
                    let id = self.alloc_column_id(None, field.name.clone(), value_type.clone());
                    let logical = self.logical_output_type(None, &expression, &self.new_scope())?;
                    self.factory.borrow_mut().set_logical_type(id, logical);
                    id
                };
                projection.push(AnalyzedProjectItem {
                    expr: expression,
                    output_name: field.name.clone(),
                    output_column_id: id,
                });
                output_columns.push(AnalyzedOutputField {
                    aliased: false,
                    column_id: id,
                    name: field.name.clone(),
                    field_name: Some(declared.name.to_string()),
                    value_type,
                    is_internal: false,
                });
            }
            resolved = ResolvedQuery {
                body: QueryBody::Select(ResolvedSelect {
                    from: Some(Relation::Subquery {
                        query: novarocks_sql_parser::ast::AstBox::new(resolved),
                        alias: inner_alias,
                        output_columns: input_columns,
                    }),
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
                order_by: Vec::new(),
                redundant_order_by: false,
                limit: None,
                with_ties: false,
                offset: None,
                output_columns,
                local_cte_ids: Vec::new(),
            };
        }
        self.expose_view_relation(resolved, &view.identity, alias, relation_name, span)
    }

    pub(super) fn analyze_derived_metadata_view(
        &self,
        source: &ResolvedAnalyzerTable,
        view_name: &str,
        alias: Option<super::resolve_from::RelationAlias<'_>>,
        relation_name: &str,
        span: Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        self.check_control()?;
        let view = source
            .derived_view
            .as_deref()
            .filter(|view| view.identity.table == view_name)
            .ok_or_else(|| AnalyzeError::internal("metadata binding lacks its derived view"))?;
        let ScanSource::Sql(scan) = &source.planner.source;
        let identity = &source.catalog.identity;
        if scan.binding != view.binding
            || scan.kind
                != (SqlScanKind::Metadata {
                    kind: MetadataTableKind::Files,
                    version: SqlTableVersionSelector::Current,
                })
            || scan.table.catalog != identity.catalog
            || scan.table.namespace != identity.namespace
            || scan.table.table != identity.table
            || view.identity.catalog != identity.catalog
            || view.identity.namespace != identity.namespace
        {
            return Err(AnalyzeError::internal(
                "metadata view dependency differs from its source binding",
            ));
        }

        let query = novarocks_sql_parser::parser::parse_query(&view.raw_sql).map_err(|error| {
            AnalyzeError::internal(format!("connector derived view has invalid SQL: {error}"))
        })?;
        crate::sql_mode::validate_persisted_query_semantics_typed(&query, &self.sql_semantics)
            .map_err(derived_view_error)?;
        let query = super::query_prepass::preanalyze(query).map_err(derived_view_error)?;
        let catalog = DerivedViewCatalog {
            inner: self.catalog,
            dependency: source,
            quoted_files: format!("{}$files", identity.table),
            used: Cell::new(false),
        };
        self.factory
            .borrow_mut()
            .access
            .enter_derived_view(&view.identity, span, self.catalog)?;
        let resolved = self
            .analyze_isolated_view_body(
                &query,
                &catalog,
                &identity.namespace,
                self.effects.in_view(view.raw_sql.clone(), span),
            )
            .map_err(|error| {
                if error.kind() == AnalyzeErrorKind::MvDefinitionEffect {
                    error.at_view_reference(view.raw_sql.clone(), span)
                } else {
                    derived_view_error(error)
                }
            })?;
        if !catalog.used.get() {
            return Err(AnalyzeError::internal(
                "connector derived view omitted its source binding",
            ));
        }
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        if resolved.output_columns.len() != view.columns.len() {
            return Err(AnalyzeError::internal(
                "connector derived view output width differs from its declaration",
            ));
        }
        for (ordinal, (actual, expected)) in resolved
            .output_columns
            .iter()
            .zip(view.columns.iter())
            .enumerate()
        {
            work.step().map_err(AnalyzeError::control)?;
            let equal = actual
                .value_type
                .exactly_equals_observed::<novarocks_functions::FunctionBindingError>(
                    &expected.value_type,
                    || {
                        work.step()
                            .map_err(novarocks_functions::FunctionBindingError::from)
                    },
                )
                .map_err(AnalyzeError::function_binding)
                .map_err(derived_view_error)?;
            if actual.is_internal
                || actual.field_name.as_deref() != Some(expected.name.as_ref())
                || !equal
            {
                return Err(AnalyzeError::internal(format!(
                    "connector derived view differs from its declaration at column {}",
                    ordinal + 1,
                )));
            }
        }
        work.finish().map_err(AnalyzeError::control)?;
        self.expose_view_relation(resolved, &view.identity, alias, relation_name, span)
    }

    fn analyze_isolated_view_body(
        &self,
        query: &ast::Query,
        catalog: &dyn PlannerTableProvider,
        database: &str,
        effects: DefinitionEffects,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let child = AnalyzerContext {
            purpose: self.purpose,
            effects,
            grouping_scope: std::cell::RefCell::new(None),
            control: self.control,
            constant_policy: self.constant_policy,
            materialized_values: None,
            statement_relation: None,
            prepared_parameters: None,
            relation_arguments: self.relation_arguments,
            catalog,
            current_database: database,
            function_catalog: self.function_catalog,
            sql_semantics: self.sql_semantics.clone(),
            factory: self.factory.clone(),
            view_stack: self.view_stack.clone(),
            ctes: Default::default(),
            pending_ctes: Default::default(),
            next_subquery_id: Cell::new(self.next_subquery_id.get()),
            collected_subqueries: Default::default(),
            cte_registry: std::cell::RefCell::new(self.cte_registry.borrow().clone()),
            enclosing: None,
        };
        // A view keeps the order of its own definition root.
        let result = child.analyze_query_layer(query, super::QueryLayer::ResultRoot);
        // CTE identities and counters remain globally unique. Caller CTE
        // visibility and correlation are absent from this body.
        self.absorb_semantic_scope(&child);
        result
    }

    fn expose_view_relation(
        &self,
        resolved: ResolvedQuery,
        identity: &TableIdentity,
        alias: Option<super::resolve_from::RelationAlias<'_>>,
        relation_name: &str,
        span: Span,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let qualifier = alias
            .map_or(relation_name, |alias| alias.name.value.as_str())
            .to_string();
        let fields = resolved.output_columns.clone();
        let occurrence = self
            .factory
            .borrow_mut()
            .access
            .expose_view(fields.iter().map(|field| {
                (
                    field.column_id,
                    field.field_name.as_deref().unwrap_or(&field.name),
                )
            }));
        if self.factory.borrow().prepared_description.is_some() {
            let ids: Vec<_> = fields.iter().map(|field| field.column_id).collect();
            self.describe_table_origin(&ids, identity);
        }
        let mut scope = self.new_scope();
        for field in &fields {
            scope.add_field(Some(&qualifier), field);
        }
        let (relation, mut scope) = self.protect_relation(
            Relation::Subquery {
                query: novarocks_sql_parser::ast::AstBox::new(resolved),
                alias: qualifier.clone(),
                output_columns: fields,
            },
            scope,
            occurrence,
            span,
            &qualifier,
        )?;
        if let Some(alias) = alias {
            scope.apply_column_aliases(alias.columns, alias.span)?;
        }
        Ok((relation, scope))
    }
}

fn derived_view_error(error: AnalyzeError) -> AnalyzeError {
    if error.is_policy_error()
        || error.control_error().is_some()
        || error.source_failure().is_some()
    {
        return error;
    }
    AnalyzeError::internal(format!(
        "connector derived view failed analysis: {}",
        error.message()
    ))
}

/// A generated body can consume only its original, fully qualified dependency.
struct DerivedViewCatalog<'a> {
    inner: &'a dyn PlannerTableProvider,
    dependency: &'a ResolvedAnalyzerTable,
    quoted_files: String,
    used: Cell<bool>,
}

impl PlannerTableProvider for DerivedViewCatalog<'_> {
    fn policy_bindings(&self) -> Option<&crate::compiler::PolicyBindings> {
        self.inner.policy_bindings()
    }
    fn policy_catalog(&self) -> Option<&dyn PlannerTableProvider> {
        Some(self.inner.policy_catalog().unwrap_or(self.inner))
    }

    fn view_owner(&self, owner: &str) -> Option<&novarocks_access_control::AccessSubject> {
        self.inner.view_owner(owner)
    }

    fn resolve_table_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        Err("connector derived view referenced an undeclared relation".into())
    }

    fn resolve_quoted_iceberg_metadata(
        &self,
        name: &ast::ObjectName,
        _: Option<&str>,
        _: &str,
    ) -> Option<QuotedMetadataTable> {
        let identity = &self.dependency.catalog.identity;
        let [catalog, namespace, table] = name.parts.as_slice() else {
            return None;
        };
        if !catalog.quoted
            || !namespace.quoted
            || !table.quoted
            || catalog.value != identity.catalog
            || namespace.value != identity.namespace
            || table.value != self.quoted_files
        {
            return None;
        }
        Some(QuotedMetadataTable {
            relation: identity.clone(),
            kind: MetadataTableKind::Files,
            resolved: if self.used.replace(true) {
                Err("connector derived view referenced its source more than once".into())
            } else {
                Ok(self.dependency.clone())
            },
        })
    }
}

fn same_public_name(
    left: Option<&str>,
    right: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, AnalyzeError> {
    Ok(match left {
        Some(left) => {
            for _ in left.chars().chain(right.chars()) {
                work.step().map_err(AnalyzeError::control)?;
            }
            work.flush().map_err(AnalyzeError::control)?;
            let equal = left.to_lowercase() == right.to_lowercase();
            work.step().map_err(AnalyzeError::control)?;
            equal
        }
        None => false,
    })
}

fn stored_body_error(view: &SqlViewDefinition, error: AnalyzeError, span: Span) -> AnalyzeError {
    if error.is_policy_error()
        || error.control_error().is_some()
        || error.source_failure().is_some()
    {
        return error;
    }
    if matches!(
        error.kind(),
        AnalyzeErrorKind::Internal
            | AnalyzeErrorKind::PermissionDenied
            | AnalyzeErrorKind::UnavailableImplementation
            | AnalyzeErrorKind::UnsupportedExpression
            | AnalyzeErrorKind::MvDefinitionEffect
            | AnalyzeErrorKind::UnsupportedQueryShape
    ) {
        return error.at_view_reference(view.raw_sql.clone(), span);
    }
    AnalyzeError::invalid_view_from_analysis(
        &view.identity.fqn(),
        error,
        view.raw_sql.clone(),
        span,
    )
}

fn unsupported_assignment(message: &str, span: Span) -> AnalyzeError {
    if span.is_empty() {
        AnalyzeError::unsupported_expression_without_span(message)
    } else {
        AnalyzeError::unsupported_expression(message, span)
    }
}

/// Saved-context lookups are exact even when the body uses a bare name.
pub(super) struct SavedViewCatalog<'a> {
    pub(super) factory: &'a std::cell::RefCell<crate::column_id::ColumnRefFactory>,
    pub(super) inner: &'a dyn PlannerTableProvider,
    pub(super) catalog: &'a str,
    pub(super) identity: &'a novarocks_catalog_types::naming::TableIdentity,
}
impl PlannerTableProvider for SavedViewCatalog<'_> {
    fn iceberg_bucket_catalog(
        &self,
        name: &ast::ObjectName,
        default: Option<&str>,
    ) -> Option<String> {
        self.inner
            .iceberg_bucket_catalog(name, Some(default.unwrap_or(self.catalog)))
    }
    fn policy_bindings(&self) -> Option<&crate::compiler::PolicyBindings> {
        self.inner.policy_bindings()
    }
    fn policy_catalog(&self) -> Option<&dyn PlannerTableProvider> {
        Some(self.inner.policy_catalog().unwrap_or(self.inner))
    }

    fn view_owner(&self, owner: &str) -> Option<&novarocks_access_control::AccessSubject> {
        self.inner.view_owner(owner)
    }

    fn resolve_table_changes(
        &self,
        invocation: &novarocks_sql_parser::ast::TableFunctionInvocation,
        catalog: Option<&str>,
        stored_view: Option<&novarocks_catalog_types::naming::TableIdentity>,
        subject: &crate::compiler::CheckContext,
        catalog_subject: &crate::compiler::CheckSubject,
    ) -> Result<ResolvedAnalyzerTable, AnalyzeError> {
        self.inner.resolve_table_changes(
            invocation,
            Some(catalog.unwrap_or(self.catalog)),
            stored_view.or(Some(self.identity)),
            subject,
            catalog_subject,
        )
    }

    fn resolve_table_version_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: &ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, AnalyzeError> {
        self.inner.resolve_definition_table_version_for_analysis(
            &self.factory.borrow().access.catalog_subject(),
            Some(catalog.unwrap_or(self.catalog)),
            database,
            table,
            version,
        )
    }
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.inner.resolve_definition_table_for_analysis(
            &self.factory.borrow().access.catalog_subject(),
            Some(catalog.unwrap_or(self.catalog)),
            database,
            table,
        )
    }
    fn resolve_view_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        view: &str,
    ) -> Result<Option<&SqlViewDefinition>, AnalyzeError> {
        self.inner.resolve_definition_view_for_analysis(
            &self.factory.borrow().access.catalog_subject(),
            Some(catalog.unwrap_or(self.catalog)),
            database,
            view,
        )
    }
    fn resolve_system_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        version: Option<&novarocks_sql_parser::ast::QueryPeriod>,
    ) -> Result<Option<&std::sync::Arc<crate::system_table::SystemTableDeclaration>>, AnalyzeError>
    {
        self.inner.resolve_definition_system_table_for_analysis(
            &self.factory.borrow().access.catalog_subject(),
            Some(catalog.unwrap_or(self.catalog)),
            database,
            table,
            version,
        )
    }

    fn view_definition_target(&self) -> Option<&novarocks_catalog_types::naming::TableIdentity> {
        self.inner.view_definition_target()
    }
    fn resolve_quoted_iceberg_metadata(
        &self,
        name: &ast::ObjectName,
        catalog: Option<&str>,
        database: &str,
    ) -> Option<QuotedMetadataTable> {
        self.inner.resolve_definition_quoted_iceberg_metadata(
            &self.factory.borrow().access.catalog_subject(),
            name,
            Some(catalog.unwrap_or(self.catalog)),
            database,
        )
    }

    fn iceberg_metadata_provider(
        &self,
    ) -> Option<&dyn crate::catalog::IcebergMetadataTableProvider> {
        Some(self)
    }
}
impl crate::catalog::IcebergMetadataTableProvider for SavedViewCatalog<'_> {
    fn get_iceberg_metadata_table(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
        kind: crate::planning::catalog::MetadataTableKind,
    ) -> Result<ResolvedAnalyzerTable, String> {
        self.inner
            .iceberg_metadata_provider()
            .ok_or_else(|| "stored view catalog has no metadata-table facts".to_string())?
            .get_definition_iceberg_metadata_table(
                &self.factory.borrow().access.catalog_subject(),
                Some(catalog.unwrap_or(self.catalog)),
                database,
                table,
                kind,
            )
    }
}

fn name_reordering_cast(
    source: &ValueTypeRef,
    target: &ValueTypeRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, AnalyzeError> {
    work.step().map_err(AnalyzeError::control)?;
    if let (K::Struct(source), K::Struct(target)) = (source.kind(), target.kind()) {
        let mut reordered = false;
        let mut all_found = true;
        for (ordinal, field) in target.iter().enumerate() {
            let mut found = None;
            for (index, source) in source.iter().enumerate() {
                work.step().map_err(AnalyzeError::control)?;
                if source.name() == field.name() {
                    found = Some(index);
                    break;
                }
            }
            match found {
                Some(index) => reordered |= ordinal != index,
                None => all_found = false,
            }
        }
        if all_found && reordered {
            return Ok(true);
        }
    }
    for index in 0..source.child_count().min(target.child_count()) {
        if name_reordering_cast(
            source.child_type_at(index).expect("source child in bounds"),
            target.child_type_at(index).expect("target child in bounds"),
            work,
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests;
