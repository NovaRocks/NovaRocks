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

//! Analyze one protected input before aliases and caller expressions.
//! Only the surrounding column factory and statement settings are shared.
use super::{AnalyzerContext, QueryAnalysisPurpose, scope::AnalyzerScope, view::SavedViewCatalog};
use crate::analysis::{
    AnalyzedOutputField, AnalyzedProjectItem, ExprKind, QueryBody, Relation, ResolvedQuery,
    ResolvedSelect, TypedExpr,
};
use crate::analyze_error::AnalyzeError;
use crate::compiler::{BoundPolicy, PolicyOccurrence};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, TrinoCastMode};
use novarocks_sql_parser::{Span, ast};
use std::cell::Cell;
use std::collections::HashMap;

type Fields = Vec<(AnalyzedOutputField, bool)>;

enum PolicyLayer {
    Filter(TypedExpr),
    Masks(HashMap<String, TypedExpr>),
}

// The expression pass records placeholders. Their relations are analyzed
// later, against the same occurrence and subject as the original expression.
struct DeferredPolicy<'a> {
    frame: super::access_columns::ViewFrame,
    nested: Vec<super::SubqueryInfo>,
    expression: &'a BoundPolicy,
    site: &'a PolicyOccurrence,
    hidden: &'a [String],
}

impl AnalyzerContext<'_> {
    fn finish_policy<T>(
        &self,
        result: Result<T, AnalyzeError>,
        site: &PolicyOccurrence,
        expression: &BoundPolicy,
        hidden: &[String],
    ) -> Result<(T, super::access_columns::ViewFrame), AnalyzeError> {
        let mut factory = self.factory.borrow_mut();
        let frame = factory.access.leave_policy();
        factory.access.record_physical_policy_columns(&frame);
        let used = factory.access.policy_columns(&frame);
        if let Some(name) = hidden.iter().find(|name| used.contains(*name)) {
            return Err(AnalyzeError::unsupported_query_shape(
                format!("Cannot evaluate INSERT row filter using hidden target column '{name}'"),
                site.request.span,
            ));
        }
        let value = result.map_err(|error| {
            error.at_policy_reference(
                &site.request.relation.fqn(),
                expression.column.as_deref(),
                site.request.span,
            )
        })?;
        Ok((value, frame))
    }

    fn rewrite_policy_subqueries(
        &self,
        select: &mut ResolvedSelect,
        scope: &AnalyzerScope,
        pending: Vec<DeferredPolicy<'_>>,
    ) -> Result<(), AnalyzeError> {
        if pending.is_empty() {
            return Ok(());
        }
        let mut scope = scope.clone();
        for deferred in pending {
            self.factory
                .borrow_mut()
                .access
                .resume_policy(deferred.frame);
            *self.collected_subqueries.borrow_mut() = deferred.nested;
            let result = self.rewrite_subqueries(select, &mut scope);
            self.finish_policy(result, deferred.site, deferred.expression, deferred.hidden)?;
        }
        Ok(())
    }
}

impl AnalyzerContext<'_> {
    // Design: ADR-0420 (docs/adr/ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md)
    pub(super) fn protect_relation(
        &self,
        relation: Relation,
        scope: AnalyzerScope,
        occurrence: usize,
        span: Span,
        qualifier: &str,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let Some(site) =
            self.factory
                .borrow()
                .access
                .policy_site(self.catalog, occurrence, span)?
        else {
            return Ok((relation, scope));
        };
        self.factory
            .borrow_mut()
            .access
            .mv_policy_site(occurrence, site);
        let (relation, scope) = if site.expressions.is_empty() {
            (relation, scope)
        } else {
            self.protect_input(relation, scope.policy_fields(), site, occurrence, qualifier)?
        };
        if let Some(visible) = &site.wildcard_columns {
            // After mask substitution, before relation aliases. Keep explicit
            // references resolvable so ordinary authorization still applies.
            for (_, name, id, _, _) in scope.iter_columns() {
                self.check_control()?;
                if !visible.contains(name) {
                    self.factory.borrow_mut().inaccessible_columns.insert(*id);
                }
            }
        }
        Ok((relation, scope))
    }

    fn protect_input(
        &self,
        relation: Relation,
        fields: Fields,
        site: &PolicyOccurrence,
        occurrence: usize,
        qualifier: &str,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let identity = &site.request.relation;
        let catalog = SavedViewCatalog {
            factory: &self.factory,
            inner: self.catalog.policy_catalog().unwrap_or(self.catalog),
            catalog: &identity.catalog,
            identity,
        };
        let track = self.factory.borrow().access.mv_policy.is_some();
        let mut semantics = self.sql_semantics.clone();
        if let Some(bindings) = self.catalog.policy_bindings() {
            if semantics.statement_session().is_none()
                && let Some(caller) = &bindings.caller
            {
                semantics = semantics.with_statement_session(Some(
                    crate::sql_mode::StatementSessionEnvironment::new(caller.clone(), None, None),
                ));
            }
            if let Some(time) = bindings.time {
                semantics = semantics.with_statement_time(time);
            }
        }
        let child = AnalyzerContext {
            purpose: QueryAnalysisPurpose::Ordinary,
            effects: self.effects.for_policy_expression(),
            grouping_scope: Default::default(),
            control: self.control,
            constant_policy: self.constant_policy,
            materialized_values: None,
            statement_relation: None,
            prepared_parameters: None,
            relation_arguments: self.relation_arguments,
            catalog: &catalog,
            current_database: &identity.namespace,
            function_catalog: self.function_catalog,
            sql_semantics: semantics,
            factory: self.factory.clone(),
            view_stack: if track {
                super::view::ViewAnalysisStack::recording()
            } else {
                Default::default()
            },
            ctes: Default::default(),
            pending_ctes: Default::default(),
            next_subquery_id: Cell::new(self.next_subquery_id.get()),
            collected_subqueries: Default::default(),
            cte_registry: std::cell::RefCell::new(self.cte_registry.borrow().clone()),
            enclosing: None,
        };
        let result = child.apply_policies(relation, fields, site, occurrence, qualifier);
        if let Some(report) = &mut self.factory.borrow_mut().access.mv_policy {
            report.views.extend(child.view_stack.take_dependencies());
        }
        self.absorb_semantic_scope(&child);
        result
    }

    fn policy_scope(&self, fields: &Fields, qualifier: &str) -> AnalyzerScope {
        let mut scope = self.new_scope();
        for (field, hidden) in fields {
            if *hidden {
                scope.add_hidden_field(qualifier, field)
            } else {
                scope.add_field(Some(qualifier), field)
            }
        }
        scope
    }

    fn apply_policies(
        &self,
        mut relation: Relation,
        mut fields: Fields,
        site: &PolicyOccurrence,
        input: usize,
        qualifier: &str,
    ) -> Result<(Relation, AnalyzerScope), AnalyzeError> {
        let identity = &site.request.relation;
        let raw = self.policy_scope(&fields, &identity.table);
        let insert = site.request.parent == crate::compiler::PolicyParent::Insert;
        let hidden: Vec<_> = if insert {
            let names = fields
                .iter()
                .filter(|(_, hidden)| *hidden)
                .map(|(f, _)| f.name.clone())
                .collect();
            fields.retain(|(_, hidden)| !*hidden);
            names
        } else {
            Vec::new()
        };
        let mut assertions = Vec::new();
        let mut masks = HashMap::new();
        let mut projection_subqueries = Vec::new();
        for expression in &site.expressions {
            self.check_control()?;
            self.factory
                .borrow_mut()
                .access
                .enter_policy(input, expression);
            let result = self.policy_expression(expression, &raw, &fields);
            let (value, frame) = self.finish_policy(result, site, expression, &hidden)?;
            let nested = self.collected_subqueries.take();
            {
                let access = &mut self.factory.borrow_mut().access;
                if access.collect_reader_filters {
                    access.display_policies.push(
                        (expression.column.is_none() && nested.is_empty()).then(|| value.clone()),
                    );
                }
            }
            let deferred = (!nested.is_empty()).then_some(DeferredPolicy {
                frame,
                nested,
                expression,
                site,
                hidden: &hidden,
            });
            if insert {
                assertions.push(self.insert_assertion(value)?);
                projection_subqueries.extend(deferred);
            } else if let Some(name) = &expression.column {
                masks.insert(name.to_lowercase(), value);
                projection_subqueries.extend(deferred);
            } else {
                relation = self.policy_layer(
                    relation,
                    &mut fields,
                    PolicyLayer::Filter(value),
                    &raw,
                    input,
                    deferred.into_iter().collect(),
                )?;
            }
        }
        if insert {
            relation =
                self.assertion_project(relation, &fields, assertions, &raw, projection_subqueries)?;
        } else if !masks.is_empty() {
            relation = self.policy_layer(
                relation,
                &mut fields,
                PolicyLayer::Masks(masks),
                &raw,
                input,
                projection_subqueries,
            )?;
            let ids = fields.iter().map(|(f, _)| f.column_id).collect::<Vec<_>>();
            self.describe_table_origin(&ids, identity);
        }
        Ok((relation, self.policy_scope(&fields, qualifier)))
    }

    fn policy_expression(
        &self,
        policy: &BoundPolicy,
        raw: &AnalyzerScope,
        fields: &Fields,
    ) -> Result<TypedExpr, AnalyzeError> {
        let syntax = &policy.expression;
        self.validate_scalar(syntax, super::resolve_expr::ScalarSite::Policy)?;
        let span = syntax.span();
        let value = self.analyze_expr(syntax, raw)?;
        let Some(column) = &policy.column else {
            return self.require_boolean_predicate(value, "Row filter", span);
        };
        let (field, _) = fields
            .iter()
            .find(|(f, _)| {
                f.field_name
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(column))
            })
            .ok_or_else(|| {
                AnalyzeError::unknown_column(format!("Unknown masked column '{column}'"), span)
            })?;
        let target = &field.value_type;
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let same = value.value_type
            .same_semantics_ignoring_nullability_observed::<novarocks_functions::FunctionBindingError>(
                target,
                || work.step().map_err(novarocks_functions::FunctionBindingError::from),
            )
            .map_err(AnalyzeError::function_binding)?;
        if !same
            && !novarocks_scalar_types::trino_can_coerce(
                value.value_type.value_type(),
                target.value_type(),
                &mut work,
            )
            .map_err(AnalyzeError::control)?
        {
            return Err(AnalyzeError::type_mismatch(
                format!(
                    "Cannot coerce column mask from {:?} to {:?}",
                    value.value_type.value_type().kind(),
                    target.value_type().kind()
                ),
                span,
            ));
        }
        work.finish().map_err(AnalyzeError::control)?;
        if same {
            return Ok(value);
        }
        self.cast_with_trino_mode(value, target.clone(), TrinoCastMode::Implicit, span)
    }

    fn policy_layer(
        &self,
        from: Relation,
        fields: &mut Fields,
        layer: PolicyLayer,
        scope: &AnalyzerScope,
        input: usize,
        pending: Vec<DeferredPolicy<'_>>,
    ) -> Result<Relation, AnalyzeError> {
        let (filter, mut masks) = match layer {
            PolicyLayer::Filter(value) => (Some(value), HashMap::new()),
            PolicyLayer::Masks(masks) => (None, masks),
        };
        let mut projection = Vec::with_capacity(fields.len());
        let mut output_columns = Vec::with_capacity(fields.len());
        for (field, _) in fields {
            self.check_control()?;
            let name = field.field_name.as_deref().unwrap_or(&field.name);
            let expr = if let Some(value) = masks.remove(&name.to_lowercase()) {
                let id = self.alloc_column_id(None, field.name.clone(), value.value_type.clone());
                let mut factory = self.factory.borrow_mut();
                let logical = factory.borrowed_logical_type(field.column_id).cloned();
                factory.set_logical_type(id, logical);
                factory.access.extend(input, [(id, name)]);
                field.column_id = id;
                field.value_type = value.value_type.clone();
                value
            } else {
                TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: field.column_id,
                        qualifier: None,
                        column: field.name.clone(),
                    },
                    value_type: field.value_type.clone(),
                }
            };
            projection.push(AnalyzedProjectItem {
                expr,
                output_name: field.name.clone(),
                output_column_id: field.column_id,
            });
            output_columns.push(field.clone());
        }
        let mut select = ResolvedSelect {
            from: Some(from),
            filter,
            group_by: vec![],
            having: None,
            projection,
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: Vec::new().into(),
            predicate_apply_specs: Vec::new().into(),
        };
        self.rewrite_policy_subqueries(&mut select, scope, pending)?;
        let query = ResolvedQuery {
            body: QueryBody::Select(select),
            order_by: vec![],
            redundant_order_by: false,
            limit: None,
            with_ties: false,
            offset: None,
            output_columns: output_columns.clone(),
            local_cte_ids: vec![],
        };
        Ok(Relation::Subquery {
            query: ast::AstBox::new(query),
            alias: "__protected".into(),
            output_columns,
        })
    }
}

impl AnalyzerContext<'_> {
    pub(super) fn assert_insert_rows(
        &self,
        assigned: ResolvedQuery,
        target: &crate::compiler::SqlInsertPolicy,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let bindings = self
            .catalog
            .policy_bindings()
            .ok_or_else(|| AnalyzeError::internal("Missing INSERT policy catalog"))?;
        let site = bindings
            .occurrences
            .iter()
            .find(|site| site.request.parent == crate::compiler::PolicyParent::Insert)
            .ok_or_else(|| AnalyzeError::internal("Missing assigned row policies"))?;
        if assigned.output_columns.len() != target.columns.len() {
            return Err(AnalyzeError::internal(
                "Assigned INSERT row does not match the target declaration",
            ));
        }
        let output = assigned.output_columns.clone();
        let mut fields: Fields = output
            .iter()
            .zip(&target.columns)
            .map(|(field, name)| {
                let mut field = field.clone();
                field.name = name.clone();
                field.field_name = Some(name.clone());
                (field, false)
            })
            .collect();
        for (name, ty) in &target.hidden {
            let id = self.alloc_column_id(None, name.clone(), ty.clone());
            fields.push((
                AnalyzedOutputField {
                    aliased: false,
                    column_id: id,
                    name: name.clone(),
                    field_name: Some(name.clone()),
                    value_type: ty.clone(),
                    is_internal: false,
                },
                true,
            ));
        }
        let input = {
            let mut factory = self.factory.borrow_mut();
            let input = factory.access.bind(
                target.relation.clone(),
                site.request.span,
                fields.iter().map(|(f, _)| (f.column_id, f.name.as_str())),
            );
            factory.access.generated_target(input);
            if let Some(branch) = &target.branch {
                factory.access.set_branch(input, branch);
            }
            input
        };
        let source = Relation::Subquery {
            query: ast::AstBox::new(assigned),
            alias: target.relation.table.clone(),
            output_columns: output.clone(),
        };
        let (checked, _) =
            self.protect_input(source, fields, site, input, &target.relation.table)?;
        // An outer project drops the private assertion outputs, never the check.
        Ok(super::project_query(checked, output))
    }

    fn insert_assertion(&self, condition: TypedExpr) -> Result<TypedExpr, AnalyzeError> {
        let argument = novarocks_functions::FunctionArgument::Value {
            value_type: condition.value_type.clone(),
            constant: None,
        };
        let selected = crate::functions::bind_assertion(
            self.function_catalog,
            crate::functions::ASSERT_INSERT_ROW_ID,
            &[argument],
            self.control,
        )
        .map_err(AnalyzeError::function_binding)?;
        let binding = self.binding_finalizer().finish(
            selected,
            "assert_insert_row",
            novarocks_sql_parser::SYNTHETIC,
        )?;
        Ok(TypedExpr {
            kind: ExprKind::FunctionCall {
                name: "assert_insert_row".into(),
                args: vec![condition].into(),
                distinct: false,
                binding,
                volatility: crate::functions::FunctionVolatility::Immutable,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
        })
    }

    fn assertion_project(
        &self,
        from: Relation,
        fields: &Fields,
        checks: Vec<TypedExpr>,
        scope: &AnalyzerScope,
        pending: Vec<DeferredPolicy<'_>>,
    ) -> Result<Relation, AnalyzeError> {
        let mut query = super::project_query(from, fields.iter().map(|(f, _)| f.clone()).collect());
        let QueryBody::Select(select) = &mut query.body else {
            unreachable!("project")
        };
        for (position, expr) in checks.into_iter().enumerate() {
            let name = format!("__insert_check_{position}");
            let id = self.alloc_column_id(None, name.clone(), expr.value_type.clone());
            query.output_columns.push(AnalyzedOutputField {
                aliased: false,
                column_id: id,
                name: name.clone(),
                field_name: None,
                value_type: expr.value_type.clone(),
                is_internal: true,
            });
            select.projection.push(AnalyzedProjectItem {
                expr,
                output_name: name,
                output_column_id: id,
            });
        }
        self.rewrite_policy_subqueries(select, scope, pending)?;
        Ok(Relation::Subquery {
            output_columns: query.output_columns.clone(),
            query: ast::AstBox::new(query),
            alias: "__checked".into(),
        })
    }
}

#[cfg(test)]
mod tests;
