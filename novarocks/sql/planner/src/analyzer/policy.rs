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

impl AnalyzerContext<'_> {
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
        if site.expressions.is_empty() {
            return Ok((relation, scope));
        }
        let identity = &site.request.relation;
        let catalog = SavedViewCatalog {
            inner: self.catalog.policy_catalog().unwrap_or(self.catalog),
            catalog: &identity.catalog,
            identity,
        };
        let child = AnalyzerContext {
            purpose: QueryAnalysisPurpose::Ordinary,
            effects: Default::default(),
            grouping_scope: Default::default(),
            control: self.control,
            constant_policy: self.constant_policy,
            materialized_values: None,
            statement_relation: None,
            prepared_parameters: None,
            table_sequence: self.table_sequence,
            catalog: &catalog,
            current_database: &identity.namespace,
            function_catalog: self.function_catalog,
            sql_semantics: self.sql_semantics.clone(),
            factory: self.factory.clone(),
            view_stack: Default::default(),
            ctes: Default::default(),
            pending_ctes: Default::default(),
            next_subquery_id: Cell::new(self.next_subquery_id.get()),
            collected_subqueries: Default::default(),
            cte_registry: std::cell::RefCell::new(self.cte_registry.borrow().clone()),
        };
        let result =
            child.apply_policies(relation, scope.policy_fields(), site, occurrence, qualifier);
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
        let mut masks = HashMap::new();
        let mut mask_subqueries = Vec::new();
        for expression in &site.expressions {
            self.check_control()?;
            self.factory
                .borrow_mut()
                .access
                .enter_policy(input, expression);
            let result = self.policy_expression(expression, &raw, &fields);
            self.factory.borrow_mut().access.leave_policy();
            let value = result.map_err(|error| {
                error.at_policy_reference(
                    &identity.fqn(),
                    expression.column.as_deref(),
                    site.request.span,
                )
            })?;
            if let Some(name) = &expression.column {
                masks.insert(name.to_lowercase(), value);
                mask_subqueries.extend(self.collected_subqueries.borrow_mut().drain(..));
            } else {
                relation = self.policy_layer(
                    relation,
                    &mut fields,
                    Some(value),
                    HashMap::new(),
                    &raw,
                    input,
                )?;
            }
        }
        if !masks.is_empty() {
            *self.collected_subqueries.borrow_mut() = mask_subqueries;
            relation = self.policy_layer(relation, &mut fields, None, masks, &raw, input)?;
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
        self.validate_scalar(syntax, false)?;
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
        let same=value.value_type.same_semantics_ignoring_nullability_observed::<novarocks_functions::FunctionBindingError>(target,||work.step().map_err(novarocks_functions::FunctionBindingError::from)).map_err(AnalyzeError::function_binding)?;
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
        filter: Option<TypedExpr>,
        mut masks: HashMap<String, TypedExpr>,
        scope: &AnalyzerScope,
        input: usize,
    ) -> Result<Relation, AnalyzeError> {
        let mut projection = Vec::with_capacity(fields.len());
        let mut output_columns = Vec::with_capacity(fields.len());
        for (field, _) in fields {
            self.check_control()?;
            let name = field.field_name.as_deref().unwrap_or(&field.name);
            let expr = if let Some(value) = masks.remove(&name.to_lowercase()) {
                let id = self.alloc_column_id(None, field.name.clone(), value.value_type.clone());
                let mut factory = self.factory.borrow_mut();
                let logical = factory.logical_type(field.column_id);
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
        self.rewrite_subqueries(&mut select, &mut scope.clone())?;
        let query = ResolvedQuery {
            body: QueryBody::Select(select),
            order_by: vec![],
            limit: None,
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

#[cfg(test)]
mod tests;
