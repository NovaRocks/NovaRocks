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

//! Bind finite recursive rounds using the original syntax and exact prior
//! relation identities. The convergence check belongs to the extra round.

use std::num::NonZeroU32;

use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, CompilePhase};
use novarocks_sql_parser::ast::{self, AstBox, Ident, SetOperator};

use super::AnalyzerContext;
use super::query_prepass::{RecursiveCteDefinition, derive_column_aliases};
use crate::analysis::cte::{CteDefinitionKind, CteId, RecursiveReferences};
use crate::analysis::{
    AnalyzedOutputField as OutputColumn, AnalyzedProjectItem, ExprKind, QueryBody, Relation,
    ResolvedQuery, ResolvedSelect, TypedExpr,
};
use crate::analyze_error::AnalyzeError;

struct RoundInput {
    depth: u32,
    inputs: Vec<CteId>,
}

impl RoundInput {
    fn at_depth(depth: u32) -> Self {
        Self {
            depth,
            inputs: Vec::new(),
        }
    }
}

fn reserve<T>(output: &mut Vec<T>, additional: usize) -> Result<(), AnalyzeError> {
    output
        .try_reserve(additional)
        .map_err(|_| AnalyzeError::control(CompileControlError::ResourceExhausted))
}

impl AnalyzerContext<'_> {
    // Design: ADR-0298 (docs/adr/ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md)
    pub(super) fn analyze_recursive_cte(
        &mut self,
        cte: &ast::Cte,
        definition: RecursiveCteDefinition<'_>,
        used: bool,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let max_depth = self
            .sql_semantics
            .recursive_cte_max_depth()
            .unwrap_or(crate::sql_mode::DEFAULT_RECURSIVE_CTE_MAX_DEPTH);
        let max_depth = u32::try_from(max_depth)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| {
                AnalyzeError::internal("invalid admitted recursive CTE maximum depth")
            })?;
        let aliases = derive_column_aliases(cte, definition.anchor)?;
        let anchor = self.analyze_set_operand(definition.anchor)?;
        let anchor = self.normalize_recursive_output(anchor, &aliases, None, cte.span)?;
        let anchor_columns = anchor.output_columns.clone();
        let work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let mut recursive_sources = RecursiveSources {
            cte,
            definition,
            aliases,
            anchor_columns,
            repeatable_rounds: Vec::new(),
            work,
        };
        // Validate one step even for an unused definition. Only the used
        // relation needs to construct additional rounds or a convergence probe.
        let declaring_mv =
            self.purpose.is_mv_definition() || self.factory.borrow().access.mv_policy.is_some();
        let emit_rounds = used && !self.purpose.is_view_definition() && !declaring_mv;
        let last_output = if emit_rounds { max_depth.get() } else { 1 };
        let mut result = if emit_rounds {
            self.retain_repeatable_round(&mut recursive_sources, anchor, 0)?
        } else {
            anchor
        };
        for depth in 1..=last_output {
            let next = if declaring_mv {
                // A persisted declaration binds the anchor once. Each self
                // reference consumes its columns, never a new source occurrence.
                let prior = self.cte_registry.borrow_mut().register_recursive_input(
                    result.clone(),
                    result.output_columns.clone(),
                    CteDefinitionKind::IndependentRecursiveInput,
                )?;
                let inputs = vec![prior; recursive_sources.definition.references.len()];
                self.analyze_recursive_step(&mut recursive_sources, inputs)?
            } else {
                self.analyze_recursive_round(&mut recursive_sources, depth)?
            };
            let next = if emit_rounds {
                self.retain_repeatable_round(&mut recursive_sources, next, depth)?
            } else {
                next
            };
            result = self.combine_set_operands(
                result,
                next,
                SetOperator::Union,
                recursive_sources.definition.distinct,
                cte.span,
            )?;
        }
        if emit_rounds {
            let probe = self.analyze_recursive_round(&mut recursive_sources, last_output + 1)?;
            // DISTINCT applies to the delivered rounds. A repeated row from the
            // convergence probe still witnesses a depth error.
            result =
                self.combine_set_operands(result, probe, SetOperator::Union, false, cte.span)?;
            let QueryBody::SetOperation(output) = &mut result.body else {
                unreachable!("recursive output and convergence probe have a UNION parent")
            };
            output.right_recursion_probe_depth = Some(max_depth);
            result.local_cte_ids = std::mem::take(&mut recursive_sources.repeatable_rounds);
        }
        recursive_sources
            .work
            .finish()
            .map_err(AnalyzeError::control)?;
        Ok(result)
    }

    fn analyze_recursive_round(
        &mut self,
        sources: &mut RecursiveSources<'_, '_>,
        depth: u32,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        // Each demanded appearance of a preceding round gets its own producer.
        // Reusing syntax never shares a runtime value or its expression demand.
        // The work stack grows with the currently visited dependency path.
        let mut pending = Vec::new();
        reserve(&mut pending, 1)?;
        pending.push(RoundInput::at_depth(depth));
        loop {
            sources.work.step().map_err(AnalyzeError::control)?;
            self.check_control()?;
            let next = pending
                .last_mut()
                .expect("a completion returns the root round");
            if next.depth > 0 && next.inputs.len() < sources.definition.references.len() {
                let input_depth = next.depth - 1;
                if let Some(&input) = sources.repeatable_rounds.get(input_depth as usize) {
                    reserve(&mut next.inputs, 1)?;
                    next.inputs.push(input);
                } else {
                    reserve(&mut pending, 1)?;
                    pending.push(RoundInput::at_depth(input_depth));
                }
                continue;
            }
            let completed = pending
                .pop()
                .expect("the round is at the top of the work stack");
            let query = if completed.depth == 0 {
                let anchor = self.analyze_set_operand(sources.definition.anchor)?;
                self.normalize_recursive_output(
                    anchor,
                    &sources.aliases,
                    Some(&sources.anchor_columns),
                    sources.cte.span,
                )?
            } else {
                self.analyze_recursive_step(sources, completed.inputs)?
            };
            if let Some(consumer) = pending.last_mut() {
                reserve(&mut consumer.inputs, 1)?;
                let output = query.output_columns.clone();
                let id = self.cte_registry.borrow_mut().register_recursive_input(
                    query,
                    output,
                    CteDefinitionKind::IndependentRecursiveInput,
                )?;
                consumer.inputs.push(id);
            } else {
                // The caller publishes or probes this occurrence directly.
                return Ok(query);
            }
        }
    }

    fn analyze_recursive_step(
        &mut self,
        sources: &mut RecursiveSources<'_, '_>,
        inputs: Vec<CteId>,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let visible = inputs[0];
        let mut producers = Vec::new();
        reserve(&mut producers, inputs.len())?;
        producers.extend(
            sources
                .definition
                .references
                .iter()
                .copied()
                .zip(inputs.iter().copied()),
        );
        self.cte_registry
            .borrow_mut()
            .push_recursive_references(RecursiveReferences {
                visible,
                producers: producers.into(),
            })?;
        let name = sources.cte.name.value.to_lowercase();
        let shadowed = self.ctes.insert(name.clone(), visible);
        let step = self.analyze_recursive_step_body(sources);
        self.cte_registry.borrow_mut().pop_recursive_references();
        if let Some(outer) = shadowed {
            self.ctes.insert(name, outer);
        } else {
            self.ctes.remove(&name);
        }

        step
    }

    fn analyze_recursive_step_body(
        &self,
        sources: &mut RecursiveSources<'_, '_>,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        let mut branches = sources.definition.steps.iter();
        let first = branches.next().expect("recursive CTE has a step");
        let mut round = self.normalize_recursive_output(
            self.analyze_set_operand(first)?,
            &sources.aliases,
            Some(&sources.anchor_columns),
            first.span(),
        )?;
        for branch in branches {
            sources.work.step().map_err(AnalyzeError::control)?;
            let result = self.normalize_recursive_output(
                self.analyze_set_operand(branch)?,
                &sources.aliases,
                Some(&sources.anchor_columns),
                branch.span(),
            )?;
            round = self.combine_set_operands(
                round,
                result,
                SetOperator::Union,
                sources.definition.distinct,
                sources.cte.span,
            )?;
        }
        Ok(round)
    }

    fn retain_repeatable_round(
        &self,
        sources: &mut RecursiveSources<'_, '_>,
        query: ResolvedQuery,
        depth: u32,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        // Retain only the initial consecutive rounds whose entire input and
        // expression demand is safe to share. The first unproved round and
        // each later one keep independent input appearances.
        if sources.repeatable_rounds.len() != depth as usize
            || !self.recursive_round_can_share(&query)?
        {
            return Ok(query);
        }
        reserve(&mut sources.repeatable_rounds, 1)?;
        let fields = query.output_columns.clone();
        let id = self.cte_registry.borrow_mut().register_recursive_input(
            query,
            fields,
            CteDefinitionKind::RepeatableRecursiveInput,
        )?;
        sources.repeatable_rounds.push(id);
        let (relation, scope) =
            self.bind_cte_reference(id, String::new(), None, sources.cte.span)?;
        let mut projection = Vec::new();
        let mut output_columns = Vec::new();
        reserve(&mut projection, sources.aliases.len())?;
        reserve(&mut output_columns, sources.aliases.len())?;
        self.append_wildcard_projection(
            novarocks_sql_parser::SYNTHETIC,
            &scope,
            &mut projection,
            &mut output_columns,
        )?;
        Ok(project_recursive_relation(
            relation,
            projection,
            output_columns,
        ))
    }

    fn recursive_round_can_share(&self, query: &ResolvedQuery) -> Result<bool, AnalyzeError> {
        let effects = self.scalar_effects();
        let mut pending = Vec::new();
        reserve(&mut pending, 1)?;
        pending.push(query);
        while let Some(query) = pending.pop() {
            self.check_control()?;
            if query.limit.is_some()
                || query.offset.is_some()
                || !query.order_by.is_empty()
                || !query.local_cte_ids.is_empty()
            {
                return Ok(false);
            }
            match &query.body {
                QueryBody::Values(values) => {
                    for expression in values.rows.iter().flatten() {
                        if !effects
                            .typed(expression)
                            .map_err(crate::analysis::scalar_effects::as_analyze_error)?
                            .can_share()
                        {
                            return Ok(false);
                        }
                    }
                }
                QueryBody::SetOperation(set) => {
                    if set.kind != crate::analysis::SetOpKind::Union
                        || set.right_recursion_probe_depth.is_some()
                    {
                        return Ok(false);
                    }
                    reserve(&mut pending, 2)?;
                    pending.push(&set.right);
                    pending.push(&set.left);
                }
                QueryBody::Select(select) => {
                    if select.has_aggregation
                        || !select.group_by.is_empty()
                        || select.having.is_some()
                        || select.repeat.is_some()
                        || !select.apply_specs.is_empty()
                        || !select.predicate_apply_specs.is_empty()
                    {
                        return Ok(false);
                    }
                    for expression in select
                        .filter
                        .iter()
                        .chain(select.projection.iter().map(|p| &p.expr))
                    {
                        if !effects
                            .typed(expression)
                            .map_err(crate::analysis::scalar_effects::as_analyze_error)?
                            .can_share()
                        {
                            return Ok(false);
                        }
                    }
                    match &select.from {
                        None => {}
                        Some(Relation::Subquery { query, .. }) => {
                            reserve(&mut pending, 1)?;
                            pending.push(query);
                        }
                        Some(Relation::CTEConsume { cte_id, .. })
                            if self
                                .cte_registry
                                .borrow()
                                .get(*cte_id)
                                .is_some_and(|entry| {
                                    entry.kind == CteDefinitionKind::RepeatableRecursiveInput
                                }) => {}
                        // These relations need their own repeatability proof.
                        _ => return Ok(false),
                    }
                }
            }
        }
        Ok(true)
    }

    fn normalize_recursive_output(
        &self,
        mut query: ResolvedQuery,
        aliases: &[Ident],
        anchor: Option<&[OutputColumn]>,
        span: novarocks_sql_parser::Span,
    ) -> Result<ResolvedQuery, AnalyzeError> {
        crate::analysis::schema::apply_column_aliases(&mut query.output_columns, aliases, span)?;
        let mut output_columns = Vec::new();
        let mut projection = Vec::new();
        reserve(&mut output_columns, aliases.len())?;
        reserve(&mut projection, aliases.len())?;
        self.factory
            .borrow_mut()
            .try_reserve_columns(aliases.len())
            .map_err(AnalyzeError::control)?;
        for (index, field) in query
            .output_columns
            .iter()
            .filter(|field| !field.is_internal)
            .enumerate()
        {
            self.check_control()?;
            let mut expression = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: field.column_id,
                    qualifier: None,
                    column: field.name.clone(),
                },
                value_type: field.value_type.clone(),
            };
            if let Some(anchor) = anchor {
                expression =
                    self.coerce_common_value(expression, &anchor[index].value_type, span)?;
            }
            let value_type = expression.value_type.clone();
            let id = self.alloc_column_id(None, field.name.clone(), value_type.clone());
            let mut factory = self.factory.borrow_mut();
            if matches!(expression.kind, ExprKind::ColumnRef { .. }) {
                factory
                    .transfer_value_provenance(field.column_id, id)
                    .map_err(AnalyzeError::internal)?;
            }
            if let Some(description) = &mut factory.prepared_description {
                description.copy_origin(field.column_id, id);
            }
            output_columns.push(OutputColumn {
                aliased: field.aliased,
                field_name: field.field_name.clone(),
                column_id: id,
                name: field.name.clone(),
                value_type,
                is_internal: false,
            });
            projection.push(AnalyzedProjectItem {
                expr: expression,
                output_name: field.name.clone(),
                output_column_id: id,
            });
        }

        // A relation requires a distinct identity per exposed ordinal, also
        // when the original projection selected the same symbol twice.
        let input_columns = query.output_columns.clone();
        Ok(project_recursive_relation(
            Relation::Subquery {
                query: AstBox::new(query),
                alias: String::new(),
                output_columns: input_columns,
            },
            projection,
            output_columns,
        ))
    }
}

fn project_recursive_relation(
    relation: Relation,
    projection: Vec<AnalyzedProjectItem>,
    output_columns: Vec<OutputColumn>,
) -> ResolvedQuery {
    ResolvedQuery {
        body: QueryBody::Select(ResolvedSelect {
            from: Some(relation),
            filter: None,
            group_by: Vec::new(),
            having: None,
            projection,
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: Default::default(),
            predicate_apply_specs: Default::default(),
        }),
        order_by: Vec::new(),
        redundant_order_by: false,
        limit: None,
        with_ties: false,
        offset: None,
        output_columns,
        local_cte_ids: Vec::new(),
    }
}

struct RecursiveSources<'syntax, 'control> {
    cte: &'syntax ast::Cte,
    definition: RecursiveCteDefinition<'syntax>,
    aliases: Vec<Ident>,
    anchor_columns: Vec<OutputColumn>,
    repeatable_rounds: Vec<CteId>,
    work: CompileCheckpoints<'control>,
}
