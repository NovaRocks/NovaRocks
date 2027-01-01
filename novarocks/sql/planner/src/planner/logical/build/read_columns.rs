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

//! Finds the columns that a statement reads. A subquery whose result nobody
//! reads is not planned, so its input is not scanned and its row count is not
//! checked.
//!
//! A column is read when its value can reach a result, decide which rows
//! exist, or carry an internal check. The search starts at every expression
//! that always runs. A SELECT item, a derived column, a WITH column, a
//! UNION ALL column and a subquery result are followed only when something
//! reads them.
//!
//! Design: ADR-0478 (docs/adr/ADR-0478-plan-only-subqueries-whose-results-are-read.md)

use std::collections::{HashMap, HashSet};

use novarocks_scalar_types::CompileCheckpoints;

use crate::analysis::cte::{CTERegistry, CteDefinitionKind, CteId};
use crate::analysis::walk::{Visit, walk_expression_observed};
use crate::analysis::*;
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;

pub(super) fn read_columns(
    query: &ResolvedQuery,
    ctes: &CTERegistry,
    skip_redundant_sort: bool,
    control: &mut CompileCheckpoints<'_>,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let mut reads = Reads {
        ctes,
        skip_redundant_sort,
        columns: HashSet::new(),
        sources: HashMap::new(),
        visited_ctes: HashSet::new(),
        work: vec![Step::Query(query)],
    };
    reads.fields(&query.output_columns);
    while let Some(step) = reads.work.pop() {
        control.step()?;
        match step {
            Step::Expression(expr) => {
                walk_expression_observed(expr, control, &mut |node| {
                    if let ExprKind::ColumnRef { column_id, .. } = &node.kind {
                        reads.column(*column_id);
                    }
                    Ok(Visit::Continue)
                })?;
            }
            Step::Column(id) => reads.column(id),
            Step::Subquery(occurrence) => reads.subquery(occurrence),
            Step::Query(query) => reads.query(query),
            Step::Relation(relation) => reads.relation(relation)?,
        }
    }
    Ok(reads.columns)
}

/// What a column takes its value from, or a scope that still has to be entered.
enum Step<'a> {
    Expression(&'a TypedExpr),
    Column(ColumnId),
    Subquery(&'a BoundSubquery),
    Query(&'a ResolvedQuery),
    Relation(&'a Relation),
}

struct Reads<'a> {
    ctes: &'a CTERegistry,
    skip_redundant_sort: bool,
    columns: HashSet<ColumnId>,
    /// Followed once the column is read. Scopes are entered in any order, so a
    /// read can come before the definition.
    sources: HashMap<ColumnId, Vec<Step<'a>>>,
    visited_ctes: HashSet<CteId>,
    work: Vec<Step<'a>>,
}

impl<'a> Reads<'a> {
    fn column(&mut self, id: ColumnId) {
        if self.columns.insert(id)
            && let Some(sources) = self.sources.remove(&id)
        {
            self.work.extend(sources);
        }
    }

    fn fields(&mut self, fields: &[AnalyzedOutputField]) {
        for field in fields {
            self.column(field.column_id);
        }
    }

    fn expressions(&mut self, exprs: impl IntoIterator<Item = &'a TypedExpr>) {
        self.work.extend(exprs.into_iter().map(Step::Expression));
    }

    fn define(&mut self, id: ColumnId, source: Step<'a>) {
        if self.columns.contains(&id) {
            self.work.push(source);
        } else {
            self.sources.entry(id).or_default().push(source);
        }
    }

    /// Plan construction checks that both sides have the same width.
    fn define_by_position(
        &mut self,
        outputs: &[AnalyzedOutputField],
        sources: &[AnalyzedOutputField],
    ) {
        for (output, source) in outputs.iter().zip(sources) {
            self.define(output.column_id, Step::Column(source.column_id));
        }
    }

    fn query(&mut self, query: &'a ResolvedQuery) {
        let ResolvedQuery {
            body,
            order_by,
            redundant_order_by,
            limit: _,
            with_ties: _,
            offset: _,
            output_columns,
            // A definition is entered from its references.
            local_cte_ids: _,
        } = query;
        if !(*redundant_order_by && self.skip_redundant_sort) {
            for item in order_by {
                match &item.key {
                    QuerySortKey::Output(position) => {
                        self.column(output_columns[*position].column_id);
                    }
                    QuerySortKey::Computed(expr) => self.work.push(Step::Expression(expr)),
                }
            }
        }
        match body {
            QueryBody::Select(select) => self.select(select),
            QueryBody::SetOperation(ResolvedSetOp {
                kind,
                all,
                corresponding: _,
                right_recursion_probe_depth,
                left,
                right,
            }) => {
                // Every other operation compares or counts whole rows.
                let concatenates =
                    *kind == SetOpKind::Union && *all && right_recursion_probe_depth.is_none();
                for side in [left, right] {
                    let side: &'a ResolvedQuery = side;
                    self.work.push(Step::Query(side));
                    if concatenates {
                        self.define_by_position(output_columns, &side.output_columns);
                    } else {
                        self.fields(&side.output_columns);
                    }
                }
            }
            QueryBody::Values(ResolvedValues {
                rows,
                output_columns: _,
            }) => self.expressions(rows.iter().flatten()),
        }
    }

    fn select(&mut self, select: &'a ResolvedSelect) {
        let ResolvedSelect {
            from,
            filter,
            group_by,
            having,
            projection,
            has_aggregation: _,
            distinct,
            repeat,
            subqueries,
        } = select;
        self.work.extend(from.as_ref().map(Step::Relation));
        self.expressions(filter.iter().chain(group_by).chain(having));
        if let Some(repeat) = repeat {
            for id in repeat
                .repeat_column_ref_ids
                .iter()
                .chain(&repeat.grouping_fn_arg_ids)
                .flatten()
                .chain(&repeat.all_rollup_column_ids)
            {
                self.column(*id);
            }
        }
        for item in projection {
            // The policy checks of INSERT are SELECT items that no query names.
            if *distinct || any_expression(&item.expr, &is_assertion_call) {
                self.column(item.output_column_id);
            }
            self.define(item.output_column_id, Step::Expression(&item.expr));
        }
        self.occurrences(subqueries);
    }

    fn occurrences(&mut self, occurrences: &'a [BoundSubquery]) {
        for occurrence in occurrences {
            let output = occurrence.output_column.column_id;
            self.define(output, Step::Subquery(occurrence));
            // Other expressions of the block can read these columns.
            for (id, field) in &occurrence.aliases {
                self.define(*id, Step::Column(field.column_id));
            }
            if let SubqueryOperation::Compare(comparison) = &occurrence.operation
                && let Some(shared) = &comparison.shared
            {
                self.define(shared.output_column_id, Step::Expression(&shared.expr));
            }
        }
    }

    fn subquery(&mut self, occurrence: &'a BoundSubquery) {
        let BoundSubquery {
            origin: _,
            update_target: _,
            output_column: _,
            inner,
            aliases: _,
            // `inner` holds the expressions that read them.
            outer_columns: _,
            bindings,
            operation,
        } = occurrence;
        self.work.push(Step::Query(inner));
        self.expressions(bindings.iter().map(|lateral| &lateral.row_key));
        self.expressions(occurrence.probe());
        match operation {
            SubqueryOperation::Scalar { result: _, text: _ } => self.fields(&inner.output_columns),
            // Only the presence of a row counts.
            SubqueryOperation::Exists { count: _ } => {}
            SubqueryOperation::Compare(comparison) => {
                let SetComparison {
                    shared: _,
                    probe,
                    probe_column: _,
                    reference,
                    reference_column: _,
                    // It reads the two values above under their own columns.
                    reduction: _,
                } = &**comparison;
                self.expressions([probe, reference]);
                self.fields(&inner.output_columns);
            }
        }
    }

    fn relation(&mut self, relation: &'a Relation) -> Result<(), SqlCompileError> {
        match relation {
            Relation::SystemTable { .. }
            | Relation::Scan(_)
            | Relation::IcebergMetadataScan(_)
            | Relation::IcebergDeltaScan(_)
            | Relation::GenerateSeries(_) => {}
            Relation::Subquery {
                query,
                alias: _,
                output_columns,
            } => {
                self.work.push(Step::Query(query));
                self.define_by_position(output_columns, &query.output_columns);
            }
            Relation::Join(join) => {
                let JoinRelation {
                    subqueries,
                    naa_author,
                    left,
                    right,
                    join_type: _,
                    condition,
                    using,
                    lateral,
                    nearest,
                } = &**join;
                self.work
                    .extend([Step::Relation(left), Step::Relation(right)]);
                self.occurrences(subqueries);
                self.expressions(condition);
                if let Some(author) = naa_author {
                    self.expressions(author.eligibility.iter().chain([&author.comparison]));
                }
                for column in using {
                    self.column(column.left);
                    self.column(column.right);
                    self.work.push(Step::Expression(&column.value));
                }
                self.expressions(lateral.iter().map(|lateral| &lateral.row_key));
                if let Some(nearest) = nearest {
                    self.expressions([&nearest.key, &nearest.bindings.row_key]);
                }
            }
            Relation::Sampled(sampled) => {
                let SampledRelation { input, filter } = &**sampled;
                self.work
                    .extend([Step::Relation(input), Step::Expression(filter)]);
            }
            Relation::RowPattern(pattern) => {
                let RowPatternRelation {
                    input,
                    spec,
                    measure_columns: _,
                } = &**pattern;
                self.work.push(Step::Relation(input));
                self.expressions(&spec.partition_by);
                self.expressions(spec.order_by.iter().map(|key| &key.expr));
                // Conditions, measures and aggregate calls reach the input only
                // through these.
                for id in spec.read_sources() {
                    self.column(id);
                }
            }
            Relation::Unnest(unnest) => {
                let UnnestRelation {
                    input_subqueries,
                    ordinality: _,
                    args,
                    binding: _,
                    output_columns: _,
                    alias: _,
                    computed,
                } = unnest;
                self.occurrences(input_subqueries);
                self.expressions(args);
                self.expressions(unnest.computed_items().map(|item| &item.expr));
                if let Some(computed) = computed {
                    self.expressions(computed.nested.iter().map(|level| &level.array));
                }
            }
            Relation::CTEConsume {
                cte_id,
                alias: _,
                output_columns,
                producer_column_ids,
            } => {
                for (output, producer) in output_columns.iter().zip(producer_column_ids) {
                    self.define(output.column_id, Step::Column(*producer));
                }
                self.cte(*cte_id)?;
            }
        }
        Ok(())
    }

    fn cte(&mut self, id: CteId) -> Result<(), SqlCompileError> {
        if !self.visited_ctes.insert(id) {
            return Ok(());
        }
        let ctes = self.ctes;
        let entry = ctes
            .get(id)
            .ok_or_else(|| format!("missing CTE entry for id {id}"))?;
        let query = &entry.resolved_query;
        self.work.push(Step::Query(query));
        self.define_by_position(&entry.output_columns, &query.output_columns);
        match entry.kind {
            CteDefinitionKind::Named | CteDefinitionKind::Correlated => {}
            // A round of a recursive query decides whether the next one runs.
            CteDefinitionKind::IndependentRecursiveInput
            | CteDefinitionKind::RepeatableRecursiveInput => self.fields(&entry.output_columns),
        }
        Ok(())
    }
}

fn is_assertion_call(expr: &TypedExpr) -> bool {
    matches!(&expr.kind, ExprKind::FunctionCall { binding, .. }
        if crate::functions::is_assertion(binding.function_id.as_str()))
}
