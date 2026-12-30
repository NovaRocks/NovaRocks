// SPDX-License-Identifier: Apache-2.0

//! Materialize WHEN selection before evaluating any assignment. Keep the
//! analyzed ColumnIds through the inner project, including masked inputs.
use crate::analysis::{
    AnalyzedOutputField, AnalyzedProjectItem, ExprKind, QueryBody, ResolvedQuery, TypedExpr,
    walk::{Visit, try_walk_expression},
};
use crate::analyze_error::AnalyzeError;
use crate::analyzer::AnalyzerContext;
use crate::planning::dml::{DmlMatchLayout, DmlMergeClause};
use novarocks_connector_types::ConnectorRowMutationEffect as Effect;
use novarocks_sql_parser::{
    SYNTHETIC,
    ast::{self, AstBox},
    build,
};
use std::collections::{HashMap, HashSet};

pub(super) struct MergeInputs {
    pub(super) assignments: HashMap<usize, (TypedExpr, TypedExpr)>,
    pub(super) lineage: Option<(usize, TypedExpr)>,
    primary: Option<TypedExpr>,
}

pub(super) fn guarded(condition: TypedExpr, value: TypedExpr) -> Result<TypedExpr, AnalyzeError> {
    let value_type = value
        .value_type
        .with_nullable(true)
        .map_err(|e| AnalyzeError::internal(e.to_string()))?;
    Ok(TypedExpr {
        kind: ExprKind::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(condition, value)].into(),
            else_expr: None,
        },
        value_type,
    })
}

fn reference(name: &str) -> ast::Expr {
    build::identifier(build::ident(name, false))
}
fn equal(value: ast::Expr, n: i64) -> ast::Expr {
    build::comparison(value, ast::ComparisonOperator::Equal, build::integer(n))
}
fn function(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    build::function(
        build::object_name(vec![build::ident(name, false)]).expect("one function name"),
        args,
    )
}

fn over_target(name: &str, args: Vec<ast::Expr>, ordered: bool, has_insert: bool) -> ast::Expr {
    let mut expression = function(name, args);
    let ast::Expr::FunctionCall(call) = &mut expression else {
        unreachable!()
    };
    let mut keys = vec![reference("file_key"), reference("position_key")];
    if has_insert {
        // Only matched rows consume the window results. Spread the NULL
        // locators without assigning a synthetic identity to insertions.
        keys.push(
            build::case_when(
                vec![(
                    build::is_null(reference("file_key"), false),
                    function("random", vec![]),
                )],
                None,
            )
            .expect("one branch"),
        );
    }
    call.window = Some(ast::Window::Specification(AstBox::new(
        ast::WindowSpecification {
            existing_window_name: None,
            partition_by: keys.into(),
            order_by: ordered.then(|| ast::OrderBy {
                items: vec![ast::SortItem {
                    sort_key: reference("selected"),
                    ordering: ast::SortOrdering::Descending,
                    null_ordering: ast::NullOrdering::Last,
                    span: SYNTHETIC,
                }]
                .into(),
                span: SYNTHETIC,
            }),
            window_frame: None,
            span: SYNTHETIC,
        },
    )));
    expression
}

impl AnalyzerContext<'_> {
    // Design: ADR-0458 (docs/adr/ADR-0458-route-ordered-merge-actions-by-target-position.md)
    pub(super) fn merge_inputs(
        &self,
        query: &ResolvedQuery,
        layout: &DmlMatchLayout,
        clauses: &[DmlMergeClause],
        send_old_row: bool,
    ) -> Result<MergeInputs, AnalyzeError> {
        let QueryBody::Select(select) = &query.body else {
            return Err(AnalyzeError::internal("MERGE requires a match SELECT"));
        };
        let mut scope = self.new_scope();
        let mut add = |name: &str, ordinal: usize| -> Result<(), AnalyzeError> {
            let field = query
                .output_columns
                .get(ordinal)
                .ok_or_else(|| AnalyzeError::internal("MERGE match occurrence is missing"))?;
            scope.add_column_with_id(None, name, field.column_id, field.value_type.clone());
            Ok(())
        };
        if send_old_row {
            add("file_key", layout.file)?;
            add("position_key", layout.position)?;
        }
        add(
            "selected",
            layout
                .action
                .ok_or_else(|| AnalyzeError::internal("MERGE selected clause is missing"))?,
        )?;
        if let Some(index) = layout.row_id {
            add("identity_key", index)?;
        }
        let mut assignments = HashMap::new();
        let mut updates = Vec::new();
        let mut matched = 0;
        for (index, clause) in clauses.iter().enumerate() {
            self.check_control()?;
            let ordinal = i64::try_from(index + 1)
                .map_err(|_| AnalyzeError::internal("MERGE ordinal overflow"))?;
            let test = equal(reference("selected"), ordinal);
            let condition = self.analyze_expr(&test, &scope)?;
            if clause.effect != Effect::Insert {
                matched += 1;
            }
            if clause.effect == Effect::Replace {
                updates.push((test, build::integer(1)));
            }
            for &(_, slot) in &clause.values {
                self.check_control()?;
                let rhs = select
                    .projection
                    .get(slot)
                    .ok_or_else(|| AnalyzeError::internal("MERGE value occurrence is missing"))?;
                assignments.insert(slot, (condition.clone(), rhs.expr.clone()));
            }
        }
        let has_insert = matched < clauses.len();
        let primary = if send_old_row && matched > 1 {
            Some(self.analyze_expr(
                &equal(over_target("row_number", Vec::new(), true, has_insert), 1),
                &scope,
            )?)
        } else {
            None
        };
        let lineage = if let Some(index) = layout.row_id
            && updates.len() > 1
        {
            let update = build::case_when(updates, None).expect("multiple UPDATE clauses");
            let count = over_target("count", vec![update], false, has_insert);
            let value = build::case_when(vec![(equal(count, 1), reference("identity_key"))], None)
                .expect("single UPDATE identity");
            Some((index, self.analyze_expr(&value, &scope)?))
        } else {
            None
        };
        Ok(MergeInputs {
            assignments,
            lineage,
            primary,
        })
    }
}

impl MergeInputs {
    pub(super) fn nest(
        self,
        ctx: &AnalyzerContext<'_>,
        query: &mut ResolvedQuery,
        outer: &mut Vec<AnalyzedProjectItem>,
        outputs: &mut Vec<AnalyzedOutputField>,
    ) -> Result<(), AnalyzeError> {
        let QueryBody::Select(select) = &mut query.body else {
            return Err(AnalyzeError::internal("MERGE requires a match SELECT"));
        };
        let mut seen = HashSet::new();
        let mut fields = Vec::new();
        let mut projection = Vec::new();
        for (ordinal, (field, item)) in std::mem::take(&mut query.output_columns)
            .into_iter()
            .zip(std::mem::take(&mut select.projection))
            .enumerate()
        {
            ctx.check_control()?;
            if self.assignments.contains_key(&ordinal) {
                try_walk_expression(&item.expr, &mut |expr| -> Result<_, AnalyzeError> {
                    ctx.check_control()?;
                    if let ExprKind::ColumnRef {
                        column_id, column, ..
                    } = &expr.kind
                        && seen.insert(*column_id)
                    {
                        fields.push(AnalyzedOutputField {
                            column_id: *column_id,
                            name: column.clone(),
                            field_name: None,
                            aliased: false,
                            value_type: expr.value_type.clone(),
                            is_internal: true,
                        });
                        projection.push(AnalyzedProjectItem {
                            expr: expr.clone(),
                            output_name: column.clone(),
                            output_column_id: *column_id,
                        });
                    }
                    Ok(Visit::Continue)
                })?;
            } else {
                seen.insert(field.column_id);
                fields.push(field);
                projection.push(item);
            }
        }
        select.projection = projection;
        query.output_columns = fields;
        if let Some(expr) = self.primary {
            let name = "__nr_send_old";
            let column_id = ctx.alloc_column_id(None, name.to_owned(), expr.value_type.clone());
            outputs.push(AnalyzedOutputField {
                column_id,
                name: name.into(),
                field_name: None,
                aliased: false,
                value_type: expr.value_type.clone(),
                is_internal: true,
            });
            outer.push(AnalyzedProjectItem {
                expr,
                output_name: name.into(),
                output_column_id: column_id,
            });
        }
        Ok(())
    }
}
