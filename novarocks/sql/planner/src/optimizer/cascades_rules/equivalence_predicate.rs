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

//! Inner join equivalence predicate propagation.

use crate::column_id::ColumnId;
use crate::common::{JoinKind, OutputColumn};
use crate::optimizer::binder::Binding;
use crate::optimizer::logical_props::{
    collect_literal_equalities, collect_strict_column_equalities, combine_with_and,
    literal_equal_observed, make_eq_literal_predicate,
};
use crate::optimizer::memo::{GroupId, LogicalProperties, MExpr, Memo};
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::ScalarId;
use std::collections::{HashMap, HashSet};

pub(crate) struct InnerJoinEquivalencePredicateRule;

impl Rule for InnerJoinEquivalencePredicateRule {
    fn name(&self) -> &str {
        "JoinPredicateMoveAround"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(
            op,
            Operator::LogicalJoin(LogicalJoinOp {
                join_type: JoinKind::Inner,
                ..
            })
        )
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalJoin(join) = &expr.op else {
            return Ok(Vec::new());
        };
        if join.join_type != JoinKind::Inner || expr.children.len() != 2 {
            return Ok(Vec::new());
        }

        let left_group = expr.children[0];
        let right_group = expr.children[1];
        apply_inner(join, left_group, right_group, memo, control)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Join,
            children: vec![Pattern::Leaf, Pattern::Leaf],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalJoin(join) = binding.op(memo, 0) else {
            return Ok(Vec::new());
        };
        if join.join_type != JoinKind::Inner {
            return Ok(Vec::new());
        }
        let children = binding.children(0);
        if children.len() != 2 {
            return Ok(Vec::new());
        }
        let left_group = children[0];
        let right_group = children[1];
        let join = join.clone();
        apply_inner(&join, left_group, right_group, memo, control)
    }
}

fn columns_by_id(columns: &[OutputColumn]) -> HashMap<ColumnId, OutputColumn> {
    columns
        .iter()
        .filter(|column| column.column_id != ColumnId::UNSET)
        .map(|column| (column.column_id, column.clone()))
        .collect()
}

fn expand_literals_with_equivalence(
    props: &LogicalProperties,
    literal_by_column: &mut HashMap<ColumnId, ScalarId>,
) {
    let mut additions = Vec::new();
    for class in props.equivalence_classes.classes() {
        let literal = class
            .iter()
            .find_map(|column_id| literal_by_column.get(&column_id).copied());
        if let Some(literal) = literal {
            for column_id in class.iter() {
                additions.push((column_id, literal));
            }
        }
    }
    for (column_id, literal) in additions {
        literal_by_column.entry(column_id).or_insert(literal);
    }
}

fn join_column_pairs(memo: &Memo, join: &LogicalJoinOp) -> Vec<(ColumnId, ColumnId)> {
    join.condition
        .as_ref()
        .map(|condition| collect_strict_column_equalities(&memo.scalars, *condition))
        .unwrap_or_default()
}

fn literal_equalities_from_join(memo: &Memo, join: &LogicalJoinOp) -> Vec<(ColumnId, ScalarId)> {
    join.condition
        .as_ref()
        .map(|condition| collect_literal_equalities(&memo.scalars, *condition))
        .map(|equalities| {
            equalities
                .into_iter()
                .map(|eq| (eq.column_id, eq.literal))
                .collect()
        })
        .unwrap_or_default()
}

fn literal_equalities_from_group(memo: &Memo, group_id: GroupId) -> Vec<(ColumnId, ScalarId)> {
    let mut visited = HashSet::new();
    literal_equalities_from_group_inner(memo, group_id, &mut visited)
}

fn literal_equalities_from_group_inner(
    memo: &Memo,
    group_id: GroupId,
    visited: &mut HashSet<GroupId>,
) -> Vec<(ColumnId, ScalarId)> {
    if !visited.insert(group_id) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let Some(group) = memo.groups.get(group_id) else {
        return out;
    };
    for expr in &group.logical_exprs {
        match &expr.op {
            Operator::LogicalFilter(filter) => {
                out.extend(
                    collect_literal_equalities(&memo.scalars, filter.predicate)
                        .into_iter()
                        .map(|eq| (eq.column_id, eq.literal)),
                );
                for child in &expr.children {
                    out.extend(literal_equalities_from_group_inner(memo, *child, visited));
                }
            }
            Operator::LogicalScan(scan) => {
                for predicate in &scan.predicates {
                    out.extend(
                        collect_literal_equalities(&memo.scalars, *predicate)
                            .into_iter()
                            .map(|eq| (eq.column_id, eq.literal)),
                    );
                }
            }
            Operator::LogicalJoin(join)
                if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
            {
                if let Some(condition) = &join.condition {
                    out.extend(
                        collect_literal_equalities(&memo.scalars, *condition)
                            .into_iter()
                            .map(|eq| (eq.column_id, eq.literal)),
                    );
                }
                for child in &expr.children {
                    out.extend(literal_equalities_from_group_inner(memo, *child, visited));
                }
            }
            _ => {}
        }
    }
    out
}

fn orient_pair(
    left: ColumnId,
    right: ColumnId,
    left_columns: &HashMap<ColumnId, OutputColumn>,
    right_columns: &HashMap<ColumnId, OutputColumn>,
) -> Option<(ColumnId, ColumnId)> {
    if left_columns.contains_key(&left) && right_columns.contains_key(&right) {
        Some((left, right))
    } else if left_columns.contains_key(&right) && right_columns.contains_key(&left) {
        Some((right, left))
    } else {
        None
    }
}

fn has_literal_equality_in_side(
    memo: &Memo,
    group_id: GroupId,
    join_literals: &[(ColumnId, ScalarId)],
    column_id: ColumnId,
    literal: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = (|| {
        // Preserve join-literal order and its first-match short circuit.
        for (existing_column, existing_literal) in join_literals {
            let same_column = *existing_column == column_id;
            work.step()?;
            if same_column {
                work.flush()?;
                if literal_equal_observed(
                    &memo.scalars,
                    *existing_literal,
                    &memo.scalars,
                    literal,
                    work.control(),
                )? {
                    return Ok(true);
                }
            }
        }
        let props = memo
            .groups
            .get(group_id)
            .and_then(|group| group.logical_props.as_ref());
        // Existing memo/relationship collection is an opaque source walk.
        work.flush()?;
        let equalities = literal_equalities_from_group(memo, group_id);
        work.flush()?;
        for (existing_column, existing_literal) in equalities {
            let same_or_equivalent = existing_column == column_id
                || props
                    .and_then(|props| props.equivalence_classes.class_containing(column_id))
                    .is_some_and(|class| class.contains(existing_column));
            work.step()?;
            if same_or_equivalent {
                work.flush()?;
                if literal_equal_observed(
                    &memo.scalars,
                    existing_literal,
                    &memo.scalars,
                    literal,
                    work.control(),
                )? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

fn add_filter_group(
    memo: &mut Memo,
    child_group: GroupId,
    predicates: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<GroupId, crate::compiler::SqlCompileError> {
    let predicate = combine_with_and(&mut memo.scalars, predicates, control)?
        .expect("filter group needs at least one predicate");
    let filter_expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalFilter(FilterOp { predicate }),
        children: vec![child_group],
    };
    let new_group = memo.new_group(filter_expr);
    if let Some(child_props) = memo.groups[child_group].logical_props.as_ref() {
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::Validate,
        )?;
        let mut stats = crate::optimizer::stats::filter_statistics(
            &memo.scalars,
            child_props.statistics(),
            &[predicate],
            &mut work,
        )?;
        work.finish()?;
        stats.output_row_count = (child_props.row_count * 0.1).max(1.);
        stats.row_count_confidence = crate::optimizer::statistics::Confidence::Estimated;
        let props = crate::optimizer::logical_props::derive_for_group(
            memo,
            new_group,
            child_props.output_columns.clone(),
            stats,
        );
        memo.groups[new_group].logical_props = Some(props);
    }
    Ok(new_group)
}

/// Shared body of `apply` and `apply_bound`: given the join op and the two
/// child group ids, synthesize filter groups and return the new join expression.
fn apply_inner(
    join: &LogicalJoinOp,
    left_group: GroupId,
    right_group: GroupId,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    if join
        .condition
        .is_some_and(|condition| !super::implement::safe_key_operand(&memo.scalars, condition))
    {
        return Ok(Vec::new());
    }
    let Some(left_props) = memo.groups[left_group].logical_props.clone() else {
        return Ok(Vec::new());
    };
    let Some(right_props) = memo.groups[right_group].logical_props.clone() else {
        return Ok(Vec::new());
    };

    let left_columns = columns_by_id(&left_props.output_columns);
    let right_columns = columns_by_id(&right_props.output_columns);
    let mut literal_by_column = literal_equalities_from_join(memo, join)
        .into_iter()
        .chain(literal_equalities_from_group(memo, left_group))
        .chain(literal_equalities_from_group(memo, right_group))
        .collect::<HashMap<ColumnId, ScalarId>>();
    expand_literals_with_equivalence(&left_props, &mut literal_by_column);
    expand_literals_with_equivalence(&right_props, &mut literal_by_column);

    let join_literals = literal_equalities_from_join(memo, join);
    let functions = memo.function_catalog().snapshot();
    let mut left_new = Vec::new();
    let mut right_new = Vec::new();
    for (raw_left, raw_right) in join_column_pairs(memo, join) {
        let Some((left_id, right_id)) =
            orient_pair(raw_left, raw_right, &left_columns, &right_columns)
        else {
            continue;
        };

        if let Some(literal) = literal_by_column.get(&left_id).cloned()
            && !has_literal_equality_in_side(
                memo,
                right_group,
                &join_literals,
                right_id,
                literal,
                control,
            )?
            && let Some(column) = right_columns.get(&right_id)
        {
            right_new.push(make_eq_literal_predicate(
                functions.as_ref(),
                &mut memo.scalars,
                column,
                literal,
                control,
            )?);
        }
        if let Some(literal) = literal_by_column.get(&right_id).cloned()
            && !has_literal_equality_in_side(
                memo,
                left_group,
                &join_literals,
                left_id,
                literal,
                control,
            )?
            && let Some(column) = left_columns.get(&left_id)
        {
            left_new.push(make_eq_literal_predicate(
                functions.as_ref(),
                &mut memo.scalars,
                column,
                literal,
                control,
            )?);
        }
    }

    if left_new.is_empty() && right_new.is_empty() {
        return Ok(Vec::new());
    }

    let new_left = if left_new.is_empty() {
        left_group
    } else {
        add_filter_group(memo, left_group, left_new, control)?
    };
    let new_right = if right_new.is_empty() {
        right_group
    } else {
        add_filter_group(memo, right_group, right_new, control)?
    };

    Ok(vec![NewExpr {
        op: Operator::LogicalJoin(join.clone()),
        children: vec![new_left, new_right],
    }])
}

#[cfg(test)]
mod tests;
