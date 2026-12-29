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

//! GROUP BY with grouping sets, following Trino: every element contributes
//! some sets, and the query groups by each combination of one set per element.
//! Keys are the values they bind to, so an alias, an ordinal and a qualified
//! name of one column are one key.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;

use novarocks_sql_parser::ast::{self, GroupingSetsKind};

use super::{AnalyzerContext, ExprKind, TypedExpr, expr_syntax_key, semantic_comparison_error};
use crate::analysis::RepeatInfo;
use crate::analysis::expr_identity::{expression_is_deterministic, typed_expr_semantically_eq};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

/// Trino's default for `max_grouping_sets`.
const MAX_GROUPING_SETS: i32 = 2048;

/// The authored elements before any key is bound.
#[derive(Clone, Debug)]
pub(super) struct GroupingSpec<'s> {
    clause: &'s ast::GroupBy,
    /// Every key occurrence, in the order that the clause writes them.
    pub(super) keys: Vec<GroupingKey<'s>>,
    elements: Vec<GroupingFactor>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct GroupingKey<'s> {
    pub(super) syntax: &'s ast::Expr,
    /// GROUPING SETS, ROLLUP and CUBE take neither ordinals nor expressions.
    pub(super) column_only: bool,
}

#[derive(Clone, Debug)]
struct GroupingFactor {
    kind: GroupingSetsKind,
    /// The occurrences of each written set.
    sets: Vec<Range<usize>>,
}

/// The distinct keys of a clause and the sets that select from them.
pub(super) struct GroupingSets {
    pub(super) keys: Vec<TypedExpr>,
    /// A distinct name for each key.
    pub(super) names: Vec<String>,
    pub(super) sets: Vec<Vec<usize>>,
}

impl GroupingSets {
    /// Logical planning binds the names to the columns that Repeat reads.
    pub(super) fn into_repeat(self) -> RepeatInfo {
        let names = &self.names;
        RepeatInfo {
            repeat_column_ref_list: self
                .sets
                .iter()
                .map(|set| set.iter().map(|&key| names[key].clone()).collect())
                .collect(),
            repeat_column_ref_ids: Vec::new(),
            all_rollup_columns: self.names,
            all_rollup_column_ids: Vec::new(),
            grouping_fn_args: Vec::new(),
            grouping_fn_arg_ids: Vec::new(),
            grouping_fn_ids: Vec::new(),
        }
    }
}

impl<'s> GroupingSpec<'s> {
    /// None when plain grouping keys describe the whole clause.
    pub(super) fn from_clause(
        group_by: &'s Option<ast::GroupBy>,
    ) -> Result<Option<Self>, AnalyzeError> {
        let Some(clause) = group_by else {
            return Ok(None);
        };
        if super::is_auto_group_by(group_by)
            || super::simple_group_by_expressions(group_by).is_some()
        {
            return Ok(None);
        }
        if clause.elements.is_empty() {
            return Err(AnalyzeError::unsupported_expression(
                "GROUP BY requires at least one grouping element",
                clause.span,
            ));
        }
        let mut keys = Vec::new();
        let mut add = |columns: &'s [ast::Expr], column_only| {
            let start = keys.len();
            keys.extend(columns.iter().map(|syntax| GroupingKey {
                syntax,
                column_only,
            }));
            start..keys.len()
        };
        let mut elements = Vec::with_capacity(clause.elements.len());
        for element in &clause.elements {
            elements.push(match element {
                ast::GroupingElement::Simple(simple) => GroupingFactor {
                    kind: GroupingSetsKind::Explicit,
                    sets: vec![add(&simple.columns, false)],
                },
                ast::GroupingElement::Sets(sets) => GroupingFactor {
                    kind: sets.kind,
                    sets: sets.sets.iter().map(|set| add(set, true)).collect(),
                },
                ast::GroupingElement::Auto(auto) => {
                    return Err(AnalyzeError::unsupported_expression(
                        "GROUP BY AUTO cannot be combined with other grouping elements",
                        auto.span,
                    ));
                }
            });
        }
        Ok(Some(Self {
            clause,
            keys,
            elements,
        }))
    }

    /// Trino bounds the written combinations, before it removes any duplicate.
    pub(super) fn check_count(&self) -> Result<(), AnalyzeError> {
        let mut total = 1_i32;
        for element in &self.elements {
            let written = i32::try_from(element.sets.len()).ok();
            let sets = match element.kind {
                GroupingSetsKind::Explicit => written,
                GroupingSetsKind::Rollup => written.and_then(|sets| sets.checked_add(1)),
                GroupingSetsKind::Cube => written.filter(|sets| *sets <= 30).map(|sets| 1 << sets),
            };
            let error = |count: String| {
                AnalyzeError::at(
                    AnalyzeErrorKind::TooManyGroupingSets,
                    format!(
                        "GROUP BY has {count} grouping sets but can contain at most {MAX_GROUPING_SETS}"
                    ),
                    self.clause.span,
                )
            };
            total = sets
                .and_then(|sets| total.checked_mul(sets))
                .ok_or_else(|| error(format!("more than {}", i32::MAX)))?;
            if total > MAX_GROUPING_SETS {
                return Err(error(total.to_string()));
            }
        }
        Ok(())
    }
}

impl AnalyzerContext<'_> {
    /// `keys` binds each occurrence of the clause.
    pub(super) fn expand_grouping_sets(
        &self,
        spec: &GroupingSpec<'_>,
        occurrences: Vec<TypedExpr>,
    ) -> Result<GroupingSets, AnalyzeError> {
        let mut keys: Vec<TypedExpr> = Vec::new();
        let mut names = Vec::new();
        let mut taken = HashSet::new();
        let mut identities = Vec::with_capacity(occurrences.len());
        for (occurrence, key) in spec.keys.iter().zip(occurrences) {
            let mut identity = None;
            for (index, known) in keys.iter().enumerate() {
                self.check_control()?;
                if self.is_same_grouping_key(known, &key)? {
                    identity = Some(index);
                    break;
                }
            }
            identities.push(match identity {
                Some(index) => index,
                None => {
                    let syntax = expr_syntax_key(occurrence.syntax)?;
                    // Equal text can still name two keys, such as two draws
                    // of random(). Logical planning ignores the case of names.
                    let mut name = syntax;
                    while !taken.insert(name.to_ascii_lowercase()) {
                        name.push('#');
                    }
                    names.push(name);
                    keys.push(key);
                    keys.len() - 1
                }
            });
        }

        let mut sets = vec![BTreeSet::new()];
        for element in &spec.elements {
            let factor = element.expand(&identities);
            let mut product = Vec::with_capacity(sets.len() * factor.len());
            for left in &sets {
                self.check_control()?;
                product.extend(factor.iter().map(|right| left | right));
            }
            sets = product;
        }
        if spec.clause.distinct {
            let mut seen = HashSet::new();
            sets.retain(|set| seen.insert(set.clone()));
        }
        Ok(GroupingSets {
            keys,
            names,
            sets: sets
                .into_iter()
                .map(|set| set.into_iter().collect())
                .collect(),
        })
    }

    /// Whether two grouping expressions hold one value on every row.
    pub(super) fn is_same_grouping_key(
        &self,
        left: &TypedExpr,
        right: &TypedExpr,
    ) -> Result<bool, AnalyzeError> {
        if let (
            ExprKind::ColumnRef {
                column_id: left, ..
            },
            ExprKind::ColumnRef {
                column_id: right, ..
            },
        ) = (&left.kind, &right.kind)
        {
            return Ok(left == right);
        }
        Ok(typed_expr_semantically_eq(left, right, self.control)
            .map_err(semantic_comparison_error)?
            && expression_is_deterministic(left, self.control)
                .map_err(semantic_comparison_error)?)
    }

    /// Trino accepts only columns inside GROUPING SETS, ROLLUP and CUBE. A
    /// name always is one, even if USING computes its value. A dereference can
    /// also read a field of a row.
    pub(super) fn check_grouping_column(
        &self,
        syntax: &ast::Expr,
        bound: &TypedExpr,
    ) -> Result<(), AnalyzeError> {
        let column = match syntax {
            ast::Expr::Identifier(_) => true,
            ast::Expr::Dereference(_) => matches!(bound.kind, ExprKind::ColumnRef { .. }),
            _ => false,
        };
        if column {
            return Ok(());
        }
        let text = novarocks_sql_parser::printer::print_expression(syntax).map_err(|error| {
            AnalyzeError::unsupported_expression(error.to_string(), syntax.span())
        })?;
        Err(AnalyzeError::at(
            AnalyzeErrorKind::InvalidColumnReference,
            format!("GROUP BY expression must be a column reference: {text}"),
            syntax.span(),
        ))
    }
}

impl GroupingFactor {
    fn expand(&self, identities: &[usize]) -> Vec<BTreeSet<usize>> {
        let written = self.sets.iter().map(|set| {
            identities[set.clone()]
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
        });
        match self.kind {
            GroupingSetsKind::Explicit => written.collect(),
            // Each prefix counts, also when a repeated column adds nothing.
            GroupingSetsKind::Rollup => {
                let mut prefixes = vec![BTreeSet::new()];
                for set in written {
                    prefixes.push(&prefixes[prefixes.len() - 1] | &set);
                }
                prefixes.reverse();
                prefixes
            }
            // A cube is the power set of its distinct members.
            GroupingSetsKind::Cube => {
                let mut members: Vec<BTreeSet<usize>> = Vec::new();
                for set in written {
                    if !members.contains(&set) {
                        members.push(set);
                    }
                }
                (0..1_usize << members.len())
                    .rev()
                    .map(|mask| {
                        members
                            .iter()
                            .enumerate()
                            .filter(|(index, _)| mask & (1 << index) != 0)
                            .flat_map(|(_, set)| set.iter().copied())
                            .collect()
                    })
                    .collect()
            }
        }
    }
}
