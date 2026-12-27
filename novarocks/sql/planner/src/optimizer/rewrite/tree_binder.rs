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

//! Tree-side declarative Pattern matcher.
//!
//! The tree rewrite driver uses this matcher as a structural pre-gate before
//! calling each rule's field-level `matches` method. The migration invariants
//! are:
//! - driver traversal and fixed-point order stay unchanged;
//! - default `Pattern::Leaf` is a root wildcard, so holdout rules keep their
//!   legacy imperative matching behavior;
//! - for migrated rules, structural `pattern` matching plus field-level
//!   `matches` is equivalent to the old monolithic `matches` predicate;
//! - `apply` remains the semantic rewrite boundary and is not interpreted by
//!   the binder;
//! - `first_match_only` is degenerate on concrete trees because one node can
//!   produce at most one binding.
//!
//! Unlike the memo binder, an `OptExpr` child is one concrete subtree, so a
//! successful match produces at most one binding.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{Pattern, op_kind};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

/// A successful tree pattern match.
///
/// `interiors` contains only nodes matched by `Pattern::Op`, stored in DFS
/// preorder. `Pattern::Leaf` and `Pattern::MultiLeaf` captures are not
/// represented here.
pub(crate) struct TreeBinding<'t> {
    root: &'t OptExpr,
    interiors: Vec<&'t OptExpr>,
}

impl<'t> TreeBinding<'t> {
    // These accessors support migrated rules and tests that need matched
    // interior nodes.
    /// Return the root expression matched by the pattern.
    #[allow(dead_code)]
    pub(crate) fn root(&self) -> &'t OptExpr {
        self.root
    }

    /// Return the operator for a matched `Pattern::Op` interior index.
    ///
    /// Panics if `i` is outside the matched interior list.
    #[allow(dead_code)]
    pub(crate) fn op(&self, i: usize) -> &'t Operator {
        &self.interiors[i].op
    }

    /// Return the node for a matched `Pattern::Op` interior index.
    ///
    /// Panics if `i` is outside the matched interior list.
    #[allow(dead_code)]
    pub(crate) fn node(&self, i: usize) -> &'t OptExpr {
        self.interiors[i]
    }

    /// Return the children for a matched `Pattern::Op` interior index.
    ///
    /// Panics if `i` is outside the matched interior list.
    #[allow(dead_code)]
    pub(crate) fn children(&self, i: usize) -> &'t [OptExpr] {
        &self.interiors[i].children
    }
}

#[allow(dead_code)]
pub(crate) fn bind_tree<'t>(
    pattern: &Pattern,
    expr: &'t OptExpr,
    control: &dyn PureCompileControl,
) -> Result<Option<TreeBinding<'t>>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = bind_tree_observed(pattern, expr, &mut work)?;
    work.finish()?;
    Ok(result)
}

/// Reuse the rewrite traversal's same-request observation owner. The caller
/// owns entry and finish; the successful binding retains only tree references.
pub(crate) fn bind_tree_observed<'t>(
    pattern: &Pattern,
    expr: &'t OptExpr,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<TreeBinding<'t>>, SqlCompileError> {
    let mut interiors = Vec::new();
    if !match_pattern(pattern, expr, &mut interiors, work)? {
        return Ok(None);
    }
    Ok(Some(TreeBinding {
        root: expr,
        interiors,
    }))
}

fn match_pattern<'t>(
    pattern: &Pattern,
    expr: &'t OptExpr,
    interiors: &mut Vec<&'t OptExpr>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    work.step()?;
    match pattern {
        Pattern::Leaf | Pattern::MultiLeaf => Ok(true),
        Pattern::Op { kind, children } => {
            if op_kind(&expr.op) != Some(*kind) {
                return Ok(false);
            }

            work.step()?;
            interiors.push(expr);
            match_children(children, &expr.children, interiors, work)
        }
    }
}

fn match_children<'t>(
    patterns: &[Pattern],
    child_exprs: &'t [OptExpr],
    interiors: &mut Vec<&'t OptExpr>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    work.step()?;
    let has_multi_leaf_tail = matches!(patterns.last(), Some(Pattern::MultiLeaf));
    let fixed_patterns = if has_multi_leaf_tail {
        &patterns[..patterns.len() - 1]
    } else {
        patterns
    };

    for pattern in fixed_patterns {
        work.step()?;
        if matches!(pattern, Pattern::MultiLeaf) {
            return Ok(false);
        }
    }

    if has_multi_leaf_tail {
        if child_exprs.len() < fixed_patterns.len() {
            return Ok(false);
        }
    } else if child_exprs.len() != fixed_patterns.len() {
        return Ok(false);
    }

    for (pattern, child_expr) in fixed_patterns.iter().zip(child_exprs.iter()) {
        work.step()?;
        if !match_pattern(pattern, child_expr, interiors, work)? {
            return Ok(false);
        }
    }

    Ok(true)
}

#[cfg(test)]
mod tests;
