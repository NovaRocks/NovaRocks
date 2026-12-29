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

//! How the nested paths of a JSON_TABLE combine.
//!
//! An omitted plan, PLAN DEFAULT and a specific plan all become one
//! combination tree. Its paths follow the plan's order, while columns keep
//! their declared positions through each path's declaration index.

use novarocks_function_types::json_path::{JsonPathNesting, JsonPathRows};
use novarocks_sql_parser::{Span, ast};

use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};

use super::super::json_path::{NestedPath, NestedPaths, canonical_name};
use super::item_invocation;

/// The root path's position. Nested paths follow in declaration order, each
/// before the paths nested in it.
pub(super) const ROOT: usize = 0;

/// The declared paths of a JSON_TABLE below its root.
pub(super) struct DeclaredPaths<'a> {
    nested: Vec<Declared<'a>>,
    /// The number of declared paths, including the root.
    pub count: usize,
}

struct Declared<'a> {
    position: usize,
    column: &'a ast::JsonTableNestedColumns,
    nested: Vec<Declared<'a>>,
}

impl<'a> DeclaredPaths<'a> {
    pub fn new(columns: &'a [ast::JsonTableColumn]) -> Self {
        let mut count = ROOT + 1;
        let nested = declare(columns, &mut count);
        Self { nested, count }
    }

    /// The combination of an omitted plan: OUTER and UNION at every level.
    pub fn default_plan(&self) -> Option<NestedPaths> {
        combine_declared(&self.nested, true, ast::JsonTableSiblingsPlanType::Union)
    }

    pub fn bind(&self, node: &ast::JsonTable) -> Result<Option<NestedPaths>, AnalyzeError> {
        match &node.plan {
            None => Ok(self.default_plan()),
            Some(ast::JsonTablePlan::Default(plan)) => {
                check_all_named(&self.nested)?;
                Ok(combine_declared(
                    &self.nested,
                    is_outer(plan.parent_child),
                    plan.siblings,
                ))
            }
            Some(ast::JsonTablePlan::Specific(plan)) => {
                let Some(name) = &node.path_invocation.path_name else {
                    return Err(missing_name(node.path_invocation.span));
                };
                let Some(root) = plan_name(plan) else {
                    return Err(invalid_plan(
                        "JSON_TABLE plan must either be a single path name or it must be rooted in parent-child relationship (OUTER or INNER)",
                        plan_span(plan),
                    ));
                };
                let span = plan_span(plan);
                check_names(
                    &[canonical_name(name)],
                    &[(canonical_name(root), plan)],
                    span,
                )?;
                check_nested(&self.nested, plan, span)?;
                bind_nested(&self.nested, plan)
            }
        }
    }
}

#[recursive::recursive]
fn declare<'a>(columns: &'a [ast::JsonTableColumn], count: &mut usize) -> Vec<Declared<'a>> {
    columns
        .iter()
        .filter_map(|column| match column {
            ast::JsonTableColumn::Nested(column) => {
                let position = *count;
                *count += 1;
                Some(Declared {
                    position,
                    column,
                    nested: declare(&column.columns, count),
                })
            }
            _ => None,
        })
        .collect()
}

fn nested_path(declared: &Declared<'_>, nested: Option<NestedPaths>) -> NestedPath {
    let column = declared.column;
    NestedPath {
        position: declared.position,
        invocation: item_invocation(column.json_path.clone(), column.span),
        nested,
    }
}

const fn is_outer(plan: ast::JsonTableParentChildPlanType) -> bool {
    matches!(plan, ast::JsonTableParentChildPlanType::Outer)
}

#[recursive::recursive]
fn combine_declared(
    declared: &[Declared<'_>],
    outer: bool,
    siblings: ast::JsonTableSiblingsPlanType,
) -> Option<NestedPaths> {
    if declared.is_empty() {
        return None;
    }
    let paths = declared
        .iter()
        .map(|path| nested_path(path, combine_declared(&path.nested, outer, siblings)))
        .collect();
    let members = declared.iter().map(|_| JsonPathRows::Path).collect();
    Some(NestedPaths {
        nesting: JsonPathNesting {
            outer,
            rows: combine(siblings, members),
        },
        paths,
    })
}

/// Group sibling rows. UNION and CROSS are associative, so a group directly
/// inside a group of its own kind joins that group.
fn combine(siblings: ast::JsonTableSiblingsPlanType, members: Vec<JsonPathRows>) -> JsonPathRows {
    use ast::JsonTableSiblingsPlanType::{Cross, Union};
    let mut group = Vec::with_capacity(members.len());
    for member in members {
        match (siblings, member) {
            (Union, JsonPathRows::Union(inner)) | (Cross, JsonPathRows::Cross(inner)) => {
                group.extend(inner);
            }
            (_, member) => group.push(member),
        }
    }
    if let [_] = group.as_slice() {
        return group.remove(0);
    }
    match siblings {
        Union => JsonPathRows::Union(group.into()),
        Cross => JsonPathRows::Cross(group.into()),
    }
}

/// Only nested paths need names under PLAN DEFAULT.
#[recursive::recursive]
fn check_all_named(declared: &[Declared<'_>]) -> Result<(), AnalyzeError> {
    if let Some(path) = declared.iter().find(|path| path.column.path_name.is_none()) {
        return Err(AnalyzeError::at(
            AnalyzeErrorKind::MissingPathName,
            "All nested JSON paths must be named when default plan is given",
            path.column.json_path.span,
        ));
    }
    declared
        .iter()
        .try_for_each(|path| check_all_named(&path.nested))
}

/// Check that `plan`, the plan of one path, names each path nested in it once.
#[recursive::recursive]
fn check_nested(
    declared: &[Declared<'_>],
    plan: &ast::JsonTableSpecificPlan,
    root: Span,
) -> Result<(), AnalyzeError> {
    let mut names = Vec::with_capacity(declared.len());
    for path in declared {
        let name = path.column.path_name.as_ref();
        let name = name.ok_or_else(|| missing_name(path.column.json_path.span))?;
        names.push(canonical_name(name));
    }
    let mut plans = Vec::new();
    if let ast::JsonTableSpecificPlan::ParentChild(plan) = plan {
        collect_siblings(&plan.child, &mut plans)?;
    }
    check_names(&names, &plans, root)?;
    for (path, name) in declared.iter().zip(&names) {
        if let Some((_, plan)) = plans.iter().find(|(planned, _)| planned == name) {
            check_nested(&path.nested, plan, root)?;
        }
    }
    Ok(())
}

type PlannedPath<'a> = (String, &'a ast::JsonTableSpecificPlan);

#[recursive::recursive]
fn collect_siblings<'a>(
    plan: &'a ast::JsonTableSpecificPlan,
    plans: &mut Vec<PlannedPath<'a>>,
) -> Result<(), AnalyzeError> {
    if let ast::JsonTableSpecificPlan::Siblings(group) = plan {
        return group
            .siblings
            .iter()
            .try_for_each(|sibling| collect_siblings(sibling, plans));
    }
    if let Some(ident) = plan_name(plan) {
        let name = canonical_name(ident);
        if plans.iter().any(|(planned, _)| *planned == name) {
            return Err(invalid_plan(
                format!("Duplicate reference to JSON path name in sibling plan: {name}"),
                ident.span,
            ));
        }
        plans.push((name, plan));
    }
    Ok(())
}

fn check_names(
    declared: &[String],
    plans: &[PlannedPath<'_>],
    span: Span,
) -> Result<(), AnalyzeError> {
    let missing: Vec<_> = declared
        .iter()
        .filter(|name| plans.iter().all(|(planned, _)| planned != *name))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(invalid_plan(
            format!(
                "JSON_TABLE plan should contain all JSON paths available at each level of nesting. Paths not included: {}",
                missing.join(", ")
            ),
            span,
        ));
    }
    let unknown: Vec<_> = plans
        .iter()
        .filter(|(planned, _)| !declared.contains(planned))
        .map(|(planned, _)| planned.as_str())
        .collect();
    if !unknown.is_empty() {
        return Err(invalid_plan(
            format!(
                "JSON_TABLE plan includes unavailable JSON path names: {}",
                unknown.join(", ")
            ),
            span,
        ));
    }
    Ok(())
}

/// Bind the paths nested in one path under its checked plan.
#[recursive::recursive]
fn bind_nested(
    declared: &[Declared<'_>],
    plan: &ast::JsonTableSpecificPlan,
) -> Result<Option<NestedPaths>, AnalyzeError> {
    let ast::JsonTableSpecificPlan::ParentChild(plan) = plan else {
        return Ok(None);
    };
    let mut paths = Vec::with_capacity(declared.len());
    let rows = bind_rows(declared, &plan.child, &mut paths)?;
    Ok(Some(NestedPaths {
        nesting: JsonPathNesting {
            outer: is_outer(plan.plan_type),
            rows,
        },
        paths,
    }))
}

#[recursive::recursive]
fn bind_rows(
    declared: &[Declared<'_>],
    plan: &ast::JsonTableSpecificPlan,
    paths: &mut Vec<NestedPath>,
) -> Result<JsonPathRows, AnalyzeError> {
    if let ast::JsonTableSpecificPlan::Siblings(group) = plan {
        let members = group
            .siblings
            .iter()
            .map(|sibling| bind_rows(declared, sibling, paths))
            .collect::<Result<_, _>>()?;
        return Ok(combine(group.plan_type, members));
    }
    let name = plan_name(plan).map(canonical_name);
    let path = declared
        .iter()
        .find(|path| path.column.path_name.as_ref().map(canonical_name) == name)
        .ok_or_else(|| AnalyzeError::internal("JSON_TABLE plan names an unchecked path"))?;
    let nested = bind_nested(&path.nested, plan)?;
    paths.push(nested_path(path, nested));
    Ok(JsonPathRows::Path)
}

fn plan_name(plan: &ast::JsonTableSpecificPlan) -> Option<&ast::Ident> {
    match plan {
        ast::JsonTableSpecificPlan::Leaf(plan) => Some(&plan.name),
        ast::JsonTableSpecificPlan::ParentChild(plan) => Some(&plan.parent.name),
        ast::JsonTableSpecificPlan::Siblings(_) => None,
    }
}

const fn plan_span(plan: &ast::JsonTableSpecificPlan) -> Span {
    match plan {
        ast::JsonTableSpecificPlan::Leaf(plan) => plan.span,
        ast::JsonTableSpecificPlan::ParentChild(plan) => plan.span,
        ast::JsonTableSpecificPlan::Siblings(plan) => plan.span,
    }
}

fn missing_name(span: Span) -> AnalyzeError {
    AnalyzeError::at(
        AnalyzeErrorKind::MissingPathName,
        "All JSON paths must be named when specific plan is given",
        span,
    )
}

fn invalid_plan(message: impl Into<String>, span: Span) -> AnalyzeError {
    AnalyzeError::at(AnalyzeErrorKind::InvalidPlan, message, span)
}
