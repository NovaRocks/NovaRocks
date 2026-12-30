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

//! Public fields of a single physical node. Tree traversal, identity and
//! local estimates are owned by the fragment renderer.

mod aggregate;
mod expression;
mod ordering;
#[cfg(test)]
mod tests;

use super::{facts::Facts, symbols::Symbols};
use crate::compiler::{SqlCompileControl, SqlCompileError, SqlExplainNodeKey};
use novarocks_physical_plan::{
    Fragment, JoinDistribution, JoinKey, JoinKind, JoinSide, LocalExchange,
    NestLoopJoinDistribution, NodeKind, PhysicalNode, ResultPort, RowCountAssertion,
    RowCountAssertionSpec, SetOperationKind, TableFunctionOutput, ValueId,
};
use serde_json::{Map, Value};

type Result<T> = std::result::Result<T, SqlCompileError>;

#[derive(Default)]
struct Description {
    descriptor: Map<String, Value>,
    details: Vec<String>,
}

impl Description {
    // Trino's descriptor values, including counts and booleans, are strings.
    fn put(&mut self, key: &str, value: impl ToString) {
        self.descriptor
            .insert(key.into(), Value::String(value.to_string()));
    }

    fn assignment(&mut self, name: &str, source: &str) {
        if name != source {
            self.details.push(format!("{name} := {source}"));
        }
    }

    fn finish(self, name: &str, outputs: Vec<Value>) -> Map<String, Value> {
        Map::from_iter([
            ("name".into(), Value::String(name.into())),
            ("descriptor".into(), Value::Object(self.descriptor)),
            ("outputs".into(), Value::Array(outputs)),
            (
                "details".into(),
                Value::Array(self.details.into_iter().map(Value::String).collect()),
            ),
        ])
    }
}

pub(super) fn output(port: &ResultPort, symbols: &Symbols<'_>) -> Result<Map<String, Value>> {
    let mut description = Description::default();
    let mut names = Vec::with_capacity(port.fields.len());
    for field in &port.fields {
        let name = field.alias.as_deref().unwrap_or(&field.name);
        names.push(name);
        description.assignment(name, symbols.name(port.fragment, field.value)?);
    }
    description.put("columnNames", format!("[{}]", names.join(", ")));
    Ok(description.finish(
        "Output",
        symbols.outputs(port.fragment, &port.output.columns)?,
    ))
}

pub(super) fn fields(
    fragment: &Fragment,
    node: &PhysicalNode,
    symbols: &Symbols<'_>,
    facts: &Facts,
    control: &SqlCompileControl,
) -> Result<Map<String, Value>> {
    control.check()?;
    let context = Context {
        fragment,
        node,
        symbols,
        control,
    };
    let mut description = Description::default();
    let name = context.describe(&mut description, facts)?;
    Ok(description.finish(
        name,
        symbols.outputs(fragment.id(), node.data_output_columns())?,
    ))
}

struct Context<'a> {
    fragment: &'a Fragment,
    node: &'a PhysicalNode,
    symbols: &'a Symbols<'a>,
    control: &'a SqlCompileControl,
}

impl Context<'_> {
    fn symbol(&self, value: ValueId) -> Result<&str> {
        self.symbols.name(self.fragment.id(), value)
    }

    fn list(&self, values: &[ValueId]) -> Result<String> {
        let names = values
            .iter()
            .map(|&value| self.symbol(value))
            .collect::<Result<Vec<_>>>()?;
        Ok(format!("[{}]", names.join(", ")))
    }

    fn equalities(&self, keys: &[JoinKey]) -> Result<String> {
        let criteria = keys
            .iter()
            .map(|key| {
                let op = if key.null_safe {
                    "IS NOT DISTINCT FROM"
                } else {
                    "="
                };
                Ok(format!(
                    "{} {op} {}",
                    self.expression(key.left)?,
                    self.expression(key.right)?
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(criteria.join(" AND "))
    }

    #[allow(clippy::too_many_lines)]
    fn describe(&self, desc: &mut Description, facts: &Facts) -> Result<&'static str> {
        let key = SqlExplainNodeKey::new(self.fragment.id(), self.node.id);
        Ok(match &self.node.kind {
            NodeKind::SystemRelation { .. } if !facts.tables.contains_key(&key) => "SystemRelation",
            NodeKind::Scan { .. } | NodeKind::SystemRelation { .. } => {
                desc.put(
                    "table",
                    facts
                        .tables
                        .get(&key)
                        .ok_or_else(crate::explain::visibility::denied)?,
                );
                for &value in self.node.data_output_columns() {
                    let name = facts
                        .columns
                        .get(&(self.fragment.id(), value))
                        .ok_or_else(crate::explain::visibility::denied)?;
                    desc.details
                        .push(format!("{} := {name}", self.symbol(value)?));
                }
                if let Some(predicates) = facts.predicates.get(&key) {
                    desc.details.extend(
                        predicates
                            .iter()
                            .map(|predicate| format!("predicate: {predicate}")),
                    );
                }
                "TableScan"
            }
            NodeKind::ExchangeSource { edge, .. } => {
                let edge = self.symbols.plan.edges().get(edge).ok_or_else(|| {
                    SqlCompileError::Compilation("Unbound exchange in distributed EXPLAIN".into())
                })?;
                let source = edge.source.fragment;
                desc.put("sourceFragmentIds", format!("[{}]", source.get()));
                for &(from, to) in &edge.destination.receive_mapping {
                    desc.assignment(self.symbol(to)?, self.symbols.name(source, from)?);
                }
                if edge.merge_keys.is_some() {
                    "RemoteMerge"
                } else {
                    "RemoteSource"
                }
            }
            NodeKind::LocalExchange(exchange) => {
                desc.put(
                    "partitioning",
                    match exchange {
                        LocalExchange::Gather => "SINGLE",
                        LocalExchange::HashToLanes(_) => "HASH",
                    },
                );
                desc.put("arguments", self.list(exchange.keys())?);
                "LocalExchange"
            }
            NodeKind::Filter { predicates } => {
                desc.put("filterPredicate", self.expressions(predicates, " AND ")?);
                "Filter"
            }
            NodeKind::Project { expressions } => {
                for &(root, output) in expressions {
                    desc.assignment(self.symbol(output)?, &self.expression(root)?);
                }
                "Project"
            }
            NodeKind::HashJoin {
                kind,
                condition,
                distribution,
                build_side,
                ..
            } => {
                desc.put("criteria", self.equalities(condition.keys())?);
                if let novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                    member_relation,
                    ..
                } = condition
                {
                    desc.put("memberRelation", member_name(*member_relation));
                }
                if let Some(scope) = condition.scope_keys() {
                    desc.put("scope", self.equalities(scope)?);
                }
                if let Some(predicate) = *condition.residual() {
                    desc.put(
                        if condition.is_null_aware() {
                            "eligibility"
                        } else {
                            "filter"
                        },
                        self.expression(predicate)?,
                    );
                }
                desc.put(
                    "distribution",
                    match distribution {
                        JoinDistribution::BroadcastBuild => "REPLICATED",
                        JoinDistribution::Partitioned => "PARTITIONED",
                        JoinDistribution::Colocated => "COLOCATED",
                        JoinDistribution::Singleton => "SINGLE",
                    },
                );
                desc.put(
                    "buildSide",
                    match build_side {
                        JoinSide::Left => "LEFT",
                        JoinSide::Right => "RIGHT",
                    },
                );
                join_name(*kind)
            }
            NodeKind::NestLoopJoin {
                kind,
                distribution,
                member,
                predicate,
                ..
            } => {
                if let Some(member) = member {
                    desc.put("memberRelation", member_name(member.member_relation));
                    desc.put("probe", self.expression(member.probe)?);
                    desc.put("build", self.expression(member.build)?);
                }
                if let Some(predicate) = predicate {
                    desc.put("criteria", self.expression(*predicate)?);
                }
                desc.put(
                    "distribution",
                    match distribution {
                        NestLoopJoinDistribution::BroadcastRight => "REPLICATED",
                        NestLoopJoinDistribution::Singleton => "SINGLE",
                    },
                );
                join_name(*kind)
            }
            NodeKind::Aggregate {
                group_by,
                calls,
                grouping,
                ..
            } => {
                self.aggregate(desc, group_by, calls, *grouping)?;
                "Aggregate"
            }
            NodeKind::Sort { mode, order_by } => self.sort(desc, mode, order_by)?,
            NodeKind::TopN {
                order_by,
                limit,
                offset,
                phase,
                reduction,
            } => {
                desc.put("orderBy", self.order_by(order_by)?);
                self.reduction(desc, reduction)?;
                desc.top_n(*phase, *limit, *offset)
            }
            NodeKind::Limit {
                limit,
                offset,
                phase,
            } => desc.limit(*phase, *limit, *offset),
            NodeKind::Window(spec) => {
                self.window(desc, spec)?;
                "Window"
            }
            NodeKind::RowPattern(spec) => {
                self.row_pattern(desc, spec)?;
                "PatternRecognition"
            }
            NodeKind::RowNumber(spec) => {
                self.window(desc, &spec.window)?;
                if let Some(limit) = spec.limit {
                    desc.put("limit", limit);
                }
                "RowNumber"
            }
            NodeKind::SetOp {
                kind,
                input_mappings,
            } => {
                for mapping in input_mappings {
                    desc.details.push(self.list(mapping)?);
                }
                match kind {
                    SetOperationKind::UnionAll => "Union",
                    SetOperationKind::Intersect => "Intersect",
                    SetOperationKind::IntersectAll => "IntersectAll",
                    SetOperationKind::Except => "Except",
                    SetOperationKind::ExceptAll => "ExceptAll",
                }
            }
            NodeKind::Values { rows } => {
                for row in rows {
                    self.control.check()?;
                    desc.details
                        .push(format!("({})", self.expressions(row, ", ")?));
                }
                "Values"
            }
            NodeKind::Repeat {
                grouping_sets,
                grouping_values,
                grouping_outputs,
                ..
            } => {
                let sets = grouping_sets
                    .iter()
                    .map(|set| self.list(set))
                    .collect::<Result<Vec<_>>>()?;
                desc.put("groupingSets", format!("[{}]", sets.join(", ")));
                for &(input, output) in grouping_values {
                    desc.assignment(self.symbol(output)?, self.symbol(input)?);
                }
                for group in grouping_outputs {
                    let definition = if group.arguments.is_empty() {
                        "grouping set ordinal".to_owned()
                    } else {
                        format!("GROUPING {}", self.list(&group.arguments)?)
                    };
                    desc.assignment(self.symbol(group.output)?, &definition);
                }
                "GroupId"
            }
            NodeKind::GenerateSeries { start, stop, step } => {
                let mut arguments = vec![self.expression(*start)?, self.expression(*stop)?];
                if let Some(step) = step {
                    arguments.push(self.expression(*step)?);
                }
                desc.put("arguments", format!("[{}]", arguments.join(", ")));
                "GenerateSeries"
            }
            NodeKind::TableFunction {
                function,
                arguments,
                outputs,
                left_outer,
            } => {
                desc.put("name", expression::function_name(&function.function_id)?);
                desc.put(
                    "arguments",
                    format!("[{}]", self.expressions(arguments, ", ")?),
                );
                desc.put("leftOuter", left_outer);
                for output in outputs {
                    if let TableFunctionOutput::Ordinality(value) = output {
                        desc.put("ordinality", self.symbol(*value)?);
                    }
                }
                "TableFunction"
            }
            NodeKind::AssertOneRow(spec) => {
                match spec {
                    RowCountAssertionSpec::Global {
                        desired_rows,
                        comparison,
                        ..
                    } => {
                        let op = match comparison {
                            RowCountAssertion::Eq => "=",
                            RowCountAssertion::Ne => "<>",
                            RowCountAssertion::Lt => "<",
                            RowCountAssertion::Le | RowCountAssertion::ScalarSubquery => "<=",
                            RowCountAssertion::Gt => ">",
                            RowCountAssertion::Ge => ">=",
                        };
                        desc.put("rows", format!("{op} {desired_rows}"));
                    }
                    RowCountAssertionSpec::RecursionProbe { max_depth } => {
                        desc.put("maxRecursionDepth", max_depth)
                    }
                    RowCountAssertionSpec::PerKeyAtMostOne { keys, .. } => {
                        desc.put("keys", self.list(keys)?);
                        desc.put("rows", "<= 1");
                    }
                }
                "RowCountAssertion"
            }
            NodeKind::TableWriter { .. }
            | NodeKind::TableFinish(_)
            | NodeKind::ChangeEventExpand { .. }
            | NodeKind::PositionShard(_)
            | NodeKind::ContentApply(_)
            | NodeKind::WriteLayoutKey { .. }
            | NodeKind::PersistentGroupingHash { .. } => {
                return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                    "Distributed JSON EXPLAIN requires a read query",
                    novarocks_sql_parser::SYNTHETIC,
                )
                .into());
            }
        })
    }
}

fn join_name(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::Cross => "CrossJoin",
        JoinKind::Inner => "InnerJoin",
        JoinKind::LeftOuter => "LeftJoin",
        JoinKind::RightOuter => "RightJoin",
        JoinKind::FullOuter => "FullJoin",
        JoinKind::LeftSemi => "SemiJoin",
        JoinKind::RightSemi => "RightSemiJoin",
        JoinKind::LeftAnti => "AntiJoin",
        JoinKind::RightAnti => "RightAntiJoin",
        JoinKind::LeftMark => "MarkJoin",
        JoinKind::NullAwareLeftAnti => "NullAwareAntiJoin",
    }
}

fn member_name(relation: novarocks_scalar_types::KeyRelation) -> &'static str {
    match relation {
        novarocks_scalar_types::KeyRelation::Equal => "EQUAL",
        novarocks_scalar_types::KeyRelation::Identical => "IDENTICAL",
    }
}
