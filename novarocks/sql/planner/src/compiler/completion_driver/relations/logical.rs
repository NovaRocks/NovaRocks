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

use super::*;
use expressions::{Scope, limit};

pub(super) fn replace(
    root: &mut OptExpr,
    path: &[usize],
    scan: ScanOp,
    keep: bool,
) -> ResultOf<()> {
    let mut node = root;
    for &index in path {
        node = &mut node.children[index];
    }
    if keep {
        node = &mut node.children[0];
        if matches!(node.op, Op::LogicalSort(_)) {
            node = &mut node.children[0];
        }
    }
    *node = OptExpr::leaf(Op::LogicalScan(scan));
    Ok(())
}

impl Batch {
    pub(super) fn base(
        &mut self,
        scan: &ScanOp,
        stats: &optimizer::stats_input::QueryStatsSnapshot,
        control: &SqlCompileControl,
    ) -> ResultOf<Option<Candidate>> {
        let ScanSource::Sql(source) = &scan.table.source;
        if matches!(
            source.pushdown,
            RelationPushdown::Disabled | RelationPushdown::PartitionSelection
        ) || !source.system_samples().is_empty()
            || !matches!(
                source.kind,
                crate::planner::table::SqlScanKind::Data {
                    version: crate::planner::table::SqlTableVersionSelector::Current
                }
            )
        {
            return Ok(None);
        }
        let outputs = scan
            .output_columns()
            .map_err(SqlCompileError::Compilation)?;
        if let Some(id) = source.selected_relation {
            return Ok(Some(Candidate {
                id,
                scan: scan.clone(),
                outputs,
            }));
        }
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::ConnectorValidation,
        )?;
        let (columns, _) = connector_columns(
            &outputs,
            &crate::planner::payload::PlanScanNode {
                table: scan.table.clone(),
                database: scan.database.clone(),
                alias: scan.alias.clone(),
                columns: scan.columns.clone(),
                predicates: Vec::new(),
                required_columns: scan.required_columns.clone(),
                mv_rewritten_from: None,
            },
            &mut work,
        )?;
        work.finish()?;
        let estimate = if let Some(s) = &source.estimate {
            let column_bytes = columns
                .iter()
                .map(|c| {
                    let width =
                        optimizer::statistics::fixed_payload_width(c.engine_type().data_type());
                    match (s.rows, width) {
                        (Some(rows), Some(width)) => rows.checked_mul(width as u64 + 1),
                        _ => s.column_bytes.get(c.name()).copied(),
                    }
                })
                .collect::<Vec<_>>();
            RelationEstimate {
                columns: columns
                    .iter()
                    .map(|c| s.columns.get(c.name()).copied().unwrap_or_default())
                    .collect(),
                origin: EstimateOrigin::Statement,
                rows: s.rows,
                bytes: column_bytes
                    .iter()
                    .try_fold(0u64, |total, n| total.checked_add((*n)?)),
                column_bytes,
            }
        } else if let Some(key) = scan.stats_ref
            && let Some(s) = stats.get(key)
            && let Some(rows) = s.row_count.known_value()
        {
            let column_bytes = columns
                .iter()
                .map(|c| {
                    let width =
                        optimizer::statistics::fixed_payload_width(c.engine_type().data_type())
                            .or_else(|| {
                                s.columns
                                    .get(c.name())?
                                    .average_row_size
                                    .known_value()
                                    .copied()
                            })?;
                    Some((width * *rows as f64).ceil() as u64)
                })
                .collect::<Vec<_>>();
            RelationEstimate {
                columns: vec![],
                origin: EstimateOrigin::Versioned,
                rows: Some(*rows),
                bytes: column_bytes
                    .iter()
                    .try_fold(0u64, |sum, v| sum.checked_add((*v)?)),
                column_bytes,
            }
        } else {
            RelationEstimate::default()
        };
        let id = CompileNeedId::new(self.next);
        let relation = connector_relation_need_from_sql_scan(
            id,
            novarocks_catalog_types::naming::TableIdentity::new(
                &source.table.catalog,
                &source.table.namespace,
                &source.table.table,
            ),
            &source.kind,
        )
        .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
        let read = ConnectorReadNeed::try_new(
            id,
            ConnectorReadOccurrenceId::new(self.next),
            source.binding,
            relation,
            columns,
            Vec::new(),
            None,
        )
        .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
        self.issue(RelationRequest::Base {
            discrete_predicates: false,
            read: Box::new(read),
            estimate,
        })?;
        Ok(Some(Candidate {
            id,
            scan: scan.clone(),
            outputs,
        }))
    }

    pub(super) fn filter(
        &mut self,
        path: &[usize],
        input: &Candidate,
        ids: &[ScalarId],
        arena: &ScalarArena,
        estimate: RelationEstimate,
    ) -> ResultOf<Option<Candidate>> {
        let scope = Scope {
            arena,
            inputs: &[input],
        };
        if ids.iter().any(|id| !arena.effects(*id).is_deterministic()) {
            return Ok(None);
        }
        let parts = ids
            .iter()
            .flat_map(|id| scalar_expr::conjuncts(arena, *id))
            .collect::<Vec<_>>();
        let mut items = Vec::new();
        let residual = parts
            .iter()
            .map(|id| {
                let position = scope.scalar(*id).map(|item| {
                    let pos = items.len();
                    items.push(item);
                    pos
                });
                (*id, position)
            })
            .collect();
        if items.is_empty() {
            return Ok(None);
        }
        let complete = items.len() == parts.len();
        let proposed = self.propose(
            path,
            &[input],
            RelationOperation::Filter(items),
            input.outputs.clone(),
            residual,
            estimate,
        )?;
        Ok(proposed.filter(|_| complete))
    }

    pub(super) fn logical(
        &mut self,
        node: &OptExpr,
        plan: &Rewritten,
        path: &mut Vec<usize>,
        control: &SqlCompileControl,
    ) -> ResultOf<Option<Candidate>> {
        control.check()?;
        let arena = &plan.arena;
        if let Op::LogicalScan(scan) = &node.op {
            let Some(candidate) = self.base(scan, plan.stats.query_stats(), control)? else {
                return Ok(None);
            };
            return if scan.predicates.is_empty() {
                Ok(Some(candidate))
            } else {
                let estimate = if candidate.source().estimate.is_some() {
                    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
                        control,
                        novarocks_scalar_types::CompilePhase::ConnectorValidation,
                    )?;
                    let stats = optimizer::stats::derive_scan(scan, arena, &plan.stats, &mut work)?;
                    work.finish()?;
                    physical::derived(&stats, &candidate.outputs)
                } else {
                    RelationEstimate::default()
                };
                self.filter(path, &candidate, &scan.predicates, arena, estimate)
            };
        }
        let mut children = Vec::new();
        for (i, child) in node.children.iter().enumerate() {
            path.push(i);
            children.push(self.logical(child, plan, path, control)?);
            path.pop();
        }
        let [Some(input)] = children.as_slice() else {
            return Ok(None);
        };
        let scope = Scope {
            arena,
            inputs: &[input],
        };
        let (operation, outputs) = match &node.op {
            Op::LogicalSort(_) => return Ok(Some(input.clone())),
            Op::LogicalLimit(l) => {
                let Some(n) = limit(l.limit, l.offset, l.with_ties) else {
                    return Ok(None);
                };
                let op = match &node.children[0].op {
                    Op::LogicalSort(s)
                        if plan.order_policy.can_convert(l.limit, s.partition_limit)
                            && s.analytic_partition_exprs.is_empty()
                            && s.topn_type.is_none() =>
                    {
                        scope.top(&s.items, n)
                    }
                    Op::LogicalSort(_) => None,
                    _ if !l.requires_order => Some(RelationOperation::Limit(n)),
                    _ => None,
                };
                (op, input.outputs.clone())
            }
            _ if matches!(node.children[0].op, Op::LogicalSort(_)) => return Ok(None),
            Op::LogicalFilter(f) => {
                return self.filter(
                    path,
                    input,
                    &[f.predicate],
                    arena,
                    RelationEstimate::default(),
                );
            }
            Op::LogicalProject(p) => {
                let outputs = p
                    .items
                    .iter()
                    .map(|v| OutputColumn {
                        column_id: v.output_column_id,
                        name: v.output_name.clone(),
                        value_type: arena.value_type(v.expr).clone(),
                        is_internal: input
                            .outputs
                            .iter()
                            .any(|c| c.column_id == v.output_column_id && c.is_internal),
                    })
                    .collect::<Vec<_>>();
                let values = p
                    .items
                    .iter()
                    .map(|v| scope.scalar(v.expr))
                    .collect::<Option<Vec<_>>>();
                (values.map(RelationOperation::Project), outputs)
            }
            Op::LogicalAggregate(a) if a.stage == AggStage::Single && !a.is_split => (
                scope.aggregate(
                    &a.group_by,
                    &a.aggregates,
                    &a.output_layout,
                    &a.output_columns,
                ),
                a.output_columns.clone(),
            ),
            _ => return Ok(None),
        };
        let Some(op) = operation else { return Ok(None) };
        self.propose(path, &[input], op, outputs, Vec::new(), Default::default())
    }
}
