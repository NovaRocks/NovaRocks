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

//! Index the analyzed tree, then propagate only new input requirements across
//! result edges and CTE references. Catalog work stays in the completion driver.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::{
    CompileNeedId, FinalPlanCommon, SqlAnalyzedQuery, SqlCompileControl, SqlCompileError,
    SqlCompileIntent, SqlTableBindingId, StatisticsNeed,
};
use crate::common::CteId;
use crate::optimizer::cte_rewrite::shared_producer;
use crate::optimizer::statistics_demand::{Choices, Reason};
use crate::planner::logical::{LogicalPlanKind as Kind, LogicalPlanNode};
use crate::planner::table::{ScanSource, SqlScanKind, TableDef};
use crate::planning::statistics_bounds::statistics_metrics;

pub(super) struct Completion {
    pub(super) needs: Box<[StatisticsNeed]>,
    pub(super) unrequested: Vec<(SqlTableBindingId, String)>,
    pub(super) next_need_ordinal: u32,
}

struct Demand {
    table: TableDef,
    reasons: BTreeSet<Reason>,
}

type Demands = BTreeMap<SqlTableBindingId, Demand>;

fn register(demands: &mut Demands, table: &TableDef) -> Result<(), SqlCompileError> {
    let ScanSource::Sql(source) = &table.source;
    if matches!(source.kind, SqlScanKind::TableChanges { .. }) {
        return Ok(());
    }
    let demand = demands.entry(source.binding).or_insert_with(|| Demand {
        table: table.clone(),
        reasons: BTreeSet::new(),
    });
    let ScanSource::Sql(existing) = &demand.table.source;
    if existing.table != source.table || demand.table.columns != table.columns {
        return Err(SqlCompileError::Compilation(format!(
            "SQL table binding {:?} identifies conflicting statistics inputs",
            source.binding
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
enum Visit {
    Reachable,
    AggregateInput,
    Statistics(Reason),
}

struct Input<'a> {
    node: &'a LogicalPlanNode,
    children: Vec<usize>,
    visited: BTreeSet<Visit>,
}

pub(super) fn collect(
    common: &FinalPlanCommon,
    analyzed: &mut SqlAnalyzedQuery,
    mut next_need_ordinal: u32,
    control: &SqlCompileControl,
) -> Result<Completion, SqlCompileError> {
    let choices = Choices::new(&analyzed.settings, common.workers);
    let mut demands = Demands::new();
    let mut inputs: Vec<Input<'_>> = Vec::new();
    let mut producers = HashMap::<CteId, usize>::new();
    let mut pending = vec![(&analyzed.logical_plan, None::<usize>)];
    while let Some((node, parent)) = pending.pop() {
        control.check()?;
        let index = inputs.len();
        if let Some(parent) = parent {
            inputs[parent].children.push(index);
        }
        match &node.kind {
            Kind::Scan(scan) => register(&mut demands, &scan.table)?,
            Kind::CTEProduce(producer) => {
                producers.insert(producer.cte_id, index);
            }
            _ => {}
        }
        inputs.push(Input {
            node,
            children: Vec::new(),
            visited: BTreeSet::new(),
        });
        for (ordinal, child) in node.children.iter().enumerate().rev() {
            // Only the main branch contributes to the anchor's result.
            let definition = matches!(node.kind, Kind::CTEAnchor(_)) && ordinal == 0;
            pending.push((child, (!definition).then_some(index)));
        }
    }

    let mut visits = vec![(0usize, Visit::Reachable)];
    let mut counts = HashMap::<CteId, usize>::new();
    while let Some((index, visit)) = visits.pop() {
        control.check()?;
        let input = &mut inputs[index];
        if !input.visited.insert(visit) {
            continue;
        }
        if visit == Visit::Reachable {
            let node = input.node;
            if let Kind::CTEConsume(consume) = &node.kind {
                let producer = *producers.get(&consume.cte_id).ok_or_else(|| {
                    SqlCompileError::Compilation(format!("missing CTE producer {}", consume.cte_id))
                })?;
                input.children.push(producer);
                let count = counts.entry(consume.cte_id).or_default();
                *count += 1;
                if shared_producer(*count) {
                    visits.push((producer, Visit::Statistics(Reason::SharedProducer)));
                }
            }
            if choices.mv_rewrite && matches!(node.kind, Kind::Aggregate(_) | Kind::Apply(_)) {
                visits.push((index, Visit::AggregateInput));
            }
            visits.extend(
                choices
                    .inputs(node)
                    .into_iter()
                    .map(|reason| (index, Visit::Statistics(reason))),
            );
        }
        visits.extend(input.children.iter().map(|child| (*child, visit)));
    }

    let mut scans = Vec::new();
    for input in &inputs {
        let Kind::Scan(scan) = &input.node.kind else {
            continue;
        };
        let ScanSource::Sql(source) = &scan.table.source;
        if matches!(source.kind, SqlScanKind::TableChanges { .. }) {
            continue;
        }
        let demand = demands.get_mut(&source.binding).expect("indexed scan");
        if common.is_show || !matches!(common.intent, SqlCompileIntent::Query) {
            demand.reasons.insert(Reason::Statement);
        }
        for visit in &input.visited {
            if let Visit::Statistics(reason) = visit {
                demand.reasons.insert(*reason);
            }
        }
        if input.visited.contains(&Visit::Reachable) {
            scans.push((&scan.table, input.visited.contains(&Visit::AggregateInput)));
        }
    }
    for (source, target) in crate::compiler::mv_rewrite::completion_statistics_tables(
        &mut analyzed.mv_rewrite,
        choices.mv_rewrite,
        scans.into_iter(),
        control,
    )? {
        register(&mut demands, &target)?;
        let ScanSource::Sql(target) = &target.source;
        for binding in [source, target.binding] {
            if let Some(demand) = demands.get_mut(&binding) {
                demand.reasons.insert(Reason::MaterializedView);
            }
        }
    }

    let mut needs = Vec::new();
    let mut unrequested = Vec::new();
    for (binding, Demand { table, reasons }) in demands {
        control.check()?;
        if reasons.is_empty() {
            let ScanSource::Sql(source) = &table.source;
            let name = &source.table;
            unrequested.push((
                binding,
                format!("{}.{}.{}", name.catalog, name.namespace, name.table),
            ));
            continue;
        }
        let id = CompileNeedId::new(next_need_ordinal);
        next_need_ordinal = next_need_ordinal.checked_add(1).ok_or_else(|| {
            SqlCompileError::Compilation("statistics completion need identity overflow".to_string())
        })?;
        needs.push(
            StatisticsNeed::try_new(id, binding, statistics_metrics(&table.columns))
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))?,
        );
    }
    Ok(Completion {
        needs: needs.into_boxed_slice(),
        unrequested,
        next_need_ordinal,
    })
}
