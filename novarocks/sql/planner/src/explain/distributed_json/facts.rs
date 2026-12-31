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

//! Only the coordinator retains these facts. A local node number is meaningful
//! within its fragment, and a scan name is meaningful in the reader's catalog.

use crate::{
    analysis::{ExprKind, walk::rewrite_expression},
    compiler::{SqlCompileError, SqlExplainNodeKey},
    explain::{
        completed::RenderDiagnostic,
        logical::Expression,
        visibility::{self, PlanNames},
    },
    planner::physical::{
        PhysicalPlanKind, PhysicalPlanNode, PhysicalPlanStats, PlannerCostEstimate,
    },
};
use novarocks_physical_plan::{FragmentId, ValueId};
use novarocks_scalar_types::PureCompileControl;
use serde_json::{Number, Value};
use std::{collections::BTreeMap, fmt::Write};

#[derive(Default, Debug, Eq, PartialEq)]
pub(crate) struct Facts {
    pub(crate) names: PlanNames,
    pub(crate) tables: BTreeMap<SqlExplainNodeKey, String>,
    pub(crate) columns: BTreeMap<(FragmentId, ValueId), String>,
    pub(crate) predicates: BTreeMap<SqlExplainNodeKey, Vec<String>>,
    pub(crate) estimates: BTreeMap<SqlExplainNodeKey, Value>,
}

impl Facts {
    /// The table is public even when a column or predicate of this scan is not.
    fn table(&mut self, key: SqlExplainNodeKey, catalog: &str, schema: &str, table: &str) {
        self.tables
            .insert(key, format!("{catalog}.{schema}.{table}"));
        self.names.require(catalog, schema, table, []);
    }

    pub(crate) fn record(
        &mut self,
        key: SqlExplainNodeKey,
        plan: &PhysicalPlanNode,
        output: &[ValueId],
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let (catalog, schema, table, columns) = match &plan.kind {
            PhysicalPlanKind::Scan(scan) => {
                let (catalog, schema, table) = visibility::table(scan);
                self.table(key, catalog, schema, table);
                let names = plan
                    .output_columns
                    .iter()
                    .map(|col| visibility::column(scan, &col.name))
                    .collect::<Result<Vec<_>, _>>()?;
                // Capture at the same occurrence as the read contract. The
                // residuals alone no longer contain exact connector predicates.
                for predicate in &scan.predicates {
                    let mut expr = predicate.clone();
                    let mut error = None;
                    rewrite_expression(&mut expr, &mut |expr| {
                        if let ExprKind::ColumnRef {
                            column_id,
                            qualifier,
                            column,
                        } = &mut expr.kind
                        {
                            *qualifier = None;
                            let Some(field) =
                                scan.columns.iter().find(|c| c.column_id == *column_id)
                            else {
                                error = Some(SqlCompileError::Compilation(
                                    "Unbound EXPLAIN scan predicate".into(),
                                ));
                                return false;
                            };
                            match visibility::column(scan, &field.name) {
                                Ok(name) => {
                                    self.names.require(catalog, schema, table, [name.clone()]);
                                    *column = name;
                                }
                                Err(e) => error = Some(e),
                            }
                        }
                        error.is_none()
                    });
                    if let Some(e) = error {
                        return Err(e);
                    }
                    let diagnostic = RenderDiagnostic::new(control);
                    let mut text = String::new();
                    write!(text, "{}", Expression(&expr, Some(&diagnostic))).map_err(|_| {
                        diagnostic.take_error().unwrap_or_else(|| {
                            SqlCompileError::Compilation("Cannot display scan predicate".into())
                        })
                    })?;
                    self.predicates.entry(key).or_default().push(text);
                }
                (catalog, schema, table, names)
            }
            PhysicalPlanKind::SystemTable(t) => {
                let d = &t.relation.declaration;
                let columns = plan.output_columns.iter().map(|c| c.name.clone()).collect();
                if t.relation.statement_relation.is_some() {
                    return Ok(());
                }
                let (catalog, schema, table) = (
                    d.binding.catalog_name(),
                    d.schema.as_str(),
                    d.table.as_str(),
                );
                self.table(key, catalog, schema, table);
                (catalog, schema, table, columns)
            }
            _ => return Ok(()),
        };
        self.names
            .require(catalog, schema, table, columns.iter().cloned());
        self.columns.extend(
            output
                .iter()
                .copied()
                .zip(columns)
                .map(|(v, name)| ((key.fragment(), v), name)),
        );
        Ok(())
    }
    pub(crate) fn estimate(
        &mut self,
        key: SqlExplainNodeKey,
        stats: &PhysicalPlanStats,
        cost: Option<&PlannerCostEstimate>,
        scan: bool,
    ) -> Result<(), SqlCompileError> {
        let (rows, bytes) = match stats.estimate_facts.scan.as_deref().filter(|_| scan) {
            Some(estimate) => (estimate.rows, estimate.bytes),
            None if stats.rows_known => (Some(stats.output_row_count), stats.output_size_bytes),
            None => (None, None),
        };
        let cpu = cost.filter(|c| c.known.cpu).map(|c| c.cpu_cost);
        let memory = cost.filter(|c| c.known.memory).map(|c| c.memory_cost);
        let network = cost.filter(|c| c.known.network).map(|c| c.network_cost);
        if rows.is_none() && cpu.is_none() && memory.is_none() && network.is_none() {
            return Ok(());
        }
        fn dimension(value: Option<f64>) -> Result<Value, SqlCompileError> {
            match value {
                None => Ok(Value::String("NaN".into())),
                Some(n) => Number::from_f64(n).map(Value::Number).ok_or_else(|| {
                    SqlCompileError::Compilation("Non-finite known plan estimate".into())
                }),
            }
        }
        let mut fields = serde_json::Map::new();
        for (name, value) in [
            ("outputRowCount", rows),
            ("outputSizeInBytes", bytes),
            ("cpuCost", cpu),
            ("memoryCost", memory),
            ("networkCost", network),
        ] {
            fields.insert(name.to_owned(), dimension(value)?);
        }
        self.estimates.insert(key, Value::Object(fields));
        Ok(())
    }
}
