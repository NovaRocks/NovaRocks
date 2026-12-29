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

// Design: ADR-0455 (docs/adr/ADR-0455-explain-io-at-the-selected-scan-boundary.md)
//! Collect input constraints from the chosen, unfragmented tree. Connector
//! negotiation has finished, but exact terms have not yet been removed.
use super::{
    estimate_facts::{IoEstimate, root_estimate, scan_estimate},
    visibility::{self, PlanNames},
};
use crate::{
    analysis::{TypedExpr, scalar_effects::ScalarEffectQuery},
    compiler::{
        FinalizedConnectorReadSet, SqlCompileControl, SqlCompileError,
        io_domain::{IoConstraint, scan_constraint, system_constraint},
    },
    planner::{
        physical::{PhysicalPlanKind, PhysicalPlanNode},
        table::ScanSource,
    },
};
use serde::Serialize;

/// Kept separate from the serializable document until the caller's metadata
/// permissions have been checked. No read handle escapes this phase.
#[derive(Debug)]
pub struct IoFacts {
    names: PlanNames,
    document: IoDocument,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct IoDocument {
    input_table_column_infos: Vec<Input>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_table: Option<Table>,
    estimate: IoEstimate,
}

#[derive(Debug, PartialEq, Serialize)]
struct Input {
    table: Table,
    constraint: IoConstraint,
    estimate: IoEstimate,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Table {
    catalog: String,
    schema_table: SchemaTable,
}

#[derive(Debug, PartialEq, Serialize)]
struct SchemaTable {
    schema: String,
    table: String,
}

impl Table {
    fn new(catalog: &str, schema: &str, table: &str) -> Self {
        Self {
            catalog: catalog.into(),
            schema_table: SchemaTable {
                schema: schema.into(),
                table: table.into(),
            },
        }
    }
}

impl IoFacts {
    pub fn names(&self) -> &PlanNames {
        &self.names
    }
    /// Called by the display owner on its planning CPU after check_plan_names.
    pub fn encode(self, control: &SqlCompileControl) -> Result<String, SqlCompileError> {
        control.check()?;
        let text = serde_json::to_string(&self.document)
            .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
        control.check()?;
        Ok(text)
    }

    /// A source estimate is not an estimate of the complete write.
    pub fn with_output(mut self, catalog: &str, schema: &str, table: &str) -> Self {
        self.names.require(catalog, schema, table, []);
        self.document.output_table = Some(Table::new(catalog, schema, table));
        self.document.estimate = IoEstimate::default();
        self
    }

    fn input(
        &mut self,
        (catalog, schema, table): (&str, &str, &str),
        constraint: IoConstraint,
        estimate: IoEstimate,
    ) {
        self.names
            .require(catalog, schema, table, constraint.columns());
        let input = Input {
            table: Table::new(catalog, schema, table),
            constraint,
            estimate,
        };
        if !self.document.input_table_column_infos.contains(&input) {
            self.document.input_table_column_infos.push(input);
        }
    }

    pub(crate) fn collect(
        physical: &PhysicalPlanNode,
        mut reads: FinalizedConnectorReadSet,
        reader_filters: Option<&[TypedExpr]>,
        effects: &ScalarEffectQuery<'_>,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut facts = Self {
            names: PlanNames::default(),
            document: IoDocument {
                input_table_column_infos: vec![],
                output_table: None,
                estimate: root_estimate(physical),
            },
        };
        let mut pending = vec![(physical, Vec::new())];
        while let Some((node, mut filters)) = pending.pop() {
            control.check()?;
            match &node.kind {
                PhysicalPlanKind::Scan(scan) => {
                    let ScanSource::Sql(source) = &scan.table.source;
                    let occurrence = scan.connector_read_occurrence().ok_or_else(|| {
                        SqlCompileError::Compilation("IO scan has no finalized occurrence".into())
                    })?;
                    reads.take(source.binding, occurrence)?;
                    let constraint = scan_constraint(scan, &filters, reader_filters, effects)?;
                    facts.input(visibility::table(scan), constraint, scan_estimate(node));
                }
                PhysicalPlanKind::SystemTable(table)
                    if table.relation.statement_relation.is_none() =>
                {
                    let d = &table.relation.declaration;
                    facts.input(
                        (d.binding.catalog_name(), &d.schema, &d.table),
                        system_constraint(table, &filters, reader_filters, effects)?,
                        scan_estimate(node),
                    );
                }
                PhysicalPlanKind::Filter(filter) => {
                    filters.push(&filter.predicate);
                    for child in &node.children {
                        pending.push((child, filters.clone()));
                    }
                    continue;
                }
                _ => {}
            }
            // The selected tree contains the CTE producer once. Consumers
            // and exchange nodes are not additional table accesses.
            pending.extend(node.children.iter().map(|child| (child, Vec::new())));
        }
        reads.ensure_consumed()?;
        Ok(facts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn constant_source_and_repeated_input_have_distinct_roles() {
        let mut io = IoFacts {
            names: PlanNames::default(),
            document: IoDocument {
                input_table_column_infos: vec![],
                output_table: None,
                estimate: IoEstimate::default(),
            },
        };
        assert!(io.document.output_table.is_none());
        assert!(io.document.input_table_column_infos.is_empty());
        for _ in 0..2 {
            io.input(
                ("lake", "src", "orders"),
                IoConstraint::default(),
                IoEstimate::default(),
            );
        }
        let io = io.with_output("lake", "dst", "orders");
        assert_eq!(io.document.input_table_column_infos.len(), 1);
        assert_eq!(io.names.0["lake"].len(), 2);
        assert_eq!(io.document.output_table.unwrap().schema_table.schema, "dst");
    }
}
