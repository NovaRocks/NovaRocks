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

//! Public identities come from the admitted relation or the selected publication.
use crate::compiler::SqlCompileError;
use crate::planner::{payload::PlanScanNode, table::ScanSource};
use novarocks_access_control::{Columns, TableName};
use std::collections::BTreeMap;

/// The exact set of metadata names required by one proposed JSON result.
#[derive(Default, Debug, Eq, PartialEq)]
pub struct PlanNames(pub BTreeMap<String, Columns>);

impl PlanNames {
    pub(crate) fn require(
        &mut self,
        catalog: &str,
        schema: &str,
        table: &str,
        columns: impl IntoIterator<Item = String>,
    ) {
        self.0
            .entry(catalog.to_owned())
            .or_default()
            .entry(TableName::new(schema, table))
            .or_default()
            .extend(columns);
    }
}

pub(crate) fn denied() -> SqlCompileError {
    SqlCompileError::access(
        novarocks_access_control::AccessError::Denied(
            "Cannot display protected plan details".into(),
        ),
        novarocks_sql_parser::SYNTHETIC,
    )
}

pub(crate) fn table(scan: &PlanScanNode) -> (&str, &str, &str) {
    let ScanSource::Sql(source) = &scan.table.source;
    let id = source
        .display_mv
        .as_ref()
        .map_or(&source.table, |p| &p.identity);
    (&id.catalog, &id.namespace, &id.table)
}

/// Translate only the columns actually displayed. Helper fields of a stored MV
/// have no public counterpart and cannot be exposed as ordinary columns.
pub(crate) fn column(scan: &PlanScanNode, physical: &str) -> Result<String, SqlCompileError> {
    let ScanSource::Sql(source) = &scan.table.source;
    let Some(projection) = &source.display_mv else {
        return Ok(physical.to_owned());
    };
    let ordinal = scan
        .table
        .columns
        .iter()
        .position(|f| f.name == physical)
        .ok_or_else(denied)?;
    projection
        .storage_ordinals
        .iter()
        .position(|i| *i == ordinal)
        .and_then(|i| projection.public_names.get(i))
        .cloned()
        .ok_or_else(denied)
}
