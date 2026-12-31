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

//! CTAS target and writer projections borrow the complete SQL source declaration.
//! Coordinator DML owns routing and the durable staged-publication saga; the shared
//! typed renderer owns the SQL declaration vocabulary.

use novarocks_sql::planning::dml::DmlSourceColumn;
use novarocks_sql::semantic::TableColumnDef;

/// Refuse private persistence before constructing the target's public types.
pub fn validate_source_domains(columns: &[DmlSourceColumn]) -> Result<(), String> {
    use novarocks_physical_plan::ResultValueDomain;
    if columns.iter().any(|column| {
        !column.domain.matches_storage(column.value_type.data_type())
            || matches!(
                column.domain,
                ResultValueDomain::Object | ResultValueDomain::Percentile
            )
            || column.has_private_persistence_domain()
    }) {
        return Err("CTAS source contains an unsupported internal opaque value domain".into());
    }
    Ok(())
}

pub fn source_columns_to_table_column_defs(
    columns: &[DmlSourceColumn],
) -> Result<Vec<TableColumnDef>, String> {
    validate_source_domains(columns)?;
    columns
        .iter()
        .map(|column| source_column_to_table_column_def(&column.name, &column.value_type))
        .collect()
}

pub fn source_column_to_table_column_def(
    name: &str,
    value: &novarocks_scalar_types::FunctionValueType,
) -> Result<TableColumnDef, String> {
    let data_type = novarocks_sql::column_value_type::sql_type_from_value_type(value)
        .map_err(|error| format!("CTAS: source type not supported: {error}"))?;
    Ok(TableColumnDef {
        comment: None,
        name: name.to_owned(),
        data_type,
        nullable: true,
        default: None,
    })
}

pub fn source_columns_to_write_fields(
    columns: &[DmlSourceColumn],
) -> Result<
    Vec<novarocks_connector_types::ConnectorWriteFieldRequest>,
    novarocks_connector_types::ConnectorError,
> {
    columns
        .iter()
        .map(|column| {
            novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
                arrow::datatypes::Field::new(
                    &column.name,
                    column.value_type.data_type().clone(),
                    column.value_type.nullable(),
                ),
                column.value_type.clone(),
            )
        })
        .collect()
}
