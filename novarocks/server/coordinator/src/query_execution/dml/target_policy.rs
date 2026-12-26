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

//! Choose a target's write restrictions once, before selecting shortcuts.
use crate::catalog_application::resolver::ResolvedTableTarget;
use crate::connector::write_target::ConnectorWriteTargetBinding;
use crate::dml::error::DmlExecutionError;
use crate::query_execution::{
    completion_facts::{caller_access, policies::PolicyReader, wait_for_access},
    kernels::DmlExecutionKernel,
};
use novarocks_access_control::{Names, TableName};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_sql::{analyze_error::AnalyzeError, compiler::RelationPolicyFacts};
use novarocks_sql_parser::SYNTHETIC;

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Insert,
    Delete,
    Update,
    Merge,
}

pub(crate) async fn select(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    binding: &ConnectorWriteTargetBinding,
    execution: &QueryExecutionContext,
    context: &ConnectorRequestContext,
    operation: Operation,
) -> Result<RelationPolicyFacts, DmlExecutionError> {
    let catalog = &target.catalog;
    let policy = state.connector_control_host().access_control();
    if !policy
        .may_supply_policies(catalog)
        .map_err(|e| novarocks_sql::compiler::SqlCompileError::access(e, SYNTHETIC))?
    {
        return Ok(Default::default());
    }
    let access = caller_access(context, policy)?;
    let groups = state.connector_control_host().user_groups();
    let reader = PolicyReader {
        access: &access,
        groups: groups.as_ref(),
        identities: execution.view_owners(),
        stop: context.stop(),
    };
    let table = TableName::new(&target.namespace, &target.table);
    let action = match operation {
        Operation::Insert => "insert into",
        Operation::Delete => "delete from",
        Operation::Update => "update",
        Operation::Merge => "merge into",
    };
    let filters = || {
        wait_for_access(
            context.stop(),
            SYNTHETIC,
            access
                .policy
                .get_row_filters(&access.subject, catalog, &table),
        )
    };
    let rejects_filters = matches!(operation, Operation::Update | Operation::Merge);
    if rejects_filters && !filters().await?.is_empty() {
        return Err(DmlExecutionError::Analyze(
            AnalyzeError::unsupported_query_shape(
                format!("Cannot {action} a table with row filters"),
                SYNTHETIC,
            ),
        ));
    }
    let columns: Names = if matches!(operation, Operation::Insert) {
        binding
            .dml_target_columns()?
            .into_iter()
            .map(|column| column.name)
            .collect()
    } else {
        binding
            .metadata()
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    };
    if !reader
        .masks(&access.subject, catalog, &table, &columns, SYNTHETIC)
        .await?
        .is_empty()
    {
        return Err(DmlExecutionError::Analyze(
            AnalyzeError::unsupported_query_shape(
                format!("Cannot {action} a table with column masks"),
                SYNTHETIC,
            ),
        ));
    }
    let mut selected = RelationPolicyFacts::default();
    if !rejects_filters {
        for filter in filters().await? {
            selected
                .filters
                .push(reader.expression(filter, SYNTHETIC).await?);
        }
    }
    Ok(selected)
}
