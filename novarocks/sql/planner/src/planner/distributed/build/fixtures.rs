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

//! Physical inputs shared by SQL lowering and writer source tests.

use crate::analysis::{ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::payload::PlanValuesNode;
use crate::planner::physical::{PhysicalPlanKind, PhysicalPlanNode};
use crate::planner::physical::{PhysicalPlanStats, PlannerConfidence};
use arrow::datatypes::DataType;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName,
};
use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
use std::collections::HashMap;

pub(super) fn version() -> PlanVersionId {
    PlanVersionId::try_new([41; 16]).unwrap()
}

pub(super) fn dop() -> PipelineDopDomain {
    PipelineDopDomain {
        min: 1,
        max: 8,
        requires_power_of_two: true,
    }
}

pub(super) fn column(id: u32, name: &str, data_type: DataType, nullable: bool) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),

        is_internal: false,
    }
}

pub(super) fn literal_int(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

pub(super) fn stats() -> PhysicalPlanStats {
    PhysicalPlanStats {
        row_layout: Vec::new(),
        output_row_count: 1.0,
        output_size_bytes: Some(8.0),
        rows_known: true,
        row_count_confidence: PlannerConfidence::Exact,
        column_statistics: HashMap::new(),
        cost_estimate: None,
        reorder_cost: None,
        estimate_facts: Default::default(),
    }
}

pub(super) fn values(columns: Vec<OutputColumn>, rows: Vec<Vec<TypedExpr>>) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Values(PlanValuesNode {
            rows,
            columns: columns.clone(),
        }),
        children: Vec::new(),
        output_columns: columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

pub(super) fn write_handle() -> std::sync::Arc<ConnectorEncodedPayload> {
    let connector = ConnectorName::parse("iceberg").unwrap();
    let selected_catalog_name = CatalogName::parse("warehouse").unwrap();
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            connector,
            CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([9; 32])),
            ConnectorCodecCategory::WriteHandle,
        ),
        vec![7].into(),
    )
    .into()
}
