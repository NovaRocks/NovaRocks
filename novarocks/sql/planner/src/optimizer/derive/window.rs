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

//! One window group consumes one ordered, colocated input.

use crate::optimizer::operator::WindowOp;
use crate::optimizer::property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::{ScalarArena, ScalarId};

use super::{DeriveOutput, DeriveRequired, scalar_expr_to_column_id};

impl DeriveOutput for WindowOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        let input = super::passthrough::passthrough_output(children);
        if self.required_distribution(scalars) == DistributionSpec::Gather {
            // One stream passes through and gains a column.
            return input;
        }
        // Local redistribution can destroy any instance-wide ordering.
        PhysicalPropertySet {
            distribution: input.distribution,
            ordering: OrderingSpec::Any,
        }
    }
}

impl DeriveRequired for WindowOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        let distribution = self.required_distribution(scalars);
        // The local planner orders partitions after it has placed them.
        let ordering = match self.window_exprs.first() {
            Some(call) if distribution == DistributionSpec::Gather => super::partition_then_order(
                scalars,
                &call.partition_by,
                &call.order_by,
                &self.planning.shared_order,
            ),
            _ => OrderingSpec::Any,
        };
        vec![PhysicalPropertySet {
            distribution,
            ordering,
        }]
    }
}

/// Distribution may use a subset of the complete ordering prefix.
pub(super) fn partition_distribution(scalars: &ScalarArena, keys: &[ScalarId]) -> DistributionSpec {
    let cols = effective_keys(scalars, keys);
    if cols.is_empty() {
        DistributionSpec::Gather
    } else {
        DistributionSpec::Window(cols)
    }
}

pub(crate) fn effective_keys(
    scalars: &ScalarArena,
    keys: &[ScalarId],
) -> Vec<crate::column_id::ColumnId> {
    let mut cols = Vec::new();
    for &key in keys {
        if scalars.data_type(key) == &arrow::datatypes::DataType::Null {
            continue;
        }
        let Some(column) = scalar_expr_to_column_id(scalars, key) else {
            return Vec::new();
        };
        if !scalars.constant_outputs.contains(&column) && !cols.contains(&column) {
            cols.push(column);
        }
    }
    cols
}

impl WindowOp {
    fn required_distribution(&self, scalars: &ScalarArena) -> DistributionSpec {
        self.window_exprs
            .first()
            .map_or(DistributionSpec::Gather, |call| {
                partition_distribution(scalars, &call.partition_by)
            })
    }

    pub(crate) fn unordered_row_number(&self, scalars: &ScalarArena) -> bool {
        matches!(self.window_exprs.as_slice(), [call]
            if call.binding.function_id.as_str() == "builtin.window/row_number/v1"
                && call.order_by.is_empty()
                && !effective_keys(scalars, &call.partition_by).is_empty())
    }
}

#[cfg(test)]
mod tests;
