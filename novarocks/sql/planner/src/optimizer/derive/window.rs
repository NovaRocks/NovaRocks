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

use super::{
    DeriveOutput, DeriveRequired, scalar_expr_to_column_id, window_ordering_from_scalar_keys,
};

impl DeriveOutput for WindowOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        super::passthrough::passthrough_output(children)
    }
}

impl DeriveRequired for WindowOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        let ordering = self
            .window_exprs
            .first()
            .map(|win| window_ordering_from_scalar_keys(scalars, &win.partition_by, &win.order_by))
            .unwrap_or(OrderingSpec::Any);
        let distribution = self
            .window_exprs
            .first()
            .map_or(DistributionSpec::Gather, |win| {
                partition_distribution(scalars, &win.partition_by)
            });
        vec![PhysicalPropertySet {
            distribution,
            ordering,
        }]
    }
}

/// Distribution may use a subset of the complete ordering prefix.
pub(super) fn partition_distribution(scalars: &ScalarArena, keys: &[ScalarId]) -> DistributionSpec {
    let mut cols = Vec::new();
    for &key in keys {
        if scalars.data_type(key) == &arrow::datatypes::DataType::Null {
            continue;
        }
        let Some(column) = scalar_expr_to_column_id(scalars, key) else {
            return DistributionSpec::Gather;
        };
        if !scalars.constant_outputs.contains(&column) && !cols.contains(&column) {
            cols.push(column);
        }
    }
    if cols.is_empty() {
        DistributionSpec::Gather
    } else {
        DistributionSpec::shuffle_agg(cols)
    }
}

#[cfg(test)]
mod tests;
