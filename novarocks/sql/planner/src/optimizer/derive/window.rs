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

//! Window operator. Output preserves child ordering. Global window signatures
//! (empty PARTITION BY) require Gather. Partitioned signatures may use the
//! common subset of column-ref PARTITION BY keys shared by all window exprs;
//! disjoint keys or non-column partition expressions fall back to Gather.
//! Required properties include both partition distribution and the physical
//! ordering required by the first window signature.

use crate::column_id::ColumnId;
use crate::optimizer::operator::{ScalarWindowSpec, WindowOp};
use crate::optimizer::property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;

use super::{
    DeriveOutput, DeriveRequired, scalar_expr_to_column_id, window_ordering_from_scalar_keys,
};

impl DeriveOutput for WindowOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        let ordering = children
            .first()
            .map(|props| props.ordering.clone())
            .unwrap_or(OrderingSpec::Any);
        let distribution = common_window_partition_distribution(scalars, &self.window_exprs);
        PhysicalPropertySet {
            distribution,
            ordering,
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
        let ordering = self
            .window_exprs
            .first()
            .map(|win| window_ordering_from_scalar_keys(scalars, &win.partition_by, &win.order_by))
            .unwrap_or(OrderingSpec::Any);
        let distribution = common_window_partition_distribution(scalars, &self.window_exprs);
        vec![PhysicalPropertySet {
            distribution,
            ordering,
        }]
    }
}

fn common_window_partition_distribution(
    scalars: &ScalarArena,
    window_exprs: &[ScalarWindowSpec],
) -> DistributionSpec {
    let Some(cols) = common_window_partition_cols(scalars, window_exprs) else {
        return DistributionSpec::Gather;
    };
    DistributionSpec::shuffle_agg(cols)
}

fn common_window_partition_cols(
    scalars: &ScalarArena,
    window_exprs: &[ScalarWindowSpec],
) -> Option<Vec<ColumnId>> {
    let mut common: Option<Vec<_>> = None;
    for win in window_exprs {
        if win.partition_by.is_empty() {
            return None;
        }
        let mut current = Vec::new();
        for expr in &win.partition_by {
            let column = scalar_expr_to_column_id(scalars, *expr)?;
            if !current.contains(&column) {
                current.push(column);
            }
        }
        if current.is_empty() {
            return None;
        }
        match &mut common {
            None => common = Some(current),
            Some(common_cols) => {
                common_cols.retain(|column| current.contains(column));
                if common_cols.is_empty() {
                    return None;
                }
            }
        }
    }
    common
}

#[cfg(test)]
mod tests;
