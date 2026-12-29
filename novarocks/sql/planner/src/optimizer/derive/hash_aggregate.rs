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

//! HashAggregate output / required derivation. Five modes:
//! Single / Local / Global / DistinctLocal / DistinctGlobal.

use crate::column_id::ColumnId;
use crate::optimizer::operator::{AggMode, PhysicalHashAggregateOp};
use novarocks_scalar_types::PartitionHashAlgorithm;

use crate::optimizer::property::{DistributionSpec, HashSource, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;

use super::{DeriveOutput, DeriveRequired, scalar_exprs_to_column_ids};

fn grouping_distribution<'a>(
    cols: Vec<ColumnId>,
    types: impl IntoIterator<Item = &'a novarocks_scalar_types::FunctionValueType>,
) -> DistributionSpec {
    let source = match PartitionHashAlgorithm::for_grouping_value_types(types) {
        PartitionHashAlgorithm::ExchangeV2 => HashSource::MapGrouping,
        PartitionHashAlgorithm::VariantGroupingV1 => HashSource::VariantGrouping,
        _ => HashSource::ShuffleAgg,
    };
    DistributionSpec::hash_partitioned(cols, source)
}

impl PhysicalHashAggregateOp {
    /// One task must produce a group that exists without any input row.
    fn routes_raw_groups(&self) -> bool {
        self.output_layout.empty_groups.is_empty()
            && self
                .aggregates
                .iter()
                .any(|call| call.source.requires_raw_group_input())
    }
}

impl DeriveOutput for PhysicalHashAggregateOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        match self.mode {
            AggMode::Local | AggMode::DistinctLocal => return PhysicalPropertySet::any(),
            AggMode::Single if !self.routes_raw_groups() => return PhysicalPropertySet::gather(),
            AggMode::Single | AggMode::Global | AggMode::DistinctGlobal => {}
        }

        if self.group_by.is_empty() {
            return PhysicalPropertySet::gather();
        }
        let Some(child) = children.first() else {
            return PhysicalPropertySet::any();
        };
        let distribution = match &child.distribution {
            DistributionSpec::Gather => DistributionSpec::Gather,
            DistributionSpec::HashPartitioned { cols, source }
                if *source != HashSource::VariantGrouping =>
            {
                let mut mapped = Vec::with_capacity(cols.len());
                for &col in cols {
                    let Some((_, output)) = self
                        .group_by
                        .iter()
                        .zip(&self.output_layout.group_key_columns)
                        .find(|&(&expr, _)| {
                            super::scalar_expr_to_column_id(scalars, expr) == Some(col)
                        })
                    else {
                        return PhysicalPropertySet::any();
                    };
                    mapped.push(output.column_id);
                }
                DistributionSpec::HashPartitioned {
                    cols: mapped,
                    source: *source,
                }
            }
            _ => DistributionSpec::Any,
        };
        PhysicalPropertySet {
            distribution,
            ordering: OrderingSpec::Any,
        }
    }
}

impl DeriveRequired for PhysicalHashAggregateOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        match self.mode {
            AggMode::Single if !self.routes_raw_groups() => vec![PhysicalPropertySet::gather()],
            AggMode::Local | AggMode::DistinctLocal => vec![PhysicalPropertySet::any()],
            AggMode::Single | AggMode::Global | AggMode::DistinctGlobal => {
                let cols = scalar_exprs_to_column_ids(scalars, &self.group_by).unwrap_or_default();
                if cols.is_empty() {
                    vec![PhysicalPropertySet::gather()]
                } else {
                    vec![PhysicalPropertySet {
                        distribution: grouping_distribution(
                            cols,
                            self.group_by.iter().map(|id| scalars.value_type(*id)),
                        ),
                        ordering: OrderingSpec::Any,
                    }]
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
