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

//! Set operators: Union, Intersect, Except.
//!
//! UNION ALL can stream with unconstrained distribution. UNION DISTINCT,
//! INTERSECT, and EXCEPT require all rows for the same set key to meet in the
//! same partition; otherwise cross-process execution compares only local
//! fragments.

use crate::common::OutputColumn;
use crate::optimizer::operator::{ExceptOp, IntersectOp, UnionOp};
use crate::optimizer::property::{DistributionSpec, HashSource, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;
use novarocks_scalar_types::PartitionHashAlgorithm;

use super::{DeriveOutput, DeriveRequired};

fn set_hash_source(comparison_columns: &[OutputColumn]) -> HashSource {
    match PartitionHashAlgorithm::for_grouping_keys(
        comparison_columns
            .iter()
            .map(|column| column.value_type.data_type()),
    ) {
        PartitionHashAlgorithm::ExchangeV2 => HashSource::MapSet,
        _ => HashSource::ShuffleJoin,
    }
}

fn set_distribution(columns: &[OutputColumn], source: HashSource) -> PhysicalPropertySet {
    let mut ids = Vec::with_capacity(columns.len());
    for column in columns {
        if column.column_id == crate::column_id::ColumnId::UNSET {
            return PhysicalPropertySet::gather();
        }
        ids.push(column.column_id);
    }
    if ids.is_empty() {
        PhysicalPropertySet::gather()
    } else {
        PhysicalPropertySet {
            distribution: DistributionSpec::HashPartitioned { cols: ids, source },
            ordering: OrderingSpec::Any,
        }
    }
}

fn set_op_required(
    child_output_columns: &[Vec<OutputColumn>],
    comparison_columns: &[OutputColumn],
    n: usize,
) -> Vec<PhysicalPropertySet> {
    if child_output_columns.len() != n {
        return vec![PhysicalPropertySet::gather(); n];
    }
    let source = set_hash_source(comparison_columns);
    child_output_columns
        .iter()
        .map(|columns| set_distribution(columns, source))
        .collect()
}

impl DeriveOutput for UnionOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        _children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        if self.all {
            PhysicalPropertySet::any()
        } else {
            set_distribution(&self.output_columns, set_hash_source(&self.output_columns))
        }
    }
}

impl DeriveRequired for UnionOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        n: usize,
    ) -> Vec<PhysicalPropertySet> {
        if self.all {
            vec![PhysicalPropertySet::any(); n]
        } else {
            set_op_required(&self.child_output_columns, &self.output_columns, n)
        }
    }
}

impl DeriveOutput for IntersectOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        _children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        set_distribution(&self.output_columns, set_hash_source(&self.output_columns))
    }
}

impl DeriveRequired for IntersectOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        n: usize,
    ) -> Vec<PhysicalPropertySet> {
        set_op_required(&self.child_output_columns, &self.output_columns, n)
    }
}

impl DeriveOutput for ExceptOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        _children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        set_distribution(&self.output_columns, set_hash_source(&self.output_columns))
    }
}

impl DeriveRequired for ExceptOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        n: usize,
    ) -> Vec<PhysicalPropertySet> {
        set_op_required(&self.child_output_columns, &self.output_columns, n)
    }
}

#[cfg(test)]
mod tests;
