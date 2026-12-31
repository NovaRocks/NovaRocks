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

//! Semantic ORDER BY needs a gathered input. Partition ranking requires
//! co-location, leaving the choice of local streams to the selected plan.

use crate::optimizer::operator::SortOp;
use crate::optimizer::property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;

use super::{
    DeriveOutput, DeriveRequired, ordering_from_scalar_sort_keys, window::partition_distribution,
};

impl DeriveOutput for SortOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        let distribution = if self.analytic_partition_exprs.is_empty() {
            DistributionSpec::Gather
        } else {
            children
                .first()
                .map_or(DistributionSpec::Any, |child| child.distribution.clone())
        };
        PhysicalPropertySet {
            distribution,
            ordering: if partition_distribution(scalars, &self.analytic_partition_exprs)
                == DistributionSpec::Gather
            {
                ordering_from_scalar_sort_keys(scalars, &self.items)
            } else {
                // Per-lane ranking cannot satisfy global ORDER BY.
                OrderingSpec::Any
            },
        }
    }
}

impl DeriveRequired for SortOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        vec![PhysicalPropertySet {
            distribution: partition_distribution(scalars, &self.analytic_partition_exprs),
            ordering: OrderingSpec::Any,
        }]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::{ExprKind, SortItem, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::planner::optimizer_bridge::scalar::intern_sort_items;
    use crate::planner::optimizer_bridge::scalar::intern_typed;

    #[test]
    fn output_properties_sort_has_gather_and_ordering() {
        let col_ref = crate::analysis::TypedExpr {
            kind: crate::analysis::ExprKind::ColumnRef {
                column_id: ColumnId(1),
                qualifier: None,
                column: "id".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),
        };
        let mut scalars = ScalarArena::new();
        let op = SortOp {
            items: intern_sort_items(
                &mut scalars,
                &[SortItem {
                    expr: col_ref,
                    asc: true,
                    nulls_first: false,
                }],
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            analytic_partition_exprs: Vec::new(),
            partition_limit: None,
            topn_type: None,
        };
        let props = op.derive_output(&scalars, &[]);
        assert_eq!(props.distribution, DistributionSpec::Gather);
        assert!(matches!(props.ordering, OrderingSpec::Required(_)));
    }

    #[test]
    fn analytic_sort_accepts_existing_colocation() {
        let partition = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: None,
                column: "k".into(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),
        };
        let mut scalars = ScalarArena::new();
        let partition = intern_typed(
            &mut scalars,
            &partition,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let op = SortOp {
            items: vec![],
            analytic_partition_exprs: vec![
                partition,
                scalars.intern(
                    crate::optimizer::scalar::ScalarNode::ColumnRef(ColumnId(8)),
                    scalars.value_type(partition).clone(),
                ),
            ],
            partition_limit: None,
            topn_type: None,
        };

        let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);
        assert_eq!(reqs.len(), 1);
        assert_eq!(
            reqs[0].distribution,
            DistributionSpec::Window(vec![ColumnId(7), ColumnId(8)])
        );
        assert!(PhysicalPropertySet::gather().satisfies(&reqs[0]));
        let input = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(7)]),
            ordering: OrderingSpec::Any,
        };
        assert!(input.satisfies(&reqs[0]));
        assert_eq!(
            op.derive_output(&scalars, &[&input]).distribution,
            input.distribution
        );
    }
}
