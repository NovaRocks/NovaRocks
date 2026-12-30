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

//! Matching consumes complete ordered partitions, like a window group.

use crate::optimizer::operator::RowPatternOp;
use crate::optimizer::property::{DistributionSpec, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;

use super::{DeriveOutput, DeriveRequired};

impl DeriveOutput for RowPatternOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        // A match leaves on the instance that holds its partition.
        PhysicalPropertySet {
            distribution: super::passthrough::passthrough_output(children).distribution,
            ordering: OrderingSpec::Any,
        }
    }
}

impl DeriveRequired for RowPatternOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        let distribution = super::window::partition_distribution(scalars, &self.spec.partition_by);
        let ordering = if distribution == DistributionSpec::Gather {
            super::partition_then_order(
                scalars,
                &self.spec.partition_by,
                &self.spec.order_by,
                &[],
            )
        } else {
            OrderingSpec::Any
        };
        vec![PhysicalPropertySet {
            distribution,
            ordering,
        }]
    }
}
