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

//! TopN: Partial / Final[split]. See search.rs comments for the rationale.

use crate::optimizer::operator::{TopNOp, TopNPhase};
use crate::optimizer::property::{DistributionSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;

use super::{DeriveOutput, DeriveRequired, ordering_from_scalar_sort_keys};

impl DeriveOutput for TopNOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        if !matches!(self.phase, TopNPhase::Final) {
            // Sender-local order is not a global ordering. Reduction keeps
            // each row on the same input partition.
            let mut properties = PhysicalPropertySet::any();
            if let Some(input) = children.first() {
                properties.distribution = input.distribution.clone();
            }
            return properties;
        }
        PhysicalPropertySet {
            distribution: DistributionSpec::Gather,
            ordering: ordering_from_scalar_sort_keys(scalars, &self.items),
        }
    }
}

impl DeriveRequired for TopNOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        let req = match (&self.phase, self.is_split) {
            (TopNPhase::Partial | TopNPhase::Local { .. }, _) => PhysicalPropertySet::any(),
            (TopNPhase::Final, true) => PhysicalPropertySet::any(),
            (TopNPhase::Final, false) => PhysicalPropertySet::gather(),
        };
        vec![req]
    }
}

#[cfg(test)]
mod tests;
