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

use super::{
    AggregateMaintenanceContract, AggregateMaintenanceError, AggregateMaintenanceUpdate,
    AggregateMaintenanceValue, Operation,
};
use crate::{KernelEvaluationControl, KernelFailure, kernel_control::invalid};

/// The state for these calls is their previous original visible result. A
/// selected net non-NULL change invalidates that result for the whole group.
pub struct AggregateRecomputeDelta {
    contract: AggregateMaintenanceContract,
    changed: bool,
}

impl AggregateMaintenanceContract {
    pub fn recompute_delta(&self) -> Result<AggregateRecomputeDelta, KernelFailure> {
        if self.0.operation != Operation::Recompute {
            return Err(invalid(
                "aggregate does not have ordinary-call recompute state",
            ));
        }
        Ok(AggregateRecomputeDelta {
            contract: self.clone(),
            changed: false,
        })
    }
}

impl AggregateRecomputeDelta {
    /// The caller passes net multiplicity, after cancellation by the bound
    /// ordinary argument's equality (COUNT DISTINCT uses DISTINCT equality).
    pub fn add(
        &mut self,
        input: AggregateMaintenanceValue<'_>,
        weight: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), AggregateMaintenanceError> {
        let changed = super::observed(control, |work| {
            work.step()?;
            Ok(self.contract.checked_input(Some(input))?.is_some() && weight != 0)
        })?;
        self.changed |= changed;
        Ok(())
    }

    pub fn merge(&mut self, other: Self) -> Result<(), KernelFailure> {
        if self.contract != other.contract {
            return Err(invalid(
                "aggregate recompute deltas use different maintenance contracts",
            ));
        }
        self.changed |= other.changed;
        Ok(())
    }

    /// The original ordinary aggregate supplies this exact result cell,
    /// including a NULL cell for an empty AVG and a zero value for an empty
    /// COUNT DISTINCT. Callers route a changed group to the same To input.
    pub fn apply<'row>(
        self,
        previous: AggregateMaintenanceValue<'row>,
    ) -> Result<AggregateMaintenanceUpdate<AggregateMaintenanceValue<'row>>, KernelFailure> {
        let result = self.contract.result();
        if previous.array.data_type() != result.data_type()
            || (previous.is_null() && !result.nullable())
        {
            return Err(invalid(
                "previous aggregate result differs from the bound return type",
            ));
        }
        Ok(if self.changed {
            AggregateMaintenanceUpdate::NeedsRecompute
        } else {
            AggregateMaintenanceUpdate::Ready(previous)
        })
    }
}
