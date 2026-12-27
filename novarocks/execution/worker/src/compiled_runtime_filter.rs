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

//! Resolve a frozen scan's dynamic filters against that node's compiled
//! value consumers. Required-scope gates are opened by the FE.

use novarocks_connector_types::StaticScanDynamicFilter;
use novarocks_local_program::FilterConsumerAtExpr;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompiledRuntimeFilterBindingError {
    MissingDynamicConsumer { filter: u32 },
    MultipleDynamicConsumers { filter: u32, count: usize },
}
impl std::fmt::Display for CompiledRuntimeFilterBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingDynamicConsumer { filter } => write!(
                f,
                "frozen dynamic filter of runtime filter {filter} has no scan-source consumer binding at this scan"
            ),
            Self::MultipleDynamicConsumers { filter, count } => write!(
                f,
                "frozen dynamic filter of runtime filter {filter} corresponds to {count} scan-source consumer bindings, not exactly one"
            ),
        }
    }
}
impl std::error::Error for CompiledRuntimeFilterBindingError {}
impl novarocks_execution_types::failure::FailureProjection for CompiledRuntimeFilterBindingError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let code = match self {
            Self::MissingDynamicConsumer { .. } => 9314,
            Self::MultipleDynamicConsumers { .. } => 9315,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// A compiled consumer already carries its channel and binding identities.
/// Each requested channel must resolve to one site on this scan.
pub fn validate_scan_dynamic_filters(
    dynamic_filters: &[StaticScanDynamicFilter],
    consumers: &[FilterConsumerAtExpr],
) -> Result<(), CompiledRuntimeFilterBindingError> {
    use CompiledRuntimeFilterBindingError as Refusal;
    let mut by_filter = BTreeMap::<u32, usize>::new();
    for site in consumers {
        *by_filter.entry(site.consumer.channel_id()).or_default() += 1;
    }
    for dynamic in dynamic_filters {
        let filter = dynamic.filter_id();
        match by_filter.get(&filter).copied() {
            Some(1) => {}
            None | Some(0) => return Err(Refusal::MissingDynamicConsumer { filter }),
            Some(count) => return Err(Refusal::MultipleDynamicConsumers { filter, count }),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::compiled_scan_binding::tests::{ScanMembershipKey, layout};

    use super::*;
    fn dynamic(filter_id: u32) -> StaticScanDynamicFilter {
        StaticScanDynamicFilter::new(filter_id, Arc::from("v0"))
    }

    #[test]
    fn a_dynamic_filter_without_its_consumer_binding_is_refused() {
        let key = ScanMembershipKey::new(&layout());
        assert_eq!(
            validate_scan_dynamic_filters(&[dynamic(8)], &[key.consumer(3)]),
            Err(CompiledRuntimeFilterBindingError::MissingDynamicConsumer { filter: 8 })
        );
    }

    #[test]
    fn two_consumer_bindings_of_one_dynamic_filter_are_refused() {
        let key = ScanMembershipKey::new(&layout());
        let error =
            validate_scan_dynamic_filters(&[dynamic(7)], &[key.consumer(3), key.consumer(5)])
                .expect_err("one dynamic filter, two bindings");
        assert_eq!(
            error,
            CompiledRuntimeFilterBindingError::MultipleDynamicConsumers {
                filter: 7,
                count: 2
            }
        );
    }
}
