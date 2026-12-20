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

use novarocks_local_program::FilterMembershipSchemaError;
use novarocks_scalar_types::FunctionValueType;

/// The comparator this plan's ordered runtime filter is compared under.
///
/// Both the wire contract and the facts an attempt deploys from name the
/// comparator by digest, and they must name the same one. Deriving it once
/// here is what makes that true by construction rather than by review.
pub fn runtime_filter_comparator_digest(
    filter: &novarocks_physical_plan::RuntimeFilter,
) -> Result<Option<[u8; 32]>, String> {
    let novarocks_physical_plan::RuntimeFilterDomain::Ordered { key, .. } = &filter.domain else {
        return Ok(None);
    };
    let (comparator_digest, _) =
        runtime_filter_order_digests(&key.ty, key.direction, key.null_ordering)?;
    Ok(Some(comparator_digest))
}

fn runtime_filter_order_digests(
    value_type: &FunctionValueType,
    direction: novarocks_physical_plan::SortDirection,
    null_ordering: novarocks_physical_plan::NullOrdering,
) -> Result<([u8; 32], [u8; 32]), String> {
    runtime_filter_order_digests_observed(value_type, direction, null_ordering, || Ok(())).map_err(
        |error: FilterMembershipSchemaError| match error {
            FilterMembershipSchemaError::UnsupportedType => {
                "runtime-filter ordered key type is unsupported".to_string()
            }
            FilterMembershipSchemaError::TimezoneLengthOverflow { .. } => {
                "runtime-filter timezone length exceeds u32".to_string()
            }
            other => other.detail().to_string(),
        },
    )
}

/// Feed the same canonical bytes into both fixed-size digest states. No
/// timezone-dependent temporary Vec or assumed fixed key size is allocated.
fn runtime_filter_order_digests_observed<E: From<FilterMembershipSchemaError>>(
    value_type: &FunctionValueType,
    direction: novarocks_physical_plan::SortDirection,
    null_ordering: novarocks_physical_plan::NullOrdering,
    observe: impl FnMut() -> Result<(), E>,
) -> Result<([u8; 32], [u8; 32]), E> {
    use novarocks_local_program::{FilterNullOrder, FilterSortDirection};
    novarocks_local_program::single_key_ordered_filter_digests_observed(
        match direction {
            novarocks_physical_plan::SortDirection::Ascending => FilterSortDirection::Ascending,
            novarocks_physical_plan::SortDirection::Descending => FilterSortDirection::Descending,
        },
        match null_ordering {
            novarocks_physical_plan::NullOrdering::First => FilterNullOrder::First,
            novarocks_physical_plan::NullOrdering::Last => FilterNullOrder::Last,
        },
        |emit| {
            novarocks_local_program::visit_ordered_filter_key_type(
                value_type.data_type(),
                value_type.value_type().temporal(),
                emit,
            )
        },
        observe,
    )
}

#[cfg(test)]
mod tests;
