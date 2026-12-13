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

use arrow::datatypes::DataType;
use novarocks_scalar_types::{TemporalType, ValueKind, ValueTypeRef};

/// Grouping can equate different representations, such as signed zeros
/// or the same instant in different zones, even inside a composite key.
#[recursive::recursive]
pub(crate) fn ambiguous_group_representative(value: &ValueTypeRef) -> bool {
    matches!(
        value.kind(),
        ValueKind::Scalar(DataType::Float32 | DataType::Float64)
            | ValueKind::Temporal(
                TemporalType::TimeWithTimeZone(_) | TemporalType::TimestampWithTimeZone(_)
            )
    ) || (0..value.child_count()).any(|index| {
        value
            .child_type_at(index)
            .is_some_and(ambiguous_group_representative)
    })
}

#[cfg(test)]
mod tests;
