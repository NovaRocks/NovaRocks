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

//! Contrast a public empty union with the private nonempty null-node invoice.
use super::*;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::alloc::Layout;

#[test]
fn raw_empty_union_constructor_keeps_zero_length_sdk_success_without_typed_admission() {
    for mode in [
        arrow_schema::UnionMode::Sparse,
        arrow_schema::UnionMode::Dense,
    ] {
        let ty = DataType::Union(arrow_schema::UnionFields::empty(), mode);
        let mut exact = |_: Layout| Ok::<_, std::convert::Infallible>(());
        let mut opaque = |_| Ok::<_, std::convert::Infallible>(());
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
        preflight_null_arrow_structure_observed(&ty, 0, &mut creation, &mut |_| Ok(())).unwrap();
        let actual = arrow_array::new_empty_array(&ty);
        assert_eq!(actual.len(), 0);
        assert_eq!(actual.data_type(), &ty);
        assert!(matches!(
            null_node(
                &ty,
                0,
                &mut take_host::CopyInvoiceTotals::default(),
                false,
                &mut |_| Ok::<_, CopyError>(())
            ),
            Err(CopyError::Invalid(_))
        ));
    }
}
