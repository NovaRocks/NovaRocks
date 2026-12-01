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

use super::*;
use novarocks_value_arrays::variant::EMPTY_METADATA;

#[test]
fn variant_named_access_preserves_exact_native_null_and_absence() {
    let metadata = [1, 2, 0, 1, 2, b'a', b'b'];
    // Name order a, b differs from physical payload order b, a.
    let object = [2, 2, 0, 1, 2, 0, 3, 12, 9, 0];
    let value = VariantRef::from_parts(&metadata, &object).unwrap();
    let a = subscript(value, Key::Field("a"), |_| Ok(()))
        .ok()
        .flatten()
        .unwrap();
    let b = subscript(value, Key::Field("b"), |_| Ok(()))
        .ok()
        .flatten()
        .unwrap();
    assert!(matches!(
        a.value().kind(),
        ValueKind::Primitive(Primitive::Null)
    ));
    assert_eq!(b.value().bytes(), &[12, 9]);
    assert!(
        subscript(value, Key::Field("missing"), |_| Ok(()))
            .ok()
            .flatten()
            .is_none()
    );
    assert!(matches!(
        subscript(value, Key::Index(0), |_| Ok(())),
        Err(RowFailure::VariantSubscript(SubscriptError::ExpectedArray(
            "object"
        )))
    ));
}

#[test]
fn variant_array_access_uses_one_based_bigint_bounds() {
    let bytes = [3, 1, 0, 2, 12, 42];
    let value = VariantRef::from_parts(&EMPTY_METADATA, &bytes).unwrap();
    let item = subscript(value, Key::Index(1), |_| Ok(()))
        .ok()
        .flatten()
        .unwrap();
    assert!(matches!(
        item.value().kind(),
        ValueKind::Primitive(Primitive::Int8(42))
    ));
    assert!(matches!(
        subscript(value, Key::Index(i64::MAX), |_| Ok(())),
        Err(RowFailure::VariantSubscript(SubscriptError::OutOfBounds {
            index: i64::MAX,
            len: 1
        }))
    ));
    assert!(matches!(
        subscript(value, Key::Index(0), |_| Ok(())),
        Err(RowFailure::VariantSubscript(SubscriptError::Zero))
    ));
    assert!(matches!(
        subscript(value, Key::Index(-1), |_| Ok(())),
        Err(RowFailure::VariantSubscript(SubscriptError::Negative(-1)))
    ));
    assert!(matches!(
        subscript(value, Key::Index(1), |_| Err(KernelFailure::Cancelled)),
        Err(RowFailure::Outer(KernelFailure::Cancelled))
    ));
}
