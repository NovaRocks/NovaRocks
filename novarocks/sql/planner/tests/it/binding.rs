// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use novarocks_sql::binding::SqlTableBindingAllocator;
use std::num::NonZeroU64;

#[test]
fn sqlx2_binding_token_is_scoped_and_nonzero() {
    let mut first = SqlTableBindingAllocator::try_new_for_test(NonZeroU64::new(17).unwrap())
        .expect("first allocator");
    let second = SqlTableBindingAllocator::try_new_for_test(NonZeroU64::new(18).unwrap())
        .expect("second allocator");
    let first_scope = first.scope();
    let second_scope = second.scope();
    let binding = first.allocate().expect("first binding");

    assert_eq!(binding.scope(), first_scope);
    assert_eq!(binding.ordinal().get(), 1);
    assert!(binding.belongs_to(first_scope));
    assert!(!binding.belongs_to(second_scope));
    assert_eq!(first_scope.get(), NonZeroU64::new(17).unwrap());
}
