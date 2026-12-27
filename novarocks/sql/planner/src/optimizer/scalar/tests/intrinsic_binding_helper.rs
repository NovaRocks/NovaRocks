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

use super::super::*;

#[test]
fn structural_window_and_table_bindings_keep_their_row_boundaries() {
    let arena = ScalarArena::new();
    let window = test_window_binding(&arena, "row_number", &[], DataType::Int64, false);
    let table = test_table_binding(&arena, "unnest", &[], &[]);
    assert_eq!(
        window.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated
    );
    assert_eq!(
        table.semantics.intrinsic_row_error,
        novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
    );
    for binding in [window, table] {
        assert!(
            binding
                .semantics
                .intrinsic_row_error
                .is_valid_for_kind(binding.kind)
        );
    }
}
