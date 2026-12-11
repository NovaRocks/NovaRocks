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

use std::sync::Arc;

use crate::legacy_catalogue::shared_installed_builtin_owner_catalogue;
use arrow_array::{Array, ArrayRef, BinaryArray, BinaryViewArray, StringArray, StringViewArray};
use novarocks_functions::EvaluatedArgument;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionValueType;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::scalar::ExpectedRow;
use novarocks_functions::testkit::scalar::ScalarCase;
use novarocks_functions::testkit::scalar::check_scalar;

fn check_reverse(catalog: &PureEngineFunctionCatalog, input: ArrayRef, expected: ArrayRef) {
    let result = FunctionValueType::new(input.data_type().clone(), true);
    let arguments = [FunctionArgument::Value {
        value_type: result.clone(),
        constant: None,
    }];
    let call = CallCase::scalar("reverse", catalog, CallBinding::User("reverse"), &arguments);
    let runtime = [EvaluatedArgument::Column(&input)];
    let rows = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
    ];
    let mut case = ScalarCase::new(call, input.len(), &runtime, &result, Some(&expected), &rows);
    case.additional_selection = Some(&[0, 2, 3, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn reverse_preserves_code_point_order_and_carrier() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let input = vec![Some("a\u{301}"), Some(""), None, Some("  é中👩‍💻"), None];
    let expected = vec![Some("\u{301}a"), Some(""), None, Some("💻‍👩中é  "), None];
    check_reverse(
        &catalog,
        Arc::new(StringArray::from(input.clone())),
        Arc::new(StringArray::from(expected.clone())),
    );
    check_reverse(
        &catalog,
        Arc::new(StringViewArray::from(input)),
        Arc::new(StringViewArray::from(expected)),
    );
}

#[test]
fn reverse_preserves_arbitrary_bytes_and_carrier() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let input: [Option<&[u8]>; 5] = [
        Some(b"0123456789abcdef\0\xff"),
        Some(b""),
        None,
        Some(b"\xffa"),
        None,
    ];
    let expected: [Option<&[u8]>; 5] = [
        Some(b"\xff\0fedcba9876543210"),
        Some(b""),
        None,
        Some(b"a\xff"),
        None,
    ];
    check_reverse(
        &catalog,
        Arc::new(BinaryArray::from(input.to_vec())),
        Arc::new(BinaryArray::from(expected.to_vec())),
    );
    check_reverse(
        &catalog,
        Arc::new(BinaryViewArray::from(input.to_vec())),
        Arc::new(BinaryViewArray::from(expected.to_vec())),
    );
}
