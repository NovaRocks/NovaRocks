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

#[test]
fn hidden_boolean_operators() {
    check("__operator_not", &[boolean(true)], boolean(false));
    check("__operator_like", &[text("éx"), text("_x")], boolean(true));
    check(
        "__operator_like",
        &[text("a%b"), text("a#%b"), text("#")],
        boolean(true),
    );
}

#[test]
fn invalid_escape_is_a_demanded_row_failure() {
    invalid(
        "__operator_like",
        &[text("a"), text("!a"), text("!")],
        boolean(false),
        "Escape character must be followed by '%', '_' or the escape character itself",
    );
    invalid(
        "__operator_like",
        &[text("a"), text("%"), text("!!")],
        boolean(false),
        "Escape string must be a single character",
    );
    cancel_long_call("__operator_like", &[text(&"a".repeat(32768)), text("%a")]);
}

#[test]
fn escape_adds_the_diagnostic_budget_to_boolean_output() {
    let requests = |input: &[Column]| {
        prepare("__operator_like", input)
            .invocation_resource_profile()
            .unwrap()
            .requests(9)
            .unwrap()
    };
    let simple = requests(&[text("abc"), text("a%")]);
    let escape = requests(&[text("abc"), text("a%"), text("!")]);
    assert_eq!(
        escape.bytes() - simple.bytes(),
        9 * (2 * size_of::<novarocks_functions::RowDataError>()
            + novarocks_functions::MAX_ROW_ERROR_MESSAGE_BYTES)
    );
}
