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

//! Check internal load operation codes and column classification.

use super::*;

#[test]
fn constant_matches_starrocks_protocol() {
    assert_eq!(LOAD_OP_COLUMN, "__op");
}

#[test]
fn reserved_variants_have_starrocks_aligned_numeric_values() {
    assert_eq!(LoadOp::Upsert.as_i8(), 0);
    assert_eq!(LoadOp::Delete.as_i8(), 1);
}

#[test]
fn helper_recognizes_load_op_column() {
    assert!(is_load_op_column("__op"));
    assert!(!is_load_op_column("_op"));
    assert!(!is_load_op_column("__op_v2"));
    assert!(!is_load_op_column(""));
}
