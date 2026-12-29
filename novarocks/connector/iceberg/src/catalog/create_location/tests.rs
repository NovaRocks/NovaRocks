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

use super::should_check_empty;

#[test]
fn only_ordinary_creates_with_an_assigned_path_list_the_transaction_location() {
    let path = "s3://warehouse/orders";
    let root = "s3://bucket--table-s3";
    assert!(should_check_empty(false, Some(path), path));
    assert!(!should_check_empty(false, None, path));
    assert!(!should_check_empty(true, Some(path), path));
    assert!(!should_check_empty(
        false,
        Some("s3://bucket--table-s3/"),
        root
    ));
    assert!(should_check_empty(
        false,
        Some(root),
        "s3://bucket--table-s3/subdir"
    ));
    assert!(should_check_empty(
        false,
        Some(path),
        "s3://warehouse/file--table-s3"
    ));
    assert!(should_check_empty(
        false,
        Some(path),
        "s3a://bucket--table-s3"
    ));
}
