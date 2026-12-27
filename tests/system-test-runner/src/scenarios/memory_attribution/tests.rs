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

//! Check that the same ordered search boundary observed the real refusal.
use super::*;

#[test]
fn regexp_requires_the_original_common_checkpoint_before_exit() {
    let arrival = format!("{REGEXP_SEARCH_BEFORE_FLUSH} offset=256");
    let refusal = format!("{REGEXP_SEARCH_FLUSH_REFUSED} offset=256 pending=9");
    let stopped = format!("{REGEXP_SEARCH_STOPPED} offset=256");
    let other = format!("{REGEXP_SEARCH_FLUSH_REFUSED} offset=512 pending=9");
    let callback = format!(
        "{} offset=256",
        novarocks_observation_markers::REGEXP_SEARCH_PROGRESS
    );
    let verify = |lines: [&String; 3]| search_refusal(lines.into_iter().map(String::as_str), 256);
    assert_eq!(verify([&arrival, &refusal, &stopped]).unwrap(), (9, 256));
    assert!(verify([&arrival, &callback, &stopped]).is_err());
    assert!(verify([&arrival, &other, &stopped]).is_err());
    assert!(verify([&arrival, &stopped, &refusal]).is_err());
    assert!(verify([&refusal, &arrival, &stopped]).is_err());
}
