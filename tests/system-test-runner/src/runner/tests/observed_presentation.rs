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

//! A bounded terminal verdict keeps raw process diagnostics in the original error chain.

use super::super::{finish_observed_scenario, observed_failure_presentation};

#[test]
fn terminal_presentation_does_not_expand_retained_raw_source_canary() {
    let canary = "0123456789abcdef0123456789abcdef";
    let original = std::io::Error::other(format!("actual child tail: {canary}"));
    let error = finish_observed_scenario(Some(original.into()), Ok(()), Ok(())).unwrap_err();
    // The original source remains inspectable; the main terminal path uses
    // this exact bounded formatter instead of anyhow's expanded chain.
    assert!(format!("{error:#}").contains(canary));
    let shown = observed_failure_presentation(&error.context("outer scenario context")).unwrap();
    assert!(shown.contains("primary=true"));
    assert!(!shown.contains(canary));
    assert!(observed_failure_presentation(&anyhow::anyhow!("ordinary")).is_none());
}
