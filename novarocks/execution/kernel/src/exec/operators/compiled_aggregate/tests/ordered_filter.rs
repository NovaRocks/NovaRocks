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

//! An aggregate that feeds a TopN publishes its bound from every driver that
//! completes groups. The recorded producer endpoints are private to the pipeline.
use crate::exec::operators::compiled_grouped_topn::tests::ordered_tests::scan_consumer_tests::pipeline_tests::complete_tests::{
    CompleteMode, run_complete,
};

#[test]
fn every_completing_driver_owns_one_ordered_endpoint_and_results_are_unchanged() {
    for mode in [
        CompleteMode::Single,
        CompleteMode::ZeroCalls,
        CompleteMode::FinalMerge,
    ] {
        for dop in [1, 2] {
            for live in [false, true] {
                run_complete(mode, dop, live);
            }
        }
    }
}
