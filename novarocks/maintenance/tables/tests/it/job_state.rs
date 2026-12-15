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

use novarocks_table_maintenance::runtime::MaintenanceJobState;

#[test]
fn local_stop_and_failure_before_an_effect_have_distinct_terminal_names() {
    for (state, name) in [
        (MaintenanceJobState::PreEffectFailed, "PRE_EFFECT_FAILED"),
        (MaintenanceJobState::LocallyCancelled, "LOCALLY_CANCELLED"),
    ] {
        assert!(state.is_terminal());
        assert_eq!(state.as_str(), name);
    }
}
