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

use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowClass;

pub(super) struct GovernedWireRole {
    control: StatementService,
    root: novarocks_query::test_support::AdmittedQuery,
    window: novarocks_query_results::ResultWindowGrant,
}
impl GovernedWireRole {
    pub(super) fn new() -> Self {
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        control.admission.open();
        let (root, window) = control.test_window(ResultWindowClass::Client);

        Self {
            control,
            root,
            window,
        }
    }
    pub(super) fn root_window_alias(&self) -> novarocks_query_results::ResultWindowAlias {
        self.window.retain_alias()
    }
    pub(super) fn finish(self) -> Result<(), novarocks_query_results::ResultCapacitySnapshot> {
        drop(self.window);
        self.root.statement.settle();

        self.control.admission.close();
        let snapshot = self.control.results.snapshot();
        if snapshot.held_positions == [0; 4] {
            Ok(())
        } else {
            Err(snapshot)
        }
    }
}
