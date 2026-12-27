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

#[cfg(novarocks_dev_controls)]
use super::*;
pub(crate) use novarocks_query::service::read_action::*;
#[cfg(novarocks_dev_controls)]
impl CoordinatorQuerySession {
    pub(super) fn finish_observed_read_handoff<'session>(
        &'session self,
        statement: StatementToken,
        target: Option<(String, StatementToken)>,
        result: &StatementResult,
    ) -> impl Future<Output = Result<(), QueryServiceError>> + use<'session> {
        let failure = match result {
            StatementResult::StreamingQuery(stream) => Some(stream.failure_view()),
            _ => None,
        };
        async move {
            if let (Some(failure), Some(control)) = (failure, &self.service.result_handoff) {
                control
                    .before_protocol(statement, target, failure)
                    .await
                    .map_err(internal_error)?;
            }
            Ok(())
        }
    }
}
