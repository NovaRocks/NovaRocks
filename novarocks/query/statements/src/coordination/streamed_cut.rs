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

use crate::statement_error::StatementError;
use novarocks_execution_types::TaskIdentity;
/// Minted only after this original pump consumed Root End, drained its
/// real delivery/read slots and obtained its accepted completion or exact Internal Ready. Moving this
/// token out is not P retirement: the original exit owner consumes it only
/// after the relay work and its captures have actually returned.
pub(crate) struct StatementProducerCut {
    source: crate::admitted_query_context::StreamedComputationCutHandle,
    _activation: novarocks_coordination_types::AttemptActivationIdentity,
    _root: TaskIdentity,
    sealing: Result<(), StatementError>,
}
impl StatementProducerCut {
    pub(crate) fn new(
        source: crate::admitted_query_context::StreamedComputationCutHandle,
        activation: novarocks_coordination_types::AttemptActivationIdentity,
        root: TaskIdentity,
    ) -> Self {
        let sealing = source.seal_producer();
        Self {
            source,
            _activation: activation,
            _root: root,
            sealing,
        }
    }

    pub(crate) fn is_for(
        &self,
        source: &crate::admitted_query_context::StreamedComputationCutHandle,
    ) -> bool {
        self.source.same_source(source)
    }
    pub(crate) async fn retire_after_pump_exit(self) -> Result<(), StatementError> {
        self.sealing.clone()?;
        let source = self.source.clone();
        source.retire_after_pump_exit(self).await
    }
}
