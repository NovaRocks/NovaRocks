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

//! Access to the writer payload held by the admitted write session.
use crate::query_execution::write_session::ConnectorWriteSession;
use novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan;
use novarocks_connector_types::ConnectorEncodedPayload;
use novarocks_physical_plan::WriteTargetOrdinal;
use novarocks_query::preparation::package_writes::WriteRecipeSession;
use std::sync::Arc;
impl WriteRecipeSession for ConnectorWriteSession {
    fn write_targets(&self) -> &[ConnectorWriteTargetPlan] {
        self.targets()
    }
    fn writer_handle_payload(
        &self,
        ordinal: WriteTargetOrdinal,
    ) -> Result<Arc<ConnectorEncodedPayload>, String> {
        self.writer_payload(ordinal)
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
pub(crate) mod tests;
