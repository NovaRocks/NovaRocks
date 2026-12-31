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

use novarocks_catalog::ConnectorControlHost;
use novarocks_connector_api::connector::ConnectorRequestContext;
pub use novarocks_query::connector_read_facts::{
    ConnectorReadError, partition_filter_required, probe_delete_filter, request_control_for,
};
pub fn observe_delete_target(
    control: &ConnectorControlHost,
    original: &crate::write_target::ConnectorWriteTargetBinding,
    context: &ConnectorRequestContext,
) -> Result<
    Option<novarocks_connector_api::connector::read_stack::ConnectorDeleteTargetFacts>,
    ConnectorReadError,
> {
    observe_delete_target_on_ref(control, original, context, None)
}

pub fn observe_delete_target_on_ref(
    control: &ConnectorControlHost,
    original: &crate::write_target::ConnectorWriteTargetBinding,
    context: &ConnectorRequestContext,
    reference: Option<&str>,
) -> Result<
    Option<novarocks_connector_api::connector::read_stack::ConnectorDeleteTargetFacts>,
    ConnectorReadError,
> {
    use novarocks_connector_api::connector::read_stack::ConnectorReadOriginalTableObservation;
    let Some(source) = original.metadata().source_read_facts() else {
        return Ok(None);
    };
    let read = control.read_for_planning_pin(original.planning_pin())?;
    let request = request_control_for(&read, context)?;
    request
        .observe_delete_target_on_ref(
            &ConnectorReadOriginalTableObservation {
                table: original.handle().clone(),
                source: source.clone(),
            },
            reference,
        )
        .map_err(ConnectorReadError::from)
}
