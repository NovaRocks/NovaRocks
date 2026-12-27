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

//! The original Connector completion Source binds actual selected read facts.
use super::ConnectorReadError;
use novarocks_connector_api::connector::read_stack::ConnectorReadRequestControlFactory;
use novarocks_resource_api::SharedDependency;

pub(super) fn planning_dependencies(
    factory: &dyn ConnectorReadRequestControlFactory,
) -> Result<Vec<SharedDependency>, ConnectorReadError> {
    let mut dependencies = Vec::new();
    factory
        .visit_planning_dependencies(&mut |fact| {
            if !dependencies.contains(fact) {
                dependencies.push(fact.clone());
            }
            Ok(())
        })
        .map_err(ConnectorReadError::from)?;
    Ok(dependencies)
}

#[cfg(test)]
mod tests;
