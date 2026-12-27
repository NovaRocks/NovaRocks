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

//! Identities and effects held by the original materialized view statement.
mod ownership;
use novarocks_connector_types::ConnectorControlRuntimeId;
pub use ownership::{ManagedMvTarget, ManagementOwnershipError};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagementDependencySet {
    definition_revision: [u8; 32],
    interpretation_revision: [u8; 32],
    publication_base: Option<[u8; 32]>,
    control_runtime_id: ConnectorControlRuntimeId,
}

impl ManagementDependencySet {
    pub const fn new(
        definition_revision: [u8; 32],
        interpretation_revision: [u8; 32],
        publication_base: Option<[u8; 32]>,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Self {
        Self {
            definition_revision,
            interpretation_revision,
            publication_base,
            control_runtime_id,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectDisposition {
    KnownCommitted,
    KnownUncommitted,
    CommitUnknown,
}

/// Local send state. The original connector call owns any passive
/// evidence until actual exit. Nothing is carried into another statement.
#[derive(Debug)]
pub struct StatementMutation {
    operation: [u8; 16],
    send_possible: bool,
    outcome: Option<EffectDisposition>,
}
impl StatementMutation {
    pub const fn new(operation: [u8; 16]) -> Self {
        Self {
            operation,
            send_possible: false,
            outcome: None,
        }
    }
    pub fn mark_send_possible(&mut self, operation: [u8; 16]) -> Result<(), &'static str> {
        if self.operation != operation || self.send_possible || self.outcome.is_some() {
            return Err("MV send changed or repeated its original operation");
        }
        self.send_possible = true;
        Ok(())
    }
    pub fn finish(&mut self, outcome: EffectDisposition) -> Result<(), &'static str> {
        if !self.send_possible && outcome != EffectDisposition::KnownUncommitted {
            return Err("MV mutation has no possible send");
        }
        if self.outcome.is_some_and(|original| original != outcome) {
            return Err("MV mutation changed its original outcome");
        }
        self.outcome = Some(outcome);
        Ok(())
    }
}
#[cfg(test)]
mod tests;

/// Management status for a public view in a lake inventory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvListedManageability {
    Manageable,
    ReadOnly(String),
    Unavailable(String),
}
