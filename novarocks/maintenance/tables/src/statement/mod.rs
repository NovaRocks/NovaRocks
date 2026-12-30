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

//! Coordinator-owned, current-process table maintenance service.
//!
//! Statement-owned table maintenance and its shared target gate.

pub(crate) fn target_failure(
    error: novarocks_catalog::resolver::TargetResolutionError,
) -> TerminalError {
    use novarocks_catalog::resolver::TargetResolutionError;
    match error {
        TargetResolutionError::Message(message) => TerminalError::pre_effect_failed(message),
        TargetResolutionError::Unsupported(error) => TerminalError::from_original_cause(error),
    }
}
use crate::product::TableMaintenanceProduct;
use crate::runtime::TerminalError;
use crate::{MaintenanceActionOutcome, MaintenanceActionRequest, MaintenanceTarget};
use std::sync::Arc;

pub(crate) use self::admission::{ParsedMaintenanceAction, ParsedMaintenanceStatement};
use self::worker::LegacyMaintenanceEffects;
use crate::execution::{
    MaintenanceRequestContext, MaintenanceStatementResult, TableMaintenanceEngine,
    TableMaintenanceService,
};

pub mod admission;
pub mod result;
#[cfg(novarocks_dev_controls)]
pub mod test_controls;
#[cfg(novarocks_dev_controls)]
#[doc(hidden)]
pub use test_controls::MaintenanceTestControls;
pub mod worker;

pub struct CoordinatorTableMaintenanceService {
    product: Arc<TableMaintenanceProduct>,
    #[cfg(novarocks_dev_controls)]
    controls: Option<Arc<test_controls::MaintenanceTestControls>>,
}
impl Default for CoordinatorTableMaintenanceService {
    fn default() -> Self {
        Self {
            product: Arc::new(TableMaintenanceProduct::default()),
            #[cfg(novarocks_dev_controls)]
            controls: None,
        }
    }
}
#[cfg(novarocks_dev_controls)]
impl CoordinatorTableMaintenanceService {
    pub fn with_test_controls(
        mut self,
        controls: Option<Arc<test_controls::MaintenanceTestControls>>,
    ) -> Self {
        self.controls = controls;
        self
    }
}
#[async_trait::async_trait]
impl TableMaintenanceService for CoordinatorTableMaintenanceService {
    #[cfg(novarocks_dev_controls)]
    fn statement_test_controls(&self) -> Option<Arc<test_controls::MaintenanceTestControls>> {
        self.controls.clone()
    }
    fn original_optimize_host(&self) -> Result<crate::execution::OriginalOptimizeHost, String> {
        Ok(crate::execution::OriginalOptimizeHost {
            product: self.product.clone(),
        })
    }
    async fn handle_typed_statement(
        &self,
        engine: &dyn TableMaintenanceEngine,
        state: &crate::execution::MaintenanceActionState,
        statement: ParsedMaintenanceStatement,
        context: MaintenanceRequestContext<'_>,
    ) -> Result<MaintenanceStatementResult, TerminalError> {
        let ParsedMaintenanceStatement { name_parts, action } = statement;
        let target = engine
            .resolve_target(&name_parts, context)
            .map_err(target_failure)?;
        let command = matches!(
            action,
            ParsedMaintenanceAction::RollbackToSnapshot { command: true, .. }
        );
        let request = action.into_request(target);
        let outcome = self
            .product
            .execute_user_action(&LegacyMaintenanceEffects::new(engine, state), request)
            .await?;
        match outcome {
            MaintenanceActionOutcome::Procedure { metrics } if !command => {
                Ok(MaintenanceStatementResult::Procedure(metrics))
            }
            _ => Ok(MaintenanceStatementResult::Ok),
        }
    }
}

impl ParsedMaintenanceAction {
    fn into_request(self, target: MaintenanceTarget) -> MaintenanceActionRequest {
        match self {
            Self::RollbackToSnapshot { snapshot_id, .. } => {
                MaintenanceActionRequest::RollbackToSnapshot {
                    target,
                    snapshot_id,
                }
            }
            Self::DropExtendedStats => MaintenanceActionRequest::DropExtendedStats { target },
            Self::RewriteManifests {
                use_caching,
                spec_id,
            } => MaintenanceActionRequest::RewriteManifests {
                target,
                use_caching,
                spec_id,
            },
            Self::ExpireSnapshots {
                older_than_ms,
                retain_last,
            } => MaintenanceActionRequest::ExpireSnapshots {
                target,
                older_than_ms,
                retain_last,
            },
        }
    }
}
