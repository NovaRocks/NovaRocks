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

//! Stable result receiving and UI observation of the original statement source.

use super::*;
use novarocks_query::session_control::{
    GovernedQueryStatementOwner, GovernedStatementAction, StatementActionReady,
    StatementActionReceipt, StatementActionWaitError, StatementCompletionProjection,
};

/// Exactly one receiving field per generation. The tail cannot erase
/// the installed owner/result if its callback panics.
#[derive(Default)]
pub(super) struct StatementReadyReceiver {
    ready: Mutex<Option<StatementActionReady>>,
}
impl StatementReadyReceiver {
    fn install(&self, receipt: StatementActionReceipt) -> Result<(), QueryServiceError> {
        let installed = {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            receipt.take_ready_in(&mut ready)
        };
        let tail =
            installed.map_err(|_receipt| internal_error("statement receiving slot is occupied"))?;
        tail.finish()
            .map_err(|e| internal_error(format!("statement progress notification refused: {e:?}")))
    }
    fn take_protocol(
        &self,
        cancellation: &QueryCancellationView,
    ) -> Result<StatementResult, QueryServiceError> {
        let original_error = {
            let ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            ready
                .as_ref()
                .and_then(|ready| ready.result.as_ref().err())
                .cloned()
        };
        // An eligible observation may accept an expired Root deadline and
        // invoke its callbacks. The original Err and owner stay in this stable
        // receiver while reconciliation runs outside its mutex. Success never
        // observes cancellation here.
        let reconciled = original_error
            .as_ref()
            .map(|error| match cancellation.decision() {
                Some(decision) => decision.select_error(error.clone()),
                None => error.clone().reconcile_local_stop_observation(cancellation),
            });
        let mut output = None;
        {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(original) = original_error.as_ref() {
                let current = ready.as_mut().and_then(|ready| ready.result.as_mut().err());
                let Some(current) = current.filter(|current| *current == original) else {
                    return Err(internal_error(
                        "statement receiving error changed during reconciliation",
                    ));
                };
                *current = reconciled.expect("same observed business error");
            }
            // The same Source already constructed the closed completion
            // graph under its original Work. Protocol delivery only moves it.
            StatementActionReady::transfer_protocol_in(&mut ready, &mut output)
                .map_err(internal_error)?;
        }
        Ok(output.expect("silent transfer installed original output"))
    }
}

impl CoordinatorQuerySession {
    pub(super) async fn execute_observed_statement_action(
        &self,
        statement: GovernedQueryStatementOwner,
        action: Box<dyn GovernedStatementAction>,
    ) -> Result<StatementResult, QueryServiceError> {
        // Freeze the original admitted shape and client presentation before
        // Source publication, while its execution Work is still available.
        // Neither missing metadata nor a poisoned session invents a schema.
        let projection = (|| -> Result<StatementCompletionProjection, QueryServiceError> {
            let shape = self
                .output_shape
                .lock()
                .map_err(|_| internal_error("statement output shape lock poisoned"))?
                .ok_or_else(|| internal_error("statement has no admitted static shape"))?;
            let family = self
                .state
                .lock()
                .map_err(poisoned_state)?
                .presentation()
                .copied()
                .ok_or_else(|| {
                    internal_error("client statement requires an explicit presentation")
                })?;
            Ok(StatementCompletionProjection::new(shape, family))
        })();
        let projection = match projection {
            Ok(projection) => projection,
            Err(error) => return Ok(self.governed_typed_error(error, statement)),
        };
        let cancellation = statement.query_cancellation();
        let decision = statement.decision().clone();
        if decision.is_frozen() {
            return Err(decision.terminal_error());
        }
        let mut owner = Some(statement);
        let mut action = Some(action);
        let mut waiter = None;
        let tail = match self.service.query_control.publish_statement_action_in(
            &mut owner,
            &mut action,
            projection,
            &mut waiter,
        ) {
            Ok(tail) => tail,
            Err(error) => {
                return Ok(self.governed_typed_error(
                    internal_error(format!("statement source publication refused: {error:?}")),
                    owner.take().expect("refusal preserves original owner"),
                ));
            }
        };
        if let Err(error) = tail.finish() {
            return Ok(self.governed_typed_error(
                internal_error(format!("statement source publication refused: {error:?}")),
                owner.take().expect("refusal preserves original owner"),
            ));
        }
        let mut waiter = waiter.expect("published original observer");
        self.service.query_reaper.monitor(
            decision.query_id().clone(),
            novarocks_query::reclaim::QueryWorkKind::Statement,
            waiter.monitor(),
        );
        let receipt = match (&mut waiter).await {
            Ok(receipt) => receipt,
            Err(StatementActionWaitError::Stopped { external_effect }) => {
                if decision.first().is_some() {
                    return Err(decision.terminal_error());
                }
                let error = match cancellation.reason() {
                    Some(reason) => cancellation_error(reason),
                    None => internal_error("statement stopped before delivery"),
                };
                return Err(match external_effect {
                    Some(disposition) => error.attach_external_effect_disposition(disposition),
                    None => error,
                });
            }
            Err(StatementActionWaitError::Failed(failure)) => {
                let error = internal_error(
                    "statement action failed; original cause retained by supervisor",
                );
                return Err(match failure.external_effect_disposition() {
                    Some(disposition) => error.attach_external_effect_disposition(disposition),
                    None => error,
                });
            }
        };
        let ready = StatementReadyReceiver::default();
        ready
            .install(receipt)
            .map_err(|error| decision.select_error(error))?;
        if let Some(driver) = waiter.residual_driver() {
            self.service.query_reaper.monitor(
                decision.query_id().clone(),
                novarocks_query::reclaim::QueryWorkKind::SuccessResidual,
                driver,
            );
        }
        ready.take_protocol(&cancellation)
    }
}
