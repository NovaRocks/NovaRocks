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

//! The client applies the change only after the original statement succeeds.
// Design: ADR-0459 (docs/adr/ADR-0459-authorize-session-changes-as-the-original-user.md)

use super::*;
use crate::identity::StatementIdentity;
use crate::session_effects::AuthorizationChange;
use novarocks_access_control::{AccessSubject, SystemAccessControl, SystemAction};

impl CoordinatorQuerySession {
    pub(super) async fn execute_authorization(
        &self,
        change: AuthorizationChange,
        governed: GovernedQueryStatementOwner,
    ) -> Result<StatementResult, QueryServiceError> {
        let identity = Arc::clone(&self.identity);
        let policy = Arc::clone(&self.access.policy);
        let supported = self.session_authorization;
        self.run_command(governed.decision().clone(), async move {
            governed.observe_execution();
            let effects = authorize_change(
                supported,
                change,
                &identity,
                policy.as_ref(),
                &governed.query_cancellation(),
            )
            .await
            .inspect_err(|error| {
                governed.decision().fail(error.clone());
            })?;
            Ok(StatementResult::GovernedCompletion(
                GovernedCompletionStatementResult::with_session_effects(governed, effects),
            ))
        })
        .await
    }
}

async fn authorize_change(
    supported: bool,
    change: AuthorizationChange,
    identity: &StatementIdentity,
    policy: &dyn SystemAccessControl,
    cancellation: &QueryCancellationView,
) -> Result<SessionEffects, QueryServiceError> {
    if !supported {
        let command = match change {
            AuthorizationChange::Set(_) => "SET",
            AuthorizationChange::Reset => "RESET",
        };
        return Err(QueryServiceError::new(
            QueryServiceErrorKind::Unsupported,
            format!("{command} SESSION AUTHORIZATION not supported by client"),
        ));
    }
    if let AuthorizationChange::Set(user) = &change {
        if user.is_empty() {
            return Err(QueryServiceError::new(
                QueryServiceErrorKind::InvalidValue,
                "Authorization user cannot be null or empty",
            ));
        }
        if user != identity.original_user.as_ref() {
            // Preserve the submitted groups, but consult the live policy after queueing.
            let original = AccessSubject::new(
                Arc::clone(&identity.original_user),
                identity.original_groups.to_vec(),
            )
            .map_err(internal_error)?;
            for action in [
                SystemAction::SetUser {
                    principal: identity.principal.to_string(),
                    user: user.clone(),
                },
                SystemAction::Impersonate(user.clone()),
            ] {
                tokio::select! {
                    biased;
                    reason = cancellation.cancelled() => return Err(cancellation_error(reason)),
                    result = policy.check_system(&original, &action) => result?,
                }
            }
        }
    }
    Ok(SessionEffects::authorization(change))
}

#[cfg(test)]
mod tests;
