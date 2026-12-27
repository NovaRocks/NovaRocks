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

//! A single FE statement and an independently granted local hold point.
//! Session closure releases the hold even if the runner disappears.

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct HoldReceipt {
    pub token: String,
    pub action: String,
    pub process: u32,
    pub session_key: u64,
    pub generation: u64,
}

#[cfg(novarocks_dev_controls)]
pub use controls::{StatementWorkHold, StatementWorkHolds};

#[cfg(novarocks_dev_controls)]
mod controls {
    use super::HoldReceipt;
    use crate::scope::{GrantHandle, ProcessBinding};
    use crate::target_binding::{StatementInputNomination, StatementWorkNomination};
    use crate::{
        HOLD_COMMITTED_CLEANUP, HOLD_FE_COMMAND, HOLD_FEEDBACK_READ, HOLD_REST_HANDOFF,
        STATEMENT_WORK_HOLD_DOMAIN,
    };
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Target {
        action: String,
        token: String,
        sql_sha256: [u8; 32],
        directory: PathBuf,
    }

    struct Grant {
        permission: GrantHandle,
        target: Target,
        bound: OnceLock<StatementWorkNomination>,
    }

    pub struct StatementWorkHolds(BTreeMap<String, Arc<Grant>>);

    #[derive(Clone)]
    pub struct StatementWorkHold(Arc<Grant>);

    impl StatementWorkHolds {
        pub fn from_grants(grants: Vec<GrantHandle>) -> Result<Self, String> {
            let mut targets = BTreeMap::new();
            for permission in grants {
                let target: Target = serde_json::from_value(permission.parameters().clone())
                    .map_err(|_| "Invalid statement work hold parameters")?;
                let scope = permission.cancellation();
                if permission.domain() != STATEMENT_WORK_HOLD_DOMAIN
                    || !scope.is_active()
                    || !matches!(scope.process(), ProcessBinding::Coordinator(_))
                    || !matches!(
                        target.action.as_str(),
                        HOLD_FE_COMMAND
                            | HOLD_FEEDBACK_READ
                            | HOLD_REST_HANDOFF
                            | HOLD_COMMITTED_CLEANUP
                    )
                    || target.token.is_empty()
                    || !target.directory.is_absolute()
                {
                    return Err("Invalid FE statement work grant".into());
                }
                let token = target.token.clone();
                let grant = Grant {
                    permission,
                    target,
                    bound: OnceLock::new(),
                };
                if targets.insert(token, Arc::new(grant)).is_some() {
                    return Err("Duplicate statement work grant".into());
                }
            }
            Ok(Self(targets))
        }

        /// Called while binding the original observation, before any command work.
        pub fn bind(
            &self,
            input: &StatementInputNomination,
            nomination: &StatementWorkNomination,
        ) -> Result<(), String> {
            let Some(grant) = self.0.get(&nomination.statement_run_token) else {
                return Ok(());
            };
            input
                .validate_statement(nomination)
                .map_err(|error| error.to_string())?;
            let scope = grant.permission.cancellation();
            if !scope.is_active()
                || input.target_session_id != scope.session_id()
                || input.target_launch_id != scope.launch_id()
                || input.coordinator_process_id != scope.process().process_id()
                || input.sql_sha256 != grant.target.sql_sha256
            {
                return Err("Statement hold does not match the selected SQL and FE".into());
            }
            grant
                .bound
                .set(nomination.clone())
                .map_err(|_| "Statement hold is already bound".to_owned())
        }

        pub fn select(&self, nomination: &StatementWorkNomination) -> Option<StatementWorkHold> {
            let grant = self.0.get(&nomination.statement_run_token)?;
            (grant.bound.get()? == nomination).then(|| StatementWorkHold(grant.clone()))
        }
    }

    impl StatementWorkHold {
        /// The selected operation remains alive independently of statement stop.
        /// Only the runner release or the original role session can wake it.
        pub async fn wait(&self, point: &str) -> Result<(), String> {
            let grant = &self.0;
            if grant.target.action != point {
                return Ok(());
            }
            let nomination = grant
                .bound
                .get()
                .ok_or("Statement hold lacks its original nomination")?;
            let scope = grant.permission.cancellation();
            let mut claim = grant
                .permission
                .claim_once(scope.process())
                .map_err(|error| error.to_string())?;
            claim.record_hit().map_err(|error| error.to_string())?;
            let receipt = HoldReceipt {
                token: grant.target.token.clone(),
                action: point.to_string(),
                process: std::process::id(),
                session_key: nomination.session_key,
                generation: nomination.statement_generation,
            };
            let directory = &grant.target.directory;
            receipt.publish(directory, "entered")?;
            let release = directory.join("release");
            loop {
                if release.try_exists().map_err(|error| error.to_string())? {
                    break;
                }
                tokio::select! {
                    _ = scope.cancelled() => return Err("Statement work hold session ended".into()),
                    _ = tokio::time::sleep(Duration::from_millis(20)) => (),
                }
            }
            drop(claim);
            receipt.publish(directory, "released")
        }
    }

    impl HoldReceipt {
        fn publish(&self, directory: &Path, name: &str) -> Result<(), String> {
            let bytes = serde_json::to_vec(self).map_err(|error| error.to_string())?;
            let pending = directory.join("pending");
            std::fs::write(&pending, bytes)
                .and_then(|()| std::fs::rename(&pending, directory.join(name)))
                .map_err(|error| format!("Publish statement hold receipt: {error}"))
        }
    }

    #[cfg(all(test, unix))]
    mod tests {
        use super::*;
        use crate::scope::SessionScope;
        use crate::session::{DomainGrant, SessionRole};
        use crate::testkit::PrivateRoot;
        use std::time::Instant;

        #[tokio::test]
        async fn exact_statement_hold_rejects_foreign_sql_or_generation_and_claims_once() {
            let root = PrivateRoot::create();
            let mut declaration = root.declaration(5000);
            declaration.role = SessionRole::Coordinator;
            declaration.domain_grants = vec![DomainGrant {
                domain: STATEMENT_WORK_HOLD_DOMAIN.into(),
                grant_id: "command".into(),
                parameters: serde_json::json!({
                    "action":HOLD_FE_COMMAND, "token":"original",
                    "sql_sha256":vec![7_u8; 32], "directory":root.path(),
                }),
            }];
            let process = ProcessBinding::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            );
            let scope = SessionScope::bind(
                declaration,
                process,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
            let holds =
                StatementWorkHolds::from_grants(scope.grants_for(STATEMENT_WORK_HOLD_DOMAIN))
                    .unwrap();
            let mut input = StatementInputNomination {
                target_session_id: scope.session_id().to_string(),
                target_launch_id: scope.launch_id().to_string(),
                statement_run_token: "original".to_string(),
                coordinator_process_id: process.process_id(),
                session_key: 1,
                sql_sha256: [8; 32],
            };
            let mut nomination = StatementWorkNomination {
                target_session_id: input.target_session_id.clone(),
                statement_run_token: input.statement_run_token.clone(),
                coordinator_process_id: input.coordinator_process_id.clone(),
                session_key: input.session_key,
                statement_generation: 1,
            };
            assert!(holds.bind(&input, &nomination).is_err());
            assert!(holds.select(&nomination).is_none());
            input.sql_sha256 = [7; 32];
            holds.bind(&input, &nomination).unwrap();
            let hold = holds.select(&nomination).unwrap();
            nomination.statement_generation += 1;
            assert!(holds.select(&nomination).is_none());
            assert!(holds.bind(&input, &nomination).is_err());
            hold.wait(HOLD_REST_HANDOFF).await.unwrap();
            assert!(scope.observations().is_empty());
            let mut wait = std::pin::pin!(hold.wait(HOLD_FE_COMMAND));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(wait.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert!(root.path().join("entered").exists());
            assert!(!root.path().join("released").exists());
            std::fs::File::create_new(root.path().join("release")).unwrap();
            wait.await.unwrap();
            assert!(hold.wait(HOLD_FE_COMMAND).await.is_err());
            assert_eq!(
                std::fs::read(root.path().join("entered")).unwrap(),
                std::fs::read(root.path().join("released")).unwrap()
            );
            assert_eq!(
                scope
                    .observations()
                    .iter()
                    .map(|event| event.event)
                    .collect::<Vec<_>>(),
                ["claimed", "hit", "claim-released"]
            );
        }
    }
}
