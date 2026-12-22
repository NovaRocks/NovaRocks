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

mod matching;
mod refresh;

use async_trait::async_trait;
use novarocks_access_control::*;
use novarocks_access_control_rules::DefaultSystemAccessControl;
use novarocks_access_control_rules::{
    ConnectorPolicy, FileConfig, RuleReader, RuleSource, SystemPolicy,
};
use std::sync::Arc;

#[tokio::test]
async fn default_allows_cross_user_query_control_but_not_impersonation_or_management_writes() {
    let policy = DefaultSystemAccessControl;
    let user = AccessSubject::new("alice", vec![]).unwrap();
    for action in [
        SystemAction::ReadSystemInformation,
        SystemAction::ViewQueryOwnedBy("bob".into()),
        SystemAction::KillQueryOwnedBy("bob".into()),
    ] {
        policy.check_system(&user, &action).await.unwrap();
    }
    for action in [
        SystemAction::Impersonate("bob".into()),
        SystemAction::WriteSystemInformation,
    ] {
        assert!(matches!(
            policy.check_system(&user, &action).await,
            Err(AccessError::Denied(_))
        ));
    }
}

struct Static(Vec<u8>);

#[async_trait]
impl RuleReader for Static {
    fn role(&self) -> &'static str {
        "coordinator"
    }
    async fn read(&self, _: &RuleSource) -> Result<Vec<u8>, String> {
        Ok(self.0.clone())
    }
}

fn file() -> FileConfig {
    FileConfig::new("rules.json", None, None).unwrap()
}

async fn system(text: &str) -> Arc<dyn SystemAccessControl> {
    SystemPolicy::File(file())
        .load(Arc::new(Static(text.into())))
        .await
        .unwrap()
}

async fn connector(text: &str) -> Arc<dyn ConnectorAccessControl> {
    ConnectorPolicy::File(file())
        .load(Arc::new(Static(text.into())))
        .await
        .unwrap()
}

fn alice() -> AccessSubject {
    AccessSubject::new("alice", vec!["data".into()]).unwrap()
}
