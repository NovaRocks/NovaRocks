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

use std::sync::Arc;
use std::time::Instant;

use axum::{Json, Router, extract::State, routing::get};
use serde::Serialize;

use crate::{AccessLevel, HttpAccess};

#[derive(Clone)]
pub struct NodeInfo {
    installation_id: Arc<str>,
    version: Arc<str>,
    environment: Arc<str>,
    coordinator: bool,
    started_at: Instant,
}

#[derive(Clone, Copy)]
pub struct NodeInfoLifecycle {
    pub started: bool,
    pub shutting_down: bool,
}

impl NodeInfo {
    pub fn new(
        installation_id: String,
        version: String,
        environment: String,
        coordinator: bool,
        started_at: Instant,
    ) -> Self {
        Self {
            installation_id: installation_id.into(),
            version: version.into(),
            environment: environment.into(),
            coordinator,
            started_at,
        }
    }

    pub fn routes(
        &self,
        access: HttpAccess,
        observe: impl Fn() -> NodeInfoLifecycle + Send + Sync + 'static,
    ) -> Router {
        let state = (self.clone(), Arc::new(observe) as ObserveLifecycle);
        access
            .route(Router::new(), "/v1/info", AccessLevel::Public, get(info))
            .with_state(state)
    }
}

type ObserveLifecycle = Arc<dyn Fn() -> NodeInfoLifecycle + Send + Sync>;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InfoResponse {
    node_id: String,
    node_version: NodeVersion,
    environment: String,
    coordinator: bool,
    starting: bool,
    state: &'static str,
    uptime: String,
}

#[derive(Serialize)]
struct NodeVersion {
    version: String,
}

async fn info(State((info, observe)): State<(NodeInfo, ObserveLifecycle)>) -> Json<InfoResponse> {
    let lifecycle = observe();
    Json(InfoResponse {
        node_id: info.installation_id.to_string(),
        node_version: NodeVersion {
            version: info.version.to_string(),
        },
        environment: info.environment.to_string(),
        coordinator: info.coordinator,
        starting: !lifecycle.started,
        state: if lifecycle.shutting_down {
            "SHUTTING_DOWN"
        } else {
            "ACTIVE"
        },
        uptime: format!("{}ms", info.started_at.elapsed().as_millis()),
    })
}
