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

use axum::{
    Extension, Json, Router,
    extract::{FromRequest, Request, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, put},
};
use serde::{Deserialize, Serialize};

use crate::{AccessLevel, HttpAccess, RequestIdentity};

#[derive(Clone)]
pub struct NodeInfo {
    installation_id: Arc<str>,
    version: Arc<str>,
    environment: Arc<str>,
    coordinator: bool,
    process_id: Arc<str>,
    started_at: Instant,
}

#[derive(Clone, Copy)]
pub struct NodeInfoLifecycle {
    pub started: bool,
    pub shutting_down: bool,
}

impl NodeInfoLifecycle {
    fn state(self) -> NodeState {
        if self.shutting_down {
            NodeState::ShuttingDown
        } else {
            NodeState::Active
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeShutdownOutcome {
    Announced,
    AlreadyAnnounced,
    NotReady,
}

/// Starts a graceful shutdown. A role that cannot be shut down remotely has none.
pub type RequestNodeShutdown = Arc<dyn Fn() -> NodeShutdownOutcome + Send + Sync>;

/// Trino's node states. Only `ACTIVE` and `SHUTTING_DOWN` are ever reported.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum NodeState {
    Active,
    Inactive,
    Invalid,
    Draining,
    Drained,
    ShuttingDown,
    Gone,
}

impl NodeInfo {
    pub fn new(
        installation_id: String,
        version: String,
        environment: String,
        coordinator: bool,
        process_id: String,
        started_at: Instant,
    ) -> Self {
        Self {
            installation_id: installation_id.into(),
            version: version.into(),
            environment: environment.into(),
            coordinator,
            process_id: process_id.into(),
            started_at,
        }
    }

    pub fn routes(
        &self,
        access: HttpAccess,
        observe: impl Fn() -> NodeInfoLifecycle + Send + Sync + 'static,
        shutdown: Option<RequestNodeShutdown>,
    ) -> Router {
        let node = Node {
            info: self.clone(),
            observe: Arc::new(observe),
            shutdown,
        };
        let router = access.route(Router::new(), "/v1/info", AccessLevel::Public, get(info));
        let router = access.route(router, STATE_PATH, AccessLevel::Public, get(state));
        access
            .route(
                router,
                STATE_PATH,
                AccessLevel::ManagementWrite,
                put(change_state),
            )
            .with_state(node)
    }
}

const STATE_PATH: &str = "/v1/info/state";

#[derive(Clone)]
struct Node {
    info: NodeInfo,
    observe: Arc<dyn Fn() -> NodeInfoLifecycle + Send + Sync>,
    shutdown: Option<RequestNodeShutdown>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InfoResponse {
    node_id: String,
    node_version: NodeVersion,
    environment: String,
    coordinator: bool,
    starting: bool,
    state: NodeState,
    uptime: String,
}

#[derive(Serialize)]
struct NodeVersion {
    version: String,
}

async fn info(State(Node { info, observe, .. }): State<Node>) -> Json<InfoResponse> {
    let lifecycle = observe();
    Json(InfoResponse {
        node_id: info.installation_id.to_string(),
        node_version: NodeVersion {
            version: info.version.to_string(),
        },
        environment: info.environment.to_string(),
        coordinator: info.coordinator,
        starting: !lifecycle.started,
        state: lifecycle.state(),
        uptime: format!("{}ms", info.started_at.elapsed().as_millis()),
    })
}

async fn state(State(node): State<Node>) -> Json<NodeState> {
    Json((node.observe)().state())
}

type Refusal = (StatusCode, &'static str);

const NOT_READY: Refusal = (StatusCode::SERVICE_UNAVAILABLE, "Node is not ready");

/// The raw request keeps readiness ahead of the body: an extractor would wait
/// for the body first, and a request sent during startup could then take effect.
async fn change_state(
    State(node): State<Node>,
    Extension(identity): Extension<RequestIdentity>,
    request: Request,
) -> Response {
    let lifecycle = (node.observe)();
    let mut target = None;
    let result = if lifecycle.started {
        match read_target(request).await {
            Ok(state) => {
                target = Some(state);
                node.change(state)
            }
            Err(refusal) => Err(refusal),
        }
    } else {
        Err(NOT_READY)
    };
    let (status, reason) = result.err().unwrap_or((StatusCode::OK, ""));
    tracing::info!(
        user = ?identity.user,
        process_id = %node.info.process_id,
        current_state = ?lifecycle.state(),
        target_state = ?target,
        status = status.as_u16(),
        reason,
        "node state change request"
    );
    (status, reason).into_response()
}

async fn read_target(request: Request) -> Result<NodeState, Refusal> {
    match Json::<NodeState>::from_request(request, &()).await {
        Ok(Json(target)) => Ok(target),
        Err(JsonRejection::MissingJsonContentType(_)) => Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Expected Content-Type: application/json",
        )),
        Err(_) => Err((StatusCode::BAD_REQUEST, "Expected a JSON node state")),
    }
}

impl Node {
    fn change(&self, target: NodeState) -> Result<(), Refusal> {
        match (target, &self.shutdown) {
            (NodeState::ShuttingDown, Some(shutdown)) => match shutdown() {
                NodeShutdownOutcome::Announced | NodeShutdownOutcome::AlreadyAnnounced => Ok(()),
                NodeShutdownOutcome::NotReady => Err(NOT_READY),
            },
            (NodeState::ShuttingDown | NodeState::Draining, None) => Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Coordinator cannot be shut down or drained remotely",
            )),
            (NodeState::Draining, Some(_)) => {
                Err((StatusCode::BAD_REQUEST, "DRAINING is not supported"))
            }
            (NodeState::Active, _) if (self.observe)().shutting_down => Err((
                StatusCode::BAD_REQUEST,
                "Node is shutting down and cannot become active",
            )),
            (NodeState::Active, _) => Ok(()),
            (
                NodeState::Inactive | NodeState::Invalid | NodeState::Drained | NodeState::Gone,
                _,
            ) => Err((
                StatusCode::BAD_REQUEST,
                "Requested state cannot be set by a client",
            )),
        }
    }
}
