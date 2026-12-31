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

//! Per-response credential endpoints for the private REST issuer. The
//! registration captures a physical table and a scope, never a request body.

use super::{
    CatalogDecision, CatalogForward, CredentialDelivery, Event, Fingerprint, Identity, Object,
    RestOptions, State, TableStorage, fingerprint,
};
use anyhow::{Context, Result, ensure};
use http::{Method, StatusCode, Uri};
use novarocks_cluster_harness::vended_rest_catalog::{StorageRoute, StorageScope};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub(super) const TARGET: &str = "/_fixture/vended-credentials/refresh";

pub(super) const PATH: &str = "/v1/_fixture/table-credentials/";

#[derive(Default)]
pub(super) struct Endpoints {
    pub base: String,
    pub target: Option<String>,
    routes: BTreeMap<String, Endpoint>,
}

#[derive(Clone)]
struct Endpoint {
    object: Object,
    location: String,
    prefix: Option<String>,
    token: Option<Fingerprint>,
    stage: bool,
}

impl Endpoint {
    fn allows(&self, key: Fingerprint, identity: &Identity) -> bool {
        identity.active()
            && match self.token {
                Some(token) => token == key && identity.object.as_ref() == Some(&self.object),
                None => identity.object.is_none() && identity.user.is_none(),
            }
    }

    fn select<'a>(&self, scopes: &'a [StorageScope]) -> Vec<(usize, &'a StorageScope)> {
        scopes
            .iter()
            .enumerate()
            .filter(|(_, scope)| scope.prefix == self.prefix)
            .collect()
    }
}

pub(super) struct Response<'a> {
    pub storage: &'a TableStorage,
    pub options: &'a RestOptions,
    pub identity: &'a Identity,
    pub object: Object,
    pub operation: &'static str,
}

impl Response<'_> {
    pub fn install(self, state: &mut State, response: &mut Value) -> Result<()> {
        let stage = self.operation == "stage_table";
        let table = &self.object.name;
        let role = self.identity.role;
        if !stage && let Some(uuid) = self.storage.replacement_uuid(table, role) {
            response["metadata"]["table-uuid"] = json!(uuid);
        }
        let location = response["metadata"]["location"]
            .as_str()
            .context("missing table location")?
            .to_owned();
        let scopes = self.storage.response_scopes(table, role, stage);
        let configs = self.storage.issue(
            table,
            role,
            self.identity.user.clone(),
            self.operation,
            &location,
            &scopes.iter().enumerate().collect::<Vec<_>>(),
        )?;
        if response["config"].is_null() {
            response["config"] = json!({});
        }
        let root = response["config"]
            .as_object_mut()
            .context("invalid table config")?;
        // S3 fields must come only from this issuer. Keep the catalog's
        // non-storage attributes and the original object grant.
        root.retain(|key, _| {
            !key.starts_with("s3.") && !key.starts_with("client.refresh-credentials-")
        });
        let token = root.get("token").and_then(Value::as_str).map(fingerprint);
        let mut entries = Vec::new();
        for (scope, mut config) in scopes.iter().zip(configs) {
            ensure!(
                !(scope.prefix_token && scope.credential_only),
                "ambiguous prefix grant"
            );
            let mut required = token;
            if scope.prefix_token || (scope.route == StorageRoute::FeOnly && token.is_none()) {
                ensure!(role == 0, "FE-only grant requested by a worker");
                let mut issued = self.identity.clone();
                issued.object = Some(self.object.clone());
                issued.phase = "prefix";
                issued.generation = state.events.len();
                let bearer = issued.issue(state, self.options);
                required = Some(fingerprint(&bearer));
                config["token"] = json!(bearer);
            }
            if scope.credential_only {
                // A random, unregistered credential cannot accidentally
                // authorize a request that should use the inherited token.
                config["credential"] = json!(format!("unused:{}", Uuid::now_v7()));
            }
            if scope.route != StorageRoute::Load {
                let path = if state.endpoints.target.as_ref() == Some(table) {
                    ensure!(
                        scopes.len() == 1 && required.is_none(),
                        "ambiguous target grant"
                    );
                    TARGET.to_owned()
                } else {
                    // A fresh load of the same table can rotate its keys. Keep
                    // its route stable without sharing an object authorization.
                    state
                        .endpoints
                        .routes
                        .iter()
                        .find(|(_, endpoint)| {
                            endpoint.object == self.object
                                && endpoint.location == location
                                && endpoint.prefix == scope.prefix
                                && endpoint.token == required
                                && endpoint.stage == stage
                        })
                        .map(|(path, _)| path.clone())
                        .unwrap_or_else(|| format!("{PATH}{}", Uuid::now_v7()))
                };
                let uri = match scope.route {
                    StorageRoute::Relative => path.trim_start_matches('/').to_owned(),
                    _ => format!("{}{path}", state.endpoints.base),
                };
                state.endpoints.routes.insert(
                    path,
                    Endpoint {
                        object: self.object.clone(),
                        location: location.clone(),
                        prefix: scope.prefix.clone(),
                        token: required,
                        stage,
                    },
                );
                config["client.refresh-credentials-endpoint"] = json!(uri);
            }
            if let Some(prefix) = &scope.prefix {
                entries.push(json!({"prefix": prefix, "config": config}));
            } else {
                root.extend(
                    config
                        .as_object()
                        .context("invalid root credentials")?
                        .clone(),
                );
            }
        }
        response["storage-credentials"] = Value::Array(entries);
        Ok(())
    }
}

pub(super) fn reject(state: &mut State, mut event: Event, status: StatusCode) -> CatalogDecision {
    event.status = status.as_u16();
    state.events.push(event);
    CatalogDecision::Respond(
        status,
        json!({
            "error": {
                "code": status.as_u16(),
                "type": if status == StatusCode::FORBIDDEN { "ForbiddenException" } else { "ServiceUnavailableException" },
                "message": "table storage request refused"
            }
        }),
    )
}

pub(super) fn refresh(
    storage: &Arc<TableStorage>,
    shared: &Arc<Mutex<State>>,
    state: &mut State,
    method: &Method,
    uri: &Uri,
    mut event: Event,
    principal: Option<(Fingerprint, Identity)>,
) -> CatalogDecision {
    event.operation = "credentials";
    let Some(endpoint) = state.endpoints.routes.get(uri.path()).cloned() else {
        return reject(state, event, StatusCode::NOT_FOUND);
    };
    let table = &endpoint.object.name;
    event.object = Some(table.clone());
    let Some((key, identity)) = principal else {
        return reject(state, event, StatusCode::FORBIDDEN);
    };
    identity.describe(&mut event);
    if method != Method::GET
        || !event.delegation_ok
        || !endpoint.allows(key, &identity)
        || state.denied(&identity, table)
    {
        return reject(state, event, StatusCode::FORBIDDEN);
    }
    if let Some(status) = storage.refusal(table, identity.role) {
        return reject(state, event, status);
    }
    if uri.path() == TARGET {
        let index = state.events.len();
        state.events.push(event);
        let shared = shared.clone();
        let storage = storage.clone();
        return CatalogDecision::Forward(CatalogForward {
            caller: identity.role,
            credentials: CredentialDelivery::Policy,
            reply: Box::new(move |status, response| {
                let result = if status.is_success() {
                    issue(&storage, &endpoint, identity).map(|value| *response = value)
                } else {
                    Ok(())
                };
                let delivered = if result.is_ok() {
                    status
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                shared.lock().expect("REST fixture state poisoned").events[index].status =
                    delivered.as_u16();
                result
            }),
        });
    }
    match issue(storage, &endpoint, identity) {
        Ok(response) => {
            event.status = 200;
            state.events.push(event);
            CatalogDecision::Respond(StatusCode::OK, response)
        }
        Err(_) => reject(state, event, StatusCode::BAD_GATEWAY),
    }
}

fn issue(storage: &TableStorage, endpoint: &Endpoint, identity: Identity) -> Result<Value> {
    let table = &endpoint.object.name;
    let scopes = storage.response_scopes(table, identity.role, endpoint.stage);
    let selected = endpoint.select(&scopes);
    let configs = storage.issue(
        table,
        identity.role,
        identity.user,
        "credentials",
        &endpoint.location,
        &selected,
    )?;
    // An independent response contains complete material but no endpoint.
    // The root and the explicit s3:// prefix can share this spelling while
    // still receiving different sessions from their distinct endpoints.
    let entries = selected.iter().zip(configs).map(|((_, scope), config)| {
        json!({"prefix": scope.prefix.as_deref().unwrap_or("s3://"), "config": config})
    }).collect::<Vec<_>>();
    Ok(json!({"storage-credentials": entries}))
}

#[cfg(test)]
mod tests;
