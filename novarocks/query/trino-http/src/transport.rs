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

//! HTTP/1 transport owns actual write deadlines independently of body polling.
use crate::{
    body::{WRITE_TIMEOUT, WriteDeadlines},
    observation::{ResponseWriteFailure, TrinoProtocolObservation},
};
use axum::Router;
use novarocks_http_security::transport::{ResponsePolicy, ResponseWrites};
use std::sync::Arc;

pub(crate) fn observe_responses(router: Router, observation: TrinoProtocolObservation) -> Router {
    let policy = ResponsePolicy(Arc::new(move || {
        Box::new(TrinoWrites {
            observation: observation.clone(),
            deadlines: WriteDeadlines::new(WRITE_TIMEOUT),
        })
    }));
    router.layer(axum::middleware::map_response(
        move |mut response: axum::response::Response| {
            response.extensions_mut().insert(policy.clone());
            async move { response }
        },
    ))
}

struct TrinoWrites {
    observation: TrinoProtocolObservation,
    deadlines: WriteDeadlines,
}

#[async_trait::async_trait]
impl ResponseWrites for TrinoWrites {
    fn wrap(&self, response: axum::response::Response) -> axum::response::Response {
        self.deadlines.wrap(response)
    }

    fn flushed(&self) {
        self.deadlines.flushed();
    }

    fn interrupted(&self) {
        if self.deadlines.has_pending() {
            self.observation
                .write_failed(ResponseWriteFailure::Interrupted);
        }
    }

    async fn expired(&self) {
        let response = self.deadlines.expired().await;
        self.observation.write_failed(ResponseWriteFailure::Timeout);
        tracing::warn!(
            response,
            "Trino response write deadline elapsed; connection closed"
        );
    }
}

#[cfg(test)]
mod tests;
