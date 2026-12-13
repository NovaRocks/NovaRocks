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

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use prometheus::proto::MetricFamily;
use tokio::sync::Semaphore;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};

use crate::metrics_encoding::{MetricsFormat, VARY_ACCEPT};
use crate::role_stop::RoleStop;

/// The management listener owns the exit of its blocking samples, including
/// samples whose requester disconnected. One permit represents the role's
/// existing serial scrape position and is acquired before submitting work.
#[derive(Clone)]
pub struct ManagementWork {
    tracker: Arc<Mutex<TaskTracker>>,
    scrape: Arc<Semaphore>,
    role_stop: Option<(RoleStop, Arc<dyn Fn() -> Duration + Send + Sync>)>,
    #[cfg(novarocks_dev_controls)]
    test_scope: Option<novarocks_dev_controls::scope::SessionScope>,
}

impl Default for ManagementWork {
    fn default() -> Self {
        Self {
            tracker: Arc::new(Mutex::new(TaskTracker::new())),
            scrape: Arc::new(Semaphore::new(1)),
            role_stop: None,
            #[cfg(novarocks_dev_controls)]
            test_scope: None,
        }
    }
}

impl ManagementWork {
    #[cfg(novarocks_dev_controls)]
    pub fn with_test_scope(
        mut self,
        scope: Option<novarocks_dev_controls::scope::SessionScope>,
    ) -> Self {
        self.test_scope = scope;
        self
    }

    pub fn with_role_stop(
        mut self,
        stop: RoleStop,
        timeout: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Self {
        self.role_stop = Some((stop, Arc::new(timeout)));
        self
    }

    pub(super) async fn observed_stop(&self) -> (Instant, Duration) {
        let Some((stop, timeout)) = &self.role_stop else {
            return std::future::pending().await;
        };
        stop.wait().await;
        (stop.requested_at().expect("role stop observed"), timeout())
    }

    pub(super) fn close(&self) {
        self.tracker.lock().expect("management work lock").close();
        self.scrape.close();
    }

    pub(super) async fn wait(&self) {
        let tracker = self.tracker.lock().expect("management work lock").clone();
        tracker.wait().await;
    }

    #[cfg_attr(
        not(test),
        expect(
            clippy::disallowed_methods,
            reason = "The management listener tracks and joins its blocking work."
        )
    )]
    pub async fn observe(&self, read: impl FnOnce() -> Response + Send + 'static) -> Response {
        let task = {
            let tracker = self.tracker.lock().expect("management work lock");
            if tracker.is_closed() {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            tracker.spawn_blocking(read)
        };
        match AbortOnDropHandle::new(task).await {
            Ok(response) => response,
            Err(error) => {
                tracing::error!(%error, "management read task failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    }

    pub async fn render_metrics(
        &self,
        headers: &HeaderMap,
        response_type: Option<&str>,
        gather: impl FnOnce() -> Result<Vec<MetricFamily>, String> + Send + 'static,
    ) -> Response {
        #[cfg(novarocks_dev_controls)]
        let observation = {
            let mut values = headers
                .get_all(crate::role_test_control::METRICS_GATHER_HEADER)
                .iter();
            match (
                values.next().and_then(|value| value.to_str().ok()),
                values.next(),
            ) {
                (Some(token), None) => self
                    .test_scope
                    .clone()
                    .map(|scope| (scope, token.to_owned())),
                _ => None,
            }
        };
        let mut response = match MetricsFormat::negotiate(headers, response_type) {
            Some(format) => match Arc::clone(&self.scrape).acquire_owned().await {
                Ok(permit) => {
                    self.observe(move || {
                        let _permit = permit;
                        let gather = || {
                            #[cfg(novarocks_dev_controls)]
                            if let Some((scope, token)) = observation {
                                // This closure already occupies the actual blocking scrape slot.
                                tokio::runtime::Handle::current().block_on(
                                    crate::role_test_control::hold_metrics(&scope, &token),
                                )?;
                            }
                            gather()
                        };
                        let body = gather().and_then(|families| match format {
                            MetricsFormat::Json => {
                                encode_metrics_json(&families).map(String::into_bytes)
                            }
                            format => format
                                .encode_text(&families)
                                .map_err(|error| error.to_string()),
                        });
                        match body {
                            Ok(body) => ([(header::CONTENT_TYPE, format.content_type())], body)
                                .into_response(),
                            Err(error) => {
                                (StatusCode::INTERNAL_SERVER_ERROR, error).into_response()
                            }
                        }
                    })
                    .await
                }
                Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            },
            None => StatusCode::NOT_ACCEPTABLE.into_response(),
        };
        response
            .headers_mut()
            .insert(header::VARY, header::HeaderValue::from_static(VARY_ACCEPT));
        response
    }
}

pub fn encode_metrics_json(families: &[MetricFamily]) -> Result<String, String> {
    let mut rows = Vec::new();
    for family in families {
        for metric in family.get_metric() {
            let mut tags = serde_json::Map::new();
            tags.insert(
                "metric".to_string(),
                serde_json::Value::String(family.get_name().to_string()),
            );
            for label in metric.get_label() {
                tags.insert(
                    label.get_name().to_string(),
                    serde_json::Value::String(label.get_value().to_string()),
                );
            }

            if metric.has_counter() {
                rows.push(serde_json::json!({
                    "tags": tags,
                    "value": metric.get_counter().get_value(),
                }));
            } else if metric.has_gauge() {
                rows.push(serde_json::json!({
                    "tags": tags,
                    "value": metric.get_gauge().get_value(),
                }));
            } else if metric.has_untyped() {
                rows.push(serde_json::json!({
                    "tags": tags,
                    "value": metric.get_untyped().get_value(),
                }));
            } else if metric.has_histogram() {
                let histogram = metric.get_histogram();
                let mut count_tags = tags.clone();
                count_tags.insert(
                    "metric".to_string(),
                    serde_json::Value::String(format!("{}_count", family.get_name())),
                );
                rows.push(serde_json::json!({
                    "tags": count_tags,
                    "value": histogram.get_sample_count(),
                }));
                let mut sum_tags = tags;
                sum_tags.insert(
                    "metric".to_string(),
                    serde_json::Value::String(format!("{}_sum", family.get_name())),
                );
                rows.push(serde_json::json!({
                    "tags": sum_tags,
                    "value": histogram.get_sample_sum(),
                }));
            }
        }
    }
    serde_json::to_string(&rows).map_err(|e| format!("encode metrics json failed: {e}"))
}
