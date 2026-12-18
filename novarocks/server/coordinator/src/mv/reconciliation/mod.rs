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

//! One process-local loop reconciles rewrite hints after coordinator readiness.

pub(crate) mod schedule;

mod round;
mod scan;
#[cfg(novarocks_dev_controls)]
pub(crate) mod test_controls;

use crate::{
    application::CoordinatorApplicationHost,
    catalog_application::CatalogAdmissionObserver,
    metrics::{CoordinatorMetricsRegistry, mv_reconciliation::Metrics},
    mv::domain::rewrite_prep::admitted_runtime,
};
use novarocks_mv::rewrite_index::RewriteIndex;
use round::Sources;
use schedule::AdmissionWake;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

pub(crate) struct Reconciler {
    sources: Sources,
    pub(crate) join: Option<JoinHandle<Result<(), String>>>,
}

impl Reconciler {
    pub(crate) fn new(
        host: &CoordinatorApplicationHost,
        index: RewriteIndex,
    ) -> Result<Self, String> {
        let wake = Arc::new(AdmissionWake::default());
        let observer: Arc<dyn CatalogAdmissionObserver> = wake.clone();
        host.catalog_runtime_projection()
            .bind_admission_observer(&observer)
            .map_err(|e| e.to_string())?;
        let service = host.catalog_service_for_discovery();
        Ok(Self {
            sources: Sources {
                desired: Arc::new(move || {
                    service
                        .desired_catalogs()
                        .map_err(|_| "desired catalog enumeration failed".to_string())
                }),
                #[cfg(novarocks_dev_controls)]
                controls_test: host
                    .test_session
                    .as_ref()
                    .and_then(|s| s.mv.as_ref())
                    .and_then(|m| m.index.clone()),
                application: host.catalog_application_port(),
                controls: host.typed_connector_control(),
                index,
                wake,
            },
            join: None,
        })
    }

    pub(crate) fn install(
        &self,
        registry: &CoordinatorMetricsRegistry,
    ) -> Result<Arc<Metrics>, String> {
        let index = self.sources.index.clone();
        let application = Arc::downgrade(&self.sources.application);
        registry.install_mv_reconciliation(move || {
            let application = application.upgrade();
            index
                .partition_counts()
                .into_iter()
                .filter_map(|(name, id, count)| {
                    (admitted_runtime(application.as_deref(), &name) == Some(id)).then_some(count)
                })
                .sum()
        })
    }

    pub(crate) fn start(
        &mut self,
        host: &CoordinatorApplicationHost,
        interval: Duration,
        metrics: Arc<Metrics>,
    ) {
        assert!(self.join.is_none(), "MV reconciliation already running");
        self.join = Some(
            host.write_data_runtime()
                .spawn(self.sources.clone().run(interval, metrics)),
        );
    }

    #[cfg(test)]
    pub(crate) fn stopped_for_test(&self) -> bool {
        self.sources.wake.stop_view().is_stopped()
    }

    pub(crate) fn finished(&self) -> bool {
        self.join.as_ref().is_some_and(JoinHandle::is_finished)
    }

    pub(crate) fn stop(&self) {
        #[cfg(novarocks_dev_controls)]
        if !self.sources.wake.stop_view().is_stopped()
            && let Some(c) = &self.sources.controls_test
        {
            c.event("stop", serde_json::Value::Null);
        }
        self.sources.wake.stop();
    }

    pub(crate) async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.stop();
        let Some(join) = self.join.as_mut() else {
            return Ok(());
        };
        let result = tokio::time::timeout_at(deadline.into(), join)
            .await
            .map_err(|_| "MV reconciliation shutdown timed out".to_owned())?;
        self.join = None;
        #[cfg(novarocks_dev_controls)]
        if let Some(c) = &self.sources.controls_test {
            c.event(
                "joined",
                serde_json::json!({"success":matches!(result,Ok(Ok(())))}),
            );
        }
        result.map_err(|error| format!("MV reconciliation task failed: {error}"))?
    }
}

#[cfg(test)]
mod tests;
