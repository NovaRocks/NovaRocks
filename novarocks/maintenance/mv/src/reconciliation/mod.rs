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
pub mod test_controls;

use crate::domain::rewrite_prep::admitted_runtime;
use novarocks_catalog::CatalogAdmissionObserver;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trigger {
    Regular,
    CatchUp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Complete,
    Partial,
    Abandoned,
}

pub trait Metrics: Send + Sync {
    fn start(&self);
    fn catalog_processed(&self);
    fn skipped_view(&self);
    fn catalog_retry(&self);
    fn finish(&self, trigger: Trigger, outcome: Outcome, duration: Duration);
}
use crate::rewrite_index::RewriteIndex;
use round::Sources;
use schedule::AdmissionWake;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

pub struct Reconciler {
    sources: Sources,
    join: Option<JoinHandle<Result<(), String>>>,
}

impl Reconciler {
    pub fn new(
        projection: Arc<novarocks_catalog::CatalogRuntimeProjection>,
        service: Arc<novarocks_catalog::CatalogApplicationService>,
        application: Arc<dyn novarocks_catalog::CatalogApplicationPort>,
        controls: Arc<dyn novarocks_connector_api::connector::ConnectorControlResolver>,
        #[cfg(novarocks_dev_controls)] controls_test: Option<Arc<test_controls::Controls>>,
        index: RewriteIndex,
    ) -> Result<Self, String> {
        let wake = Arc::new(AdmissionWake::default());
        let observer: Arc<dyn CatalogAdmissionObserver> = wake.clone();
        projection
            .bind_admission_observer(&observer)
            .map_err(|e| e.to_string())?;

        Ok(Self {
            sources: Sources {
                desired: Arc::new(move || {
                    service
                        .desired_catalogs()
                        .map_err(|_| "desired catalog enumeration failed".to_string())
                }),
                #[cfg(novarocks_dev_controls)]
                controls_test,
                application,
                controls,
                index,
                wake,
            },
            join: None,
        })
    }

    pub fn count_entries(&self) -> impl Fn() -> usize + Send + Sync + 'static + use<> {
        let index = self.sources.index.clone();
        let application = Arc::downgrade(&self.sources.application);
        move || {
            let application = application.upgrade();
            index
                .partition_counts()
                .into_iter()
                .filter_map(|(name, id, count)| {
                    (admitted_runtime(application.as_deref(), &name) == Some(id)).then_some(count)
                })
                .sum()
        }
    }

    pub fn start(
        &mut self,
        runtime: &tokio::runtime::Handle,
        interval: Duration,
        metrics: Arc<dyn Metrics>,
    ) {
        assert!(self.join.is_none(), "MV reconciliation already running");
        self.join = Some(runtime.spawn(self.sources.clone().run(interval, metrics)));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn test_join(&mut self) -> &mut Option<JoinHandle<Result<(), String>>> {
        &mut self.join
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn stopped_for_test(&self) -> bool {
        self.sources.wake.stop_view().is_stopped()
    }

    pub fn finished(&self) -> bool {
        self.join.as_ref().is_some_and(JoinHandle::is_finished)
    }

    pub fn stop(&self) {
        #[cfg(novarocks_dev_controls)]
        if !self.sources.wake.stop_view().is_stopped()
            && let Some(c) = &self.sources.controls_test
        {
            c.event("stop", serde_json::Value::Null);
        }
        self.sources.wake.stop();
    }

    pub async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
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
impl Trigger {
    pub fn label(self) -> &'static str {
        match self {
            Self::Regular => "regular",
            Self::CatchUp => "catch_up",
        }
    }
}
impl Outcome {
    pub fn label(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Abandoned => "abandoned",
        }
    }
}
