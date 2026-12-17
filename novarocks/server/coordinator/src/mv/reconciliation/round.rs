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

//! One scan owns one installer, from the first admission observation to exchange.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{
    scan::scan,
    schedule::{AdmissionWake, Batch, Schedule, Update},
};
use crate::metrics::mv_reconciliation::{Metrics, Outcome, Trigger};
use crate::mv::domain::rewrite_prep::admitted_runtime;
use novarocks_catalog::{CatalogApplicationPort, CatalogConfigurationAdmission};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorControlResolver};
use novarocks_connector_types::{
    CatalogHandle, ConnectorControlRuntimeId as Runtime, ConnectorInstanceId as Catalog,
    ConnectorProviderId,
};
use novarocks_mv::rewrite_index::{CatalogStatus, RewriteIndex, RewriteRound};

type Desired = BTreeMap<CatalogHandle, ConnectorProviderId>;

#[derive(Clone)]
pub(super) struct Sources {
    pub(super) desired: Arc<dyn Fn() -> Result<Desired, String> + Send + Sync>,
    pub(super) application: Arc<dyn CatalogApplicationPort>,
    pub(super) controls: Arc<dyn ConnectorControlResolver>,
    pub(super) index: RewriteIndex,
    pub(super) wake: Arc<AdmissionWake>,
}

#[derive(Debug, Clone, Copy)]
enum Observation {
    Unavailable,
    Static,
    Failed(Runtime),
    Covered(Runtime),
    StaleRetry,
    Deleted,
}

impl Sources {
    fn pin(
        &self,
        handle: &CatalogHandle,
        provider: &ConnectorProviderId,
    ) -> Option<ConnectorControlPlanningPin> {
        let name = handle.catalog_name();
        let CatalogConfigurationAdmission::Ready(original) =
            self.application.admit_catalog_configuration(name)
        else {
            return None;
        };
        if original.runtime.instance_id != *name
            || original.binding_key.instance_id != *name
            || original.runtime.provider_id != *provider
        {
            return None;
        }
        let pin = self.controls.acquire_current(name).ok()?;
        let binding = pin.binding();
        if binding.catalog_handle().ok()? != handle
            || binding.descriptor().provider_id != *provider
            || binding.descriptor().instance_id != *name
            || binding.incarnation() != original.binding_key.incarnation
            || pin.control_runtime_id() != original.control_runtime_id
            || self.application.admit_catalog_configuration(name)
                != CatalogConfigurationAdmission::Ready(original)
        {
            return None;
        }
        Some(pin)
    }

    fn admitted(&self, name: &Catalog) -> Option<Runtime> {
        admitted_runtime(Some(self.application.as_ref()), name)
    }

    fn inventory(&self) -> Result<HashMap<Catalog, (CatalogHandle, ConnectorProviderId)>, String> {
        let mut result = HashMap::new();
        for (handle, provider) in (self.desired)()? {
            if result
                .insert(handle.catalog_name().clone(), (handle, provider))
                .is_some()
            {
                return Err("ambiguous desired catalog name".into());
            }
        }
        Ok(result)
    }

    pub(super) async fn reconcile(
        &self,
        batch: &Batch,
        schedule: &Schedule,
        metrics: &Metrics,
    ) -> Result<(Outcome, Vec<Update>), String> {
        let mut base = self.index.begin_round();
        let desired = self.inventory()?;
        let mut targets = batch.targets.clone();
        if batch.trigger == Trigger::Regular {
            targets.extend(desired.keys().cloned());
            targets.extend(base.starts().keys().cloned());
        }
        let mut partial = false;
        let mut observations = BTreeMap::new();
        for name in &targets {
            if self.wake.stop_view().is_stopped() {
                return Ok((Outcome::Abandoned, vec![]));
            }
            let result = match desired.get(name) {
                None => Observation::Deleted,
                Some((_, provider)) if provider.as_str() != "iceberg" => Observation::Static,
                Some((handle, provider)) => match self.pin(handle, provider) {
                    None => Observation::Unavailable,
                    Some(pin) => {
                        let runtime = pin.control_runtime_id();
                        if !batch.should_scan(name, runtime) {
                            Observation::StaleRetry
                        } else {
                            if batch.is_retry(name, runtime) {
                                metrics.catalog_retry();
                            }
                            let result = scan(&pin, self.wake.stop_view(), metrics).await;
                            drop(pin);
                            match result {
                                Ok(Some(coverage)) => {
                                    partial |= !coverage.failed_namespaces.is_empty()
                                        || !coverage.failed_views.is_empty();
                                    base.prepare(name.clone(), runtime, coverage)?;
                                    Observation::Covered(runtime)
                                }
                                Ok(None) => Observation::Static,
                                Err(error) => {
                                    tracing::warn!(?name,?runtime,kind=?error.kind(),"MV reconciliation catalog read failed");
                                    Observation::Failed(runtime)
                                }
                            }
                        }
                    }
                },
            };
            partial |= matches!(
                result,
                Observation::Unavailable | Observation::Failed(_) | Observation::StaleRetry
            );
            tracing::debug!(?name, ?result, "MV reconciliation catalog processed");
            observations.insert(name.clone(), result);
            metrics.catalog_processed();
        }
        self.publish(base, observations, schedule, partial)
    }

    fn publish(
        &self,
        base: RewriteRound,
        observations: BTreeMap<Catalog, Observation>,
        schedule: &Schedule,
        mut partial: bool,
    ) -> Result<(Outcome, Vec<Update>), String> {
        let desired = self.inventory()?;
        let checks: HashMap<_, _> = observations
            .keys()
            .map(|name| {
                let status = if desired.contains_key(name) {
                    self.admitted(name)
                        .map_or(CatalogStatus::Unavailable, CatalogStatus::Admitted)
                } else {
                    CatalogStatus::Deleted
                };
                (name.clone(), status)
            })
            .collect();
        let mut updates = Vec::new();
        for (name, id) in schedule.retries() {
            if checks.get(name).is_some_and(|status| status.retired(*id)) {
                updates.push(Update::Retired(name.clone(), *id));
            }
        }
        let mut pending = Some(base);
        let Some(receipt) = self
            .wake
            .while_running(|| pending.take().expect("one publication").publish(&checks))
        else {
            return Ok((Outcome::Abandoned, vec![]));
        };
        for (name, observation) in observations {
            let change = receipt.changes[&name];
            partial |= change.discarded;
            let status = checks[&name];
            match observation {
                Observation::Failed(id) if !status.retired(id) => {
                    updates.push(Update::Failed(name.clone(), id))
                }
                Observation::Covered(id) => updates.push(Update::Succeeded(name.clone(), id)),
                Observation::Static if let CatalogStatus::Admitted(id) = status => {
                    updates.push(Update::Succeeded(name.clone(), id))
                }
                _ => {}
            }
            // Only a newly discovered successor or discarded usable coverage
            // can wake another batch. A failed successor owns its own backoff.
            let successor = match observation {
                Observation::Covered(id) | Observation::Failed(id) => status.retired(id),
                _ => false,
            };
            if (change.discarded || successor)
                && let Some((_, provider)) = desired.get(&name)
                && provider.as_str() == "iceberg"
                && let Some(id) = self.admitted(&name)
                && !matches!(observation,Observation::Failed(failed) if failed==id)
            {
                self.wake.request(name);
            }
        }
        Ok((
            if partial {
                Outcome::Partial
            } else {
                Outcome::Complete
            },
            updates,
        ))
    }

    pub(super) async fn run(self, interval: Duration, metrics: Arc<Metrics>) -> Result<(), String> {
        let mut schedule = Schedule::new(interval);
        let stop = self.wake.stop_view();
        while let Some(batch) = schedule.next(&self.wake).await {
            let start = Instant::now();
            metrics.start();
            let (outcome, updates) = tokio::select! {
                biased;
                _=stop.stopped()=>(Outcome::Abandoned,vec![]),
                result=self.reconcile(&batch,&schedule,&metrics)=>match result {
                    Ok(completion)=>completion,
                    Err(reason)=>{
                        tracing::warn!(%reason,"MV reconciliation round abandoned");
                        (Outcome::Abandoned,vec![])
                    }
                }
            };
            metrics.finish(batch.trigger, outcome, start.elapsed());
            tracing::info!(trigger=batch.trigger.label(),outcome=outcome.label(),elapsed=?start.elapsed(),"MV reconciliation round finished");
            if stop.is_stopped() {
                break;
            }
            schedule.finish(batch.trigger, updates)?;
        }
        Ok(())
    }
}
