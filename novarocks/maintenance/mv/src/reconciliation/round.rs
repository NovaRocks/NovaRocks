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

// Design: ADR-0344 (docs/adr/ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md)

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{
    scan::scan,
    schedule::{AdmissionWake, Batch, Schedule, Update},
};
use crate::domain::rewrite_prep::admitted_runtime;
use crate::reconciliation::{Metrics, Outcome, Trigger};
use crate::rewrite_index::{CatalogStatus, RewriteIndex, RewriteRound};
use novarocks_catalog::{CatalogApplicationPort, CatalogConfigurationAdmission};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorControlResolver};
use novarocks_connector_types::{
    CatalogHandle, CatalogName as Catalog, ConnectorControlRuntimeId as Runtime, ConnectorName,
};

type Desired = BTreeMap<CatalogHandle, ConnectorName>;

#[derive(Clone)]
pub(super) struct Sources {
    pub(super) desired: Arc<dyn Fn() -> Result<Desired, String> + Send + Sync>,
    pub(super) application: Arc<dyn CatalogApplicationPort>,
    pub(super) controls: Arc<dyn ConnectorControlResolver>,
    pub(super) index: RewriteIndex,
    #[cfg(novarocks_dev_controls)]
    pub(super) controls_test: Option<Arc<super::test_controls::Controls>>,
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
        connector: &ConnectorName,
    ) -> Option<ConnectorControlPlanningPin> {
        let name = handle.catalog_name();
        let CatalogConfigurationAdmission::Ready(original) =
            self.application.admit_catalog_configuration(name)
        else {
            return None;
        };
        if original.runtime.catalog_name != *name
            || original.binding_key.catalog_name != *name
            || original.runtime.connector_name != *connector
        {
            return None;
        }
        let pin = self.controls.acquire_current(name).ok()?;
        let binding = pin.binding();
        if binding.catalog_handle().ok()? != handle
            || binding.descriptor().connector_name != *connector
            || binding.descriptor().catalog_name != *name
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

    fn inventory(&self) -> Result<HashMap<Catalog, (CatalogHandle, ConnectorName)>, String> {
        let mut result = HashMap::new();
        for (handle, connector) in (self.desired)()? {
            if result
                .insert(handle.catalog_name().clone(), (handle, connector))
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
        metrics: &dyn Metrics,
    ) -> Result<(Outcome, Vec<Update>), String> {
        let mut base = self.index.begin_round();
        let desired = self.inventory()?;
        let mut targets = batch.targets.clone();
        if batch.trigger == Trigger::Regular {
            targets.extend(desired.keys().cloned());
            targets.extend(base.starts().keys().cloned());
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(c) = &self.controls_test {
            let selected=targets.iter().filter(|n|c.observes(n)).map(|n|serde_json::json!({
                "catalog":n.as_str(),
                "start":base.starts().get(n).map(|r|uuid::Uuid::from_bytes(r.to_bytes())),
                "pending":batch.requested.contains(n),
                "due":batch.due.iter().filter(|(name,_)|name==n).map(|(_,r)|uuid::Uuid::from_bytes(r.to_bytes())).collect::<Vec<_>>(),
            })).collect::<Vec<_>>();
            c.event("begin",serde_json::json!({"trigger":batch.trigger.label(),"targets":selected,"entries":c.entries(&self.index)}));
        }
        let mut partial = false;
        let mut observations = BTreeMap::new();
        for name in &targets {
            if self.wake.stop_view().is_stopped() {
                return Ok((Outcome::Abandoned, vec![]));
            }
            let result = match desired.get(name) {
                None => Observation::Deleted,
                Some((_, connector)) if connector.as_str() != "iceberg" => Observation::Static,
                Some((handle, connector)) => match self.pin(handle, connector) {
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
                                    #[cfg(novarocks_dev_controls)]
                                    if let Some(c) = &self.controls_test
                                        && c.observes(name)
                                    {
                                        c.event("coverage",serde_json::json!({"catalog":name.as_str(),"runtime":uuid::Uuid::from_bytes(runtime.to_bytes()),
                                            "views":coverage.candidates.iter().map(|v|uuid::Uuid::from_bytes(v.view_uuid)).collect::<Vec<_>>(),
                                            "failed_namespaces":coverage.failed_namespaces.iter().map(|n|n.as_ref()).collect::<Vec<_>>(),
                                            "failed_views":coverage.failed_views.iter().map(|v|(v.namespace.as_ref(),v.view.as_ref())).collect::<Vec<_>>()}));
                                    }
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
            #[cfg(novarocks_dev_controls)]
            if let Some(c) = &self.controls_test
                && c.observes(name)
            {
                let (state, id) = match result {
                    Observation::Failed(id) => ("failed", Some(id)),
                    Observation::Covered(id) => ("covered", Some(id)),
                    Observation::Unavailable => ("unavailable", None),
                    Observation::Static => ("static", None),
                    Observation::StaleRetry => ("stale-retry", None),
                    Observation::Deleted => ("deleted", None),
                };
                c.event("catalog",serde_json::json!({"catalog":name.as_str(),"status":state,"runtime":id.map(|id|uuid::Uuid::from_bytes(id.to_bytes()))}));
            }
            observations.insert(name.clone(), result);
            metrics.catalog_processed();
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(c) = &self.controls_test
            && let Err(e) = c.merge().await
        {
            tracing::warn!(%e,"MV reconciliation merge barrier failed");
            self.wake.stop_view().stopped().await;
            return Ok((Outcome::Abandoned, vec![]));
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
                && let Some((_, connector)) = desired.get(&name)
                && connector.as_str() == "iceberg"
                && let Some(id) = self.admitted(&name)
                && !matches!(observation,Observation::Failed(failed) if failed==id)
            {
                self.wake.request(name);
            }
        }
        let outcome = if partial {
            Outcome::Partial
        } else {
            Outcome::Complete
        };
        #[cfg(novarocks_dev_controls)]
        if let Some(c) = &self.controls_test {
            let changes=receipt.changes.iter().filter(|(n,_)|c.observes(n)).map(|(n,change)|serde_json::json!({
                "catalog":n.as_str(),"adopted":change.adopted,"retired":change.retired,"discarded":change.discarded
            })).collect::<Vec<_>>();
            c.event("published",serde_json::json!({"outcome":outcome.label(),"changes":changes,"entries":c.entries(&self.index)}));
        }
        Ok((outcome, updates))
    }

    pub(super) async fn run(
        self,
        interval: Duration,
        metrics: Arc<dyn Metrics>,
    ) -> Result<(), String> {
        let mut schedule = Schedule::new(interval);
        let stop = self.wake.stop_view();
        #[cfg(novarocks_dev_controls)]
        if let Some(c) = &self.controls_test {
            tokio::select! {
                biased;
                _ = stop.stopped()=>return Ok(()),
                result=c.wait(super::test_controls::Stage::First,None)=>{
                    if let Err(e)=result{
                        tracing::warn!(%e,"MV reconciliation startup barrier failed");
                        stop.stopped().await;
                        return Ok(());
                    }
                }
            }
        }
        while let Some(batch) = schedule.next(&self.wake).await {
            let start = Instant::now();
            #[cfg(novarocks_dev_controls)]
            if let Some(c) = &self.controls_test {
                c.start();
            }
            metrics.start();
            let (outcome, updates) = tokio::select! {
                biased;
                _=stop.stopped()=>(Outcome::Abandoned,vec![]),
                result=self.reconcile(&batch,&schedule,metrics.as_ref())=>match result {
                    Ok(completion)=>completion,
                    Err(reason)=>{
                        tracing::warn!(%reason,"MV reconciliation round abandoned");
                        (Outcome::Abandoned,vec![])
                    }
                }
            };
            #[cfg(novarocks_dev_controls)]
            if outcome == Outcome::Abandoned
                && let Some(c) = &self.controls_test
            {
                c.event(
                    "abandoned",
                    serde_json::json!({"stopped":stop.is_stopped()}),
                );
            }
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
