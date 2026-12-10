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

use novarocks_coordination_types::ExecutorKind;
use novarocks_query::cpu::{ElasticExecutorObservation, ElasticExecutorSnapshot};
use prometheus::{
    IntCounterVec, IntGaugeVec, Opts, Registry,
    core::{Collector, Desc},
    proto::{Metric, MetricFamily},
};

struct ExecutorMetrics {
    observations: [(ExecutorKind, Option<ElasticExecutorObservation>); 3],
    threads: IntGaugeVec,
    running_jobs: IntGaugeVec,
    spawn_failures: IntCounterVec,
}

impl ExecutorMetrics {
    fn new(
        dispatcher: ElasticExecutorObservation,
        connector: ElasticExecutorObservation,
        state_store: Option<ElasticExecutorObservation>,
    ) -> Result<Self, String> {
        let observations = [
            (ExecutorKind::Dispatcher, Some(dispatcher)),
            (ExecutorKind::ConnectorIo, Some(connector)),
            (ExecutorKind::StateStore, state_store),
        ];
        for (kind, observation) in &observations {
            if observation
                .as_ref()
                .is_some_and(|source| source.kind() != *kind)
            {
                return Err(format!(
                    "wrong metrics observation for {} executor",
                    kind.label()
                ));
            }
        }
        let create = || -> Result<Self, prometheus::Error> {
            let threads = IntGaugeVec::new(
                Opts::new(
                    "novarocks_coordinator_executor_threads",
                    "Live threads owned by the coordinator executor, including idle threads.",
                ),
                &["executor"],
            )?;
            let running_jobs = IntGaugeVec::new(
                Opts::new(
                    "novarocks_coordinator_executor_running_jobs",
                    "Jobs running on the coordinator executor.",
                ),
                &["executor"],
            )?;
            let spawn_failures = IntCounterVec::new(
                Opts::new(
                    "novarocks_coordinator_executor_thread_spawn_failures_total",
                    "Cumulative failures to create a thread for the coordinator executor.",
                ),
                &["executor"],
            )?;
            for (kind, _) in &observations {
                let labels = [kind.label()];
                threads.get_metric_with_label_values(&labels)?;
                running_jobs.get_metric_with_label_values(&labels)?;
                spawn_failures.get_metric_with_label_values(&labels)?;
            }
            Ok(Self {
                observations,
                threads,
                running_jobs,
                spawn_failures,
            })
        };
        create().map_err(|error| format!("initialize coordinator executor metrics: {error}"))
    }
}

fn sample<'a>(families: &'a mut [MetricFamily], kind: ExecutorKind) -> &'a mut Metric {
    families[0]
        .mut_metric()
        .iter_mut()
        .find(|metric| metric.get_label()[0].get_value() == kind.label())
        .expect("executor metrics declare exactly one sample per owner")
}

impl Collector for ExecutorMetrics {
    fn desc(&self) -> Vec<&Desc> {
        let mut descriptions = self.threads.desc();
        descriptions.extend(self.running_jobs.desc());
        descriptions.extend(self.spawn_failures.desc());
        descriptions
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut threads = self.threads.collect();
        let mut running_jobs = self.running_jobs.collect();
        let mut spawn_failures = self.spawn_failures.collect();
        for (kind, observation) in &self.observations {
            let snapshot = observation.as_ref().map_or(
                ElasticExecutorSnapshot {
                    threads: 0,
                    running_jobs: 0,
                    spawn_failures: 0,
                },
                ElasticExecutorObservation::snapshot,
            );
            sample(&mut threads, *kind)
                .mut_gauge()
                .set_value(snapshot.threads as f64);
            sample(&mut running_jobs, *kind)
                .mut_gauge()
                .set_value(snapshot.running_jobs as f64);
            sample(&mut spawn_failures, *kind)
                .mut_counter()
                .set_value(snapshot.spawn_failures as f64);
        }
        threads.extend(running_jobs);
        threads.extend(spawn_failures);
        threads
    }
}

pub(super) fn register(
    registry: &Registry,
    dispatcher: ElasticExecutorObservation,
    connector: ElasticExecutorObservation,
    state_store: Option<ElasticExecutorObservation>,
) -> Result<(), String> {
    let metrics = ExecutorMetrics::new(dispatcher, connector, state_store)?;
    registry
        .register(Box::new(metrics))
        .map_err(|error| format!("register coordinator executor metrics: {error}"))
}
