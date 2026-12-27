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

use novarocks_execution::runtime::termination::{DetachReason, Termination, WorkKind};
use prometheus::Registry;
use std::time::Duration;

fn task_sample(registry: &Registry) -> (i64, u64) {
    let mut pending = None;
    let mut deadline = None;
    for family in registry.gather() {
        for metric in family.get_metric() {
            let label = |name: &str| {
                metric
                    .get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value())
            };
            if label("kind") != Some("task") {
                continue;
            }
            match family.get_name() {
                "novarocks_detached_work_current" => {
                    pending = Some(metric.get_gauge().get_value() as i64)
                }
                "novarocks_detached_work_total" if label("reason") == Some("deadline") => {
                    deadline = Some(metric.get_counter().get_value() as u64)
                }
                _ => {}
            }
        }
    }
    (pending.unwrap(), deadline.unwrap())
}

#[test]
fn only_real_exit_decrements_the_role_gauge_and_labels_stay_bounded() {
    let worker = Termination::worker(Duration::from_millis(1));
    let registry = Registry::new();
    worker.register(&registry).unwrap();
    assert_eq!(task_sample(&registry), (0, 0));
    let item = worker.clone().detach(
        "q1",
        WorkKind::Task,
        DetachReason::Deadline,
        worker.timeout(),
        None,
    );
    assert_eq!(task_sample(&registry), (1, 1));
    item.exited("completed");
    assert_eq!(task_sample(&registry), (0, 1));
    drop(worker.detach(
        "q2",
        WorkKind::Task,
        DetachReason::UnprovenExit,
        Duration::ZERO,
        None,
    ));
    assert_eq!(task_sample(&registry), (1, 1));
    let fe = Registry::new();
    Termination::coordinator(Termination::DEFAULT_TIMEOUT)
        .register(&fe)
        .unwrap();
    for (registry, kinds) in [(registry, 2), (fe, 7)] {
        let families = registry.gather();
        assert_eq!(families.len(), 2);
        for family in families {
            let per_kind = match family.get_name() {
                "novarocks_detached_work_current" => 1,
                "novarocks_detached_work_total" => 3,
                other => panic!("unexpected family {other}"),
            };
            assert_eq!(family.get_metric().len(), kinds * per_kind);
            for metric in family.get_metric() {
                assert!(
                    metric
                        .get_label()
                        .iter()
                        .all(|l| matches!(l.get_name(), "kind" | "reason"))
                );
            }
        }
    }
}
