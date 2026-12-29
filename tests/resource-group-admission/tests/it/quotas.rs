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

use novarocks_query_admission::{
    AdmissionError, QueryAdmission, QueryPriority, QueueLimit, SelectionCriteria, StatementClaim,
    StatementPlace, StatementScheduling, Usage, UsageSource,
};
use novarocks_server_process::deployment_config::resource_group_manager_for_test;
use std::{
    sync::{Arc, Mutex},
    task::Waker,
    time::Duration,
};

#[derive(Default)]
struct Totals(Mutex<Usage>);
impl UsageSource for Totals {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        *self.0.lock().unwrap()
    }
}

fn open(json: &str) -> QueryAdmission {
    let manager = resource_group_manager_for_test(json.as_bytes()).unwrap();
    let q = QueryAdmission::with_manager(manager, Waker::wake);
    q.open();
    q
}

struct Request {
    place: Arc<StatementPlace>,
    claim: StatementClaim,
    totals: Arc<Totals>,
}

impl Request {
    fn set(&self, cpu_ms: u64, bytes: u64) {
        *self.totals.0.lock().unwrap() = Usage {
            cpu_ms,
            physical_bytes: bytes,
        };
    }

    async fn finish(self) {
        assert!(self.place.is_granted());
        self.claim.await.unwrap();
        assert!(self.place.settle());
    }
}

fn submit(q: &QueryAdmission, source: &str) -> Result<Request, AdmissionError> {
    let group = q.select(SelectionCriteria {
        user: "alice",
        groups: &[],
        original_user: "alice",
        authenticated_user: None,
        source: Some(source),
        client_tags: &Default::default(),
        estimates: Default::default(),
        query_text: "SELECT 1",
        query_type: None,
    })?;
    let place = q.statement();
    let totals = Arc::new(Totals::default());
    let claim = place.submit(
        StatementScheduling {
            group,
            priority: QueryPriority::DEFAULT,
        },
        None,
        totals.clone(),
    )?;
    Ok(Request {
        place,
        claim,
        totals,
    })
}

#[tokio::test(start_paused = true)]
async fn zero_concurrency_depends_on_the_rounded_cpu_penalty_interval() {
    for (limits, allowed) in [
        ("", false),
        (r#","hardCpuLimit":"1s""#, false),
        (r#","softCpuLimit":"0ms","hardCpuLimit":"1s""#, true),
        (r#","softCpuLimit":"0.4ms","hardCpuLimit":"1s""#, true),
        (r#","softCpuLimit":"0ms","hardCpuLimit":"0ms""#, false),
    ] {
        let q = open(&format!(
            r#"{{"cpuQuotaPeriod":"1s","rootGroups":[
            {{"name":"zero","hardConcurrencyLimit":0,"maxQueued":0{limits}}}
        ],"selectors":[{{"group":"zero"}}]}}"#
        ));
        let full = AdmissionError::QueryQueueFull(QueueLimit::File { blocked_depth: 1 });
        let result = submit(&q, "zero");
        if allowed {
            let first = result.unwrap();
            assert_eq!(submit(&q, "zero").err(), Some(full));
            first.finish().await;
        } else {
            assert_eq!(result.err(), Some(full));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn parent_cpu_and_leaf_scan_must_both_recover_before_grant() {
    const MIB: u64 = 1024 * 1024;
    let q = open(
        r#"{
  "cpuQuotaPeriod": "4s",
  "physicalDataScanQuotaPeriod": "6s",
  "rootGroups": [{
    "name": "global",
    "hardConcurrencyLimit": 4, "maxQueued": 4,
    "softCpuLimit": "2s", "hardCpuLimit": "4s",
    "subGroups": [{
      "name": "batch",
      "hardConcurrencyLimit": 4, "maxQueued": 2,
      "hardPhysicalDataScanLimit": "12MB"
    }]
  }],
  "selectors": [{"group": "global.batch"}]
}"#,
    );
    let first = submit(&q, "x").unwrap();
    first.set(4000, 12 * MIB);
    q.begin_quota_refresh().finish();
    let second = submit(&q, "x").unwrap();
    let history = second.place.observation();
    let queued = &history.quota_queued().unwrap().groups;
    assert_eq!(queued.len(), 2);
    assert!(queued[0].cpu_blocked && queued[1].scan_blocked);
    assert_eq!(queued[0].cpu_rate, Some(1000));
    assert_eq!(queued[1].hard_bytes, Some(12 * MIB));
    assert_eq!(queued[1].scan_rate, Some(2 * MIB as i64));
    first.set(4300, 14 * MIB);
    first.finish().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    q.begin_quota_refresh().finish();
    assert!(!second.place.is_granted());
    tokio::time::advance(Duration::from_secs(1)).await;
    q.begin_quota_refresh().finish();
    let granted = &history.quota_granted().unwrap().groups;
    assert_eq!((granted[0].spent_cpu_ms, granted[0].spent_bytes), (2300, 0));
    assert_eq!(
        (granted[1].spent_cpu_ms, granted[1].spent_bytes),
        (0, 10 * MIB as i64)
    );
    second.finish().await;
}

#[tokio::test(start_paused = true)]
async fn only_successful_configuration_binds_the_actual_segment_and_its_debt() {
    let q = open(
        r#"{
        "cpuQuotaPeriod":"8s",
        "rootGroups":[{"name":"g","hardConcurrencyLimit":3,"maxQueued":2,"hardCpuLimit":"8s",
            "subGroups":[
                {"name":"${USER}","hardConcurrencyLimit":2,"maxQueued":2,"hardCpuLimit":"4s"},
                {"name":"alice","hardConcurrencyLimit":1,"hardCpuLimit":"1e20ms"}
            ]}],
        "selectors":[{"source":"bound","group":"g.${USER}"},{"group":"g.alice"}]
    }"#,
    );
    assert!(
        matches!(submit(&q,"other"),Err(AdmissionError::InvalidQuotaDuration{field,..}) if field=="rootGroups[0].subGroups[1].hardCpuLimit")
    );
    let first = submit(&q, "bound").unwrap();
    let history = first.place.observation();
    let groups = &history.quota_granted().unwrap().groups;
    assert_eq!(
        (groups[0].cpu_rate, groups[1].cpu_rate),
        (Some(1000), Some(500))
    );
    first.set(4000, 0);
    first.finish().await;
    let second = submit(&q, "other").unwrap();
    let history = second.place.observation();
    assert_eq!(
        history.quota_queued().unwrap().groups[1].hard_cpu_ms,
        Some(4000)
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    q.begin_quota_refresh().finish();
    let groups = &history.quota_granted().unwrap().groups;
    assert_eq!(
        (groups[0].spent_cpu_ms, groups[1].spent_cpu_ms),
        (3000, 3500)
    );
    second.finish().await;
}
