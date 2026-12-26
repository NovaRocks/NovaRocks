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

//! Exercise the original grant, real pool and scheduler notification.
use super::*;
use crate::test_controls::testkit::{bind_fixture, controlled_memory, end_fixture, task};
use novarocks_dev_controls::{QueryLifecycleFaultKind, memory::TaskHold};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use novarocks_resource_api::stop::StopSource;
use std::time::Duration;

async fn until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("missing Task action progress");
}

#[test]
fn reservation_survives_advance_and_returns_once_on_end_or_stop() {
    for cancel in [false, true] {
        let fixture = controlled_memory(TaskHold {
            point: MemoryPoint::BeforeBlock,
            reserve_bytes: 90,
        });
        let kind = QueryLifecycleFaultKind::TaskMemoryHold;
        let binding = bind_fixture(&fixture, kind);
        let manager = LocalMemoryManager::for_worker(4096, 100, 100).unwrap();
        let query = manager.open_query(ExternalRef::new(2, 3), None).unwrap();
        let memory = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let stop = StopSource::new();
        let hold = MemoryHold::new(
            task(&fixture, 1),
            fixture.controls.clone(),
            stop.view(),
            rt.handle().clone(),
        );
        let position = Position::BeforeBlock(16);
        let signals = TaskSignals::new(fixture.directory.path(), &fixture.token, 0).unwrap();
        assert!(
            hold.reach(Position::Input(1), 0, &memory)
                .unwrap()
                .is_none()
        );
        let wait = hold.reach(position, 0, &memory).unwrap().unwrap();
        assert_eq!(wait.reason, WaitReason::Dependency);
        assert!(
            fixture
                .controls
                .claim_memory(task(&fixture, 2), MemoryPoint::BeforeBlock)
                .unwrap()
                .is_none()
        );
        rt.block_on(async {
            until(|| signals.received(Signal::Arrived).unwrap()).await;
            assert_eq!(query.outstanding_growth_bytes(), 0);
            signals.publish(Signal::Reserve).unwrap();
            until(|| signals.received(Signal::Reserved).unwrap()).await;
            assert_eq!(query.outstanding_growth_bytes(), 90);
            assert_eq!(query.accounted_bytes(), 90);
            assert_eq!(wait.observable.generation(), wait.observed_generation);
            if cancel {
                stop.request_stop();
            } else {
                signals.publish(Signal::Advance).unwrap();
                until(|| wait.observable.generation() != wait.observed_generation).await;
                assert!(hold.reach(position, 0, &memory).unwrap().is_none());
                assert_eq!(query.outstanding_growth_bytes(), 90);
                end_fixture(&fixture, kind, &binding);
            }
            until(|| signals.received(Signal::Released).unwrap()).await;
            assert_ne!(wait.observable.generation(), wait.observed_generation);
            assert_eq!(query.outstanding_growth_bytes(), 0);
            assert_eq!(query.accounted_bytes(), 0);
        });
        drop(hold);
        assert_eq!(query.outstanding_growth_bytes(), 0);
    }
}
