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
            std::time::Instant::now(),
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

/// Verify that the private Worker grant can only be consumed by its own phase.
#[tokio::test]
async fn regexp_holds_are_claimed_only_for_the_selected_phase() {
    for (point, selected, other) in [
        (
            MemoryPoint::BeforeCompileFlush,
            RegexpPhase::Compile,
            RegexpPhase::Search,
        ),
        (
            MemoryPoint::BeforeSearchFlush,
            RegexpPhase::Search,
            RegexpPhase::Compile,
        ),
        (
            MemoryPoint::BeforeSearchFlush,
            RegexpPhase::Backtrack,
            RegexpPhase::Compile,
        ),
    ] {
        assert!(
            TaskHold {
                point,
                reserve_bytes: 1
            }
            .validate()
            .is_err()
        );
        let fixture = controlled_memory(TaskHold {
            point,
            reserve_bytes: 0,
        });
        let kind = QueryLifecycleFaultKind::TaskMemoryHold;
        let binding = bind_fixture(&fixture, kind);
        let stop = StopSource::new();
        let hold = MemoryHold::new(
            task(&fixture, 1),
            fixture.controls.clone(),
            stop.view(),
            tokio::runtime::Handle::current(),
            Instant::now(),
        );
        hold.before_regexp_flush(other, 256, &|| panic!("wrong phase"), &|| false);
        let arrived = std::cell::Cell::new(false);
        hold.before_regexp_flush(selected, 256, &|| arrived.set(true), &|| arrived.get());
        assert!(arrived.get());
        end_fixture(&fixture, kind, &binding);
    }
}

fn root_batch() -> Chunk {
    use arrow::{
        array::StringArray,
        datatypes::{DataType, Field},
    };
    use novarocks_execution::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let value = FunctionValueType::new(DataType::Utf8, true);
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("value", DataType::Utf8, true)),
        value.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let schema = ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap();
    Chunk::try_new_with_columns(
        Arc::new(schema),
        vec![Arc::new(StringArray::from(vec!["materialized input"]))],
    )
    .unwrap()
}

/// Inspect private claim ownership and lifetime after the original Task stops.
#[tokio::test]
async fn retained_root_is_independent_of_task_exit_and_cannot_reopen_after_release() {
    use crate::test_controls::testkit::controlled_root_backing;
    for (first, fail) in [(true, false), (true, true), (false, false)] {
        let fixture = controlled_root_backing(first);
        fixture
            .controls
            .install_root_backings(fixture.role.scope())
            .unwrap();
        bind_fixture(&fixture, QueryLifecycleFaultKind::TaskMemoryHold);
        let manager = LocalMemoryManager::for_worker(4096, 100, 100).unwrap();
        let query = manager.open_query(ExternalRef::new(71, 73), None).unwrap();
        let memory = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let stop = StopSource::new();
        let hold = MemoryHold::new(
            task(&fixture, 1),
            fixture.controls.clone(),
            stop.view(),
            tokio::runtime::Handle::current(),
            std::time::Instant::now(),
        );
        let signals = TaskSignals::new(fixture.directory.path(), &fixture.token, 0).unwrap();
        // An existing arrival makes the actual publication fail.
        if fail {
            signals.publish(Signal::Arrived).unwrap();
        }
        let input = root_batch();
        let array = Arc::downgrade(&input.columns()[0]);
        let observer = hold
            .accepted_root(&input, 0, &memory, Instant::now())
            .unwrap()
            .unwrap();
        let wait = observer.wait().unwrap().unwrap();
        if fail {
            drop(input);
            until(|| signals.received(Signal::Released).unwrap()).await;
            assert!(observer.wait().is_err());
            assert!(array.upgrade().is_none());
            continue;
        }
        until(|| signals.received(Signal::Arrived).unwrap()).await;
        assert_eq!(wait.reason, WaitReason::Dependency);
        assert!(!signals.received(Signal::Advanced).unwrap());
        assert!(
            hold.accepted_root(&input, 0, &memory, Instant::now())
                .unwrap()
                .is_none()
        );
        drop(input);
        let segment = bytes::Bytes::from(vec![9u8; 1024]);
        if !first {
            signals.publish(Signal::Advance).unwrap();
            until(|| wait.observable.generation() != wait.observed_generation).await;
            assert!(observer.wait().unwrap().is_none());
            assert!(!signals.received(Signal::Advanced).unwrap());
            observer.advancing();
            observer.advanced().unwrap();
            assert!(signals.received(Signal::Advanced).unwrap());
            assert!(observer.retain_segment());
            observer.published(Instant::now(), 1, false, Some(segment.clone()));
            assert!(!segment.is_unique());
        }
        stop.request_stop();
        until(|| signals.received(Signal::Released).unwrap()).await;
        drop(hold);
        fixture
            .controls
            .release_root_backings(Some(&fixture.directory.path().join("foreign")));
        assert_eq!(array.upgrade().is_some(), first);
        assert_eq!(segment.is_unique(), first);
        fixture
            .controls
            .release_root_backings(Some(fixture.directory.path()));
        assert!(array.upgrade().is_none());
        assert!(segment.is_unique());
        assert!(!observer.retain_segment());
        observer.published(Instant::now(), 2, false, Some(segment.clone()));
        assert!(segment.is_unique());
        fixture.controls.release_root_backings(None);
    }
}

#[test]
fn materialized_root_bytes_exclude_repeated_views_and_overlapping_slices() {
    use arrow::array::{ArrayRef, RecordBatch, StringArray};
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "bc", "def"]));
    let batch = RecordBatch::try_from_iter([
        ("left", values.slice(0, 2)),
        ("right", values.slice(1, 2)),
        ("alias", values.slice(0, 2)),
    ])
    .unwrap();
    assert_eq!(backing::payload_bytes(&batch), 6);
}
