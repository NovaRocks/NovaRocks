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

//! Drive the single waiter's monotonic deadlines and admission races in isolation.

use std::collections::BTreeSet;
use std::time::Duration;

use futures::FutureExt;
use novarocks_connector_types::{CatalogName as Catalog, ConnectorControlRuntimeId as Runtime};
use tokio::time::{Instant, advance};

use super::super::schedule::{AdmissionWake, Batch, Schedule, Update};
use crate::catalog_application::CatalogAdmissionObserver;
use crate::metrics::mv_reconciliation::Trigger::{CatchUp, Regular};

const FIRST: Runtime = Runtime::from_bytes([1; 16]);
const SECOND: Runtime = Runtime::from_bytes([2; 16]);

fn lake() -> Catalog {
    Catalog::parse("lake").unwrap()
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn development_admission_wakes_real_discovery_and_scans_only_the_current_warehouse() {
    use super::{
        CoordinatorMetricsRegistry, Fixture, NS, Outcome, RestTestCatalog, Sources, empty, scripted,
    };
    use crate::catalog_application::CatalogRuntimeProjection;
    use novarocks_catalog::{
        CatalogApplicationPort, CatalogApplicationService, CatalogCreateCommand,
        CatalogDesiredStateSource, CatalogDesiredStateSourceInput, CatalogDropCommand,
        ConnectorControlHost, test_support::memory_mutation,
    };
    use std::sync::Arc;

    enum AfterAdmission {
        Keep,
        Drop,
        Recreate,
    }
    use AfterAdmission::*;
    for action in [Keep, Drop, Recreate] {
        let original = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
        let replacement = RestTestCatalog::with_script(scripted().on("GET", NS, empty()));
        let controls = Arc::new(
            ConnectorControlHost::with_role_factories(vec![Arc::new(Fixture::iceberg_factory())])
                .unwrap(),
        );
        let projection = CatalogRuntimeProjection::new();
        let service = Arc::new(CatalogApplicationService::new(
            CatalogDesiredStateSource::from_input(
                CatalogDesiredStateSourceInput::DevMemory,
                novarocks_cluster_types::testkit::coordinator_process_id(),
            )
            .unwrap(),
            controls.clone(),
            projection.publisher(),
            tokio::runtime::Handle::current(),
        ));
        let wake = Arc::new(AdmissionWake::default());
        let observer: Arc<dyn CatalogAdmissionObserver> = wake.clone();
        projection.bind_admission_observer(&observer).unwrap();
        let desired = service.clone();
        let sources = Sources {
            controls_test: None,
            application: service.clone(),
            controls,
            index: Default::default(),
            wake,
            desired: Arc::new(move || {
                desired
                    .desired_catalogs()
                    .map_err(|error| error.to_string())
            }),
        };
        let metrics = CoordinatorMetricsRegistry::new()
            .unwrap()
            .install_mv_reconciliation(|| 0)
            .unwrap();
        let mut schedule = Schedule::new(Duration::from_secs(3600));
        let first = schedule.next(&sources.wake).await.unwrap();
        assert_eq!(first.trigger, Regular);
        let (outcome, updates) = sources
            .reconcile(&first, &schedule, &metrics)
            .await
            .unwrap();
        assert_eq!(outcome, Outcome::Complete);
        schedule.finish(first.trigger, updates).unwrap();
        assert!(sources.index.partition_counts().is_empty());
        assert!(schedule.next(&sources.wake).now_or_never().is_none());

        let create = |warehouse: &RestTestCatalog| CatalogCreateCommand {
            catalog_name: lake(),
            display_name: "lake".into(),
            connector_name: "iceberg".into(),
            properties: warehouse.catalog_properties().to_vec(),
            if_not_exists: false,
        };
        service
            .create_catalog_in_memory(create(&original), memory_mutation(true).0)
            .await
            .unwrap();
        let current = || {
            service
                .admit_catalog_configuration(&lake())
                .require_ready(&lake())
                .unwrap()
                .control_runtime_id
        };
        let original_id = current();
        if !matches!(action, Keep) {
            service
                .drop_catalog_in_memory(
                    CatalogDropCommand {
                        catalog_name: lake(),
                        if_exists: false,
                    },
                    memory_mutation(true).0,
                )
                .await
                .unwrap();
        }
        if matches!(action, Recreate) {
            service
                .create_catalog_in_memory(create(&replacement), memory_mutation(true).0)
                .await
                .unwrap();
            assert_ne!(current(), original_id);
        }
        // No test-issued request and no time advance. Only the real CREATE
        // notification can make this poll ready before the next regular scan.
        let batch = schedule
            .next(&sources.wake)
            .now_or_never()
            .expect("missing admission")
            .unwrap();
        assert_eq!(batch.trigger, CatchUp);
        assert_eq!(batch.targets, BTreeSet::from([lake()]));
        let (outcome, updates) = sources
            .reconcile(&batch, &schedule, &metrics)
            .await
            .unwrap();
        assert_eq!(outcome, Outcome::Complete);
        schedule.finish(batch.trigger, updates).unwrap();
        assert!(schedule.next(&sources.wake).now_or_never().is_none());
        let scans = (
            original.requests_to("GET", NS).len(),
            replacement.requests_to("GET", NS).len(),
        );
        match action {
            Drop => {
                assert_eq!(scans, (0, 0));
                assert!(sources.index.partition_counts().is_empty());
            }
            Keep | Recreate => {
                assert_eq!(
                    scans,
                    if matches!(action, Keep) {
                        (1, 0)
                    } else {
                        (0, 1)
                    }
                );
                assert_eq!(sources.index.partition_counts(), [(lake(), current(), 0)]);
            }
        }
    }
}

async fn take_after(schedule: &mut Schedule, wake: &AdmissionWake, millis: u64) -> Batch {
    advance(Duration::from_millis(millis - 1)).await;
    assert!(schedule.next(wake).now_or_never().is_none());
    advance(Duration::from_millis(1)).await;
    schedule.next(wake).now_or_never().unwrap().unwrap()
}

#[tokio::test(start_paused = true)]
async fn regular_round_starts_immediately_and_waits_a_full_interval_after_finishing() {
    let wake = AdmissionWake::default();
    let mut schedule = Schedule::new(Duration::from_secs(10));
    let first = schedule.next(&wake).now_or_never().unwrap().unwrap();
    assert_eq!(first.trigger, Regular);
    assert!(first.targets.is_empty());
    advance(Duration::from_secs(25)).await;
    schedule.finish(first.trigger, []).unwrap();

    wake.catalog_admitted(&lake());
    wake.catalog_admitted(&lake());
    let batch = schedule.next(&wake).await.unwrap();
    assert_eq!(batch.trigger, CatchUp);
    assert_eq!(batch.targets, BTreeSet::from([lake()]));
    assert!(!batch.is_retry(&lake(), FIRST));

    // A new admission during resolution must survive consumption of this batch.
    wake.catalog_admitted(&lake());
    wake.request(lake());
    advance(Duration::from_secs(4)).await;
    schedule.finish(batch.trigger, []).unwrap();
    let second = schedule.next(&wake).await.unwrap();
    assert_eq!(second.trigger, CatchUp);
    assert!(second.should_scan(&lake(), SECOND));
    schedule.finish(second.trigger, []).unwrap();
    let regular = take_after(&mut schedule, &wake, 6000).await;
    assert_eq!(regular.trigger, Regular);
    assert!(regular.targets.is_empty());
    assert!(regular.should_scan(&lake(), SECOND));
}

#[tokio::test(start_paused = true)]
async fn due_regular_round_absorbs_admissions_and_overdue_retries_without_replay() {
    let mut schedule = Schedule::new(Duration::from_secs(1));
    let wake = AdmissionWake::default();
    let other = Catalog::parse("other").unwrap();
    let first = schedule.next(&wake).await.unwrap();
    schedule
        .finish(first.trigger, [Update::Failed(lake(), FIRST)])
        .unwrap();
    wake.request(other.clone());
    let catch_up = schedule.next(&wake).await.unwrap();
    assert_eq!(catch_up.targets, BTreeSet::from([other.clone()]));
    advance(Duration::from_secs(3)).await;
    wake.request(other.clone());
    schedule.finish(CatchUp, []).unwrap();
    let regular = schedule.next(&wake).await.unwrap();
    assert_eq!(regular.trigger, Regular);
    assert_eq!(regular.targets, BTreeSet::from([lake(), other]));
    assert!(!regular.is_retry(&lake(), FIRST));
    // Failed enumeration gives no new information about either binding.
    schedule.finish(Regular, []).unwrap();
    assert!(schedule.next(&wake).now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn jitter_is_relative_to_each_finish_and_a_stale_timer_cannot_select_a_new_runtime() {
    for (sample, first_delay, second_delay) in [(0, 100, 200), (u64::MAX, 199, 399)] {
        let mut schedule = Schedule::new(Duration::from_secs(60));
        let wake = AdmissionWake::default();
        for (trigger, expected) in [(Regular, first_delay), (CatchUp, second_delay)] {
            advance(Duration::from_secs(2)).await;
            schedule
                .finish_at(
                    trigger,
                    [Update::Failed(lake(), FIRST)],
                    Instant::now(),
                    |_| sample,
                )
                .unwrap();
            let retry = take_after(&mut schedule, &wake, expected).await;
            assert_eq!(retry.trigger, CatchUp);
            assert!(retry.should_scan(&lake(), FIRST));
            assert!(retry.is_retry(&lake(), FIRST));
            assert!(!retry.should_scan(&lake(), SECOND));
        }
        // Even if the desired list is unavailable, a timer was consumed once.
        schedule.finish(CatchUp, []).unwrap();
        assert!(schedule.next(&wake).now_or_never().is_none());
        wake.request(lake());
        let admitted = schedule.next(&wake).await.unwrap();
        assert!(admitted.should_scan(&lake(), SECOND));
        assert!(!admitted.is_retry(&lake(), SECOND));
        schedule
            .finish(
                CatchUp,
                [
                    Update::Failed(lake(), SECOND),
                    Update::Retired(lake(), FIRST),
                ],
            )
            .unwrap();
        assert_eq!(
            schedule.retries().cloned().collect::<Vec<_>>(),
            [(lake(), SECOND)]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn independent_failures_beyond_five_seconds_merge_into_regular_and_reset_on_success() {
    let mut schedule = Schedule::new(Duration::from_secs(15));
    let wake = AdmissionWake::default();
    let other = Catalog::parse("other").unwrap();
    schedule
        .finish_at(
            Regular,
            [
                Update::Failed(lake(), FIRST),
                Update::Failed(other.clone(), SECOND),
            ],
            Instant::now(),
            |(name, _)| {
                if name == &other { u64::MAX } else { 0 }
            },
        )
        .unwrap();
    let first = take_after(&mut schedule, &wake, 100).await;
    assert_eq!(first.targets, BTreeSet::from([lake()]));
    schedule
        .finish_at(
            CatchUp,
            [Update::Failed(lake(), FIRST)],
            Instant::now(),
            |_| 0,
        )
        .unwrap();
    let second = take_after(&mut schedule, &wake, 99).await;
    assert_eq!(second.targets, BTreeSet::from([other.clone()]));
    schedule
        .finish(CatchUp, [Update::Succeeded(other, SECOND)])
        .unwrap();

    for delay in [101, 400, 800, 1600, 3200, 6400] {
        let retry = take_after(&mut schedule, &wake, delay).await;
        assert_eq!(retry.trigger, CatchUp);
        assert_eq!(retry.targets, BTreeSet::from([lake()]));
        schedule
            .finish_at(
                CatchUp,
                [Update::Failed(lake(), FIRST)],
                Instant::now(),
                |_| 0,
            )
            .unwrap();
    }
    // At 12.7s the next retry (12.8s) would cross the regular deadline.
    let regular = take_after(&mut schedule, &wake, 2300).await;
    assert_eq!(regular.trigger, Regular);
    schedule
        .finish(Regular, [Update::Failed(lake(), FIRST)])
        .unwrap();
    assert_eq!(
        take_after(&mut schedule, &wake, 15000).await.trigger,
        Regular
    );
    schedule
        .finish(Regular, [Update::Succeeded(lake(), FIRST)])
        .unwrap();
    assert_eq!(schedule.retries().count(), 0);
    wake.request(lake());
    let admitted = schedule.next(&wake).await.unwrap();
    schedule
        .finish_at(
            admitted.trigger,
            [Update::Failed(lake(), FIRST)],
            Instant::now(),
            |_| 0,
        )
        .unwrap();
    assert!(
        take_after(&mut schedule, &wake, 100)
            .await
            .is_retry(&lake(), FIRST)
    );
}

#[tokio::test(start_paused = true)]
async fn short_regular_interval_subsumes_retry_and_stop_closes_the_wait_and_publication() {
    let mut schedule = Schedule::new(Duration::from_millis(50));
    let wake = AdmissionWake::default();
    assert_eq!(wake.while_running(|| 1), Some(1));
    schedule
        .finish(Regular, [Update::Failed(lake(), FIRST)])
        .unwrap();
    assert_eq!(take_after(&mut schedule, &wake, 50).await.trigger, Regular);
    schedule.finish(Regular, []).unwrap();
    let wait = schedule.next(&wake);
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    wake.stop();
    wake.catalog_admitted(&lake());
    assert!(wait.now_or_never().unwrap().is_none());
    assert!(wake.stop_view().is_stopped());
    assert_eq!(
        wake.while_running::<()>(|| panic!("published after stop")),
        None
    );
}

#[tokio::test(start_paused = true)]
async fn a_readmission_coalesces_with_a_due_retry_and_an_unresolved_binding_does_not_spin() {
    let mut schedule = Schedule::new(Duration::from_secs(60));
    let wake = AdmissionWake::default();
    schedule
        .finish_at(
            Regular,
            [Update::Failed(lake(), FIRST)],
            Instant::now(),
            |_| 0,
        )
        .unwrap();
    advance(Duration::from_millis(100)).await;
    wake.catalog_admitted(&lake());
    wake.request(lake());
    let batch = schedule.next(&wake).await.unwrap();
    assert_eq!(batch.trigger, CatchUp);
    assert_eq!(batch.targets, BTreeSet::from([lake()]));
    assert!(batch.should_scan(&lake(), SECOND));
    assert!(!batch.is_retry(&lake(), FIRST));
    // No resolution means no authority to forget or reschedule the old failure.
    schedule.finish(CatchUp, []).unwrap();
    assert!(schedule.next(&wake).now_or_never().is_none());
    assert_eq!(schedule.retries().count(), 1);
    wake.catalog_admitted(&lake());
    let next = schedule.next(&wake).await.unwrap();
    assert!(next.should_scan(&lake(), SECOND));
    schedule
        .finish(next.trigger, [Update::Retired(lake(), FIRST)])
        .unwrap();
    assert_eq!(schedule.retries().count(), 0);
    assert!(schedule.next(&wake).now_or_never().is_none());
}
