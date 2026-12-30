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

use super::*;
use novarocks_memory::observe::{AllocatorUnavailable, JemallocStats};
use novarocks_worker::{ProcessMemoryOutcome, ProcessMemorySubmission};
use std::{sync::mpsc, time::SystemTime};

fn reading(active: u64, resident: u64) -> AllocatorSample {
    AllocatorSample {
        sampled_at: SystemTime::now(),
        stats: Ok(JemallocStats {
            epoch: 1,
            allocated_bytes: Ok(100),
            active_bytes: Ok(active),
            resident_bytes: Ok(resident),
        }),
    }
}

fn controller() -> Controller {
    let layout = WorkerMemoryLayout::new(1000, Some(100), Some(800)).unwrap();
    let manager = LocalMemoryManager::from_worker_layout(layout).unwrap();
    Controller {
        disk: None,
        layout,
        pool: manager.pool_handle().unwrap(),
        history: History {
            previous_target: 900,
            last_submission: None,
        },
    }
}

fn signals() -> Stop {
    Stop {
        role: role_stop_channel().1,
        local: role_stop_channel().1,
    }
}

#[test]
fn pressure_releases_the_disk_index_before_purge_and_resumes_on_a_valid_low_sample() {
    use novarocks_fs::file_system_cache::disk::{DiskConfig, DiskDirectory, DiskStore};

    let root = tempfile::tempdir().unwrap();
    let disk = DiskStore::open_observed(
        DiskConfig {
            directories: vec![DiskDirectory {
                path: root.path().to_owned(),
                capacity: 1 << 20,
            }],
            page_size: 64 * 1024,
            ttl: Duration::from_secs(3600),
        },
        Default::default(),
        |work| work(),
    )
    .unwrap();
    disk.recover().unwrap();
    assert!(disk.snapshot()[0].ready);
    let mut controller = controller();
    controller.disk = Some(disk.clone());
    let mut unavailable = reading(300, 700);
    unavailable.stats.as_mut().unwrap().resident_bytes = Err("resident".into());
    let mut samples = [
        reading(300, 900),
        reading(300, 810),
        unavailable,
        reading(300, 899),
    ]
    .into_iter();
    let stop = signals();
    for expected in [false, false, true] {
        controller
            .tick(
                &stop,
                Instant::now,
                || samples.next().unwrap(),
                || {
                    assert!(!disk.snapshot()[0].ready);
                    Ok(())
                },
                |_, _| panic!("no protection expected"),
            )
            .unwrap();
        assert_eq!(disk.snapshot()[0].ready, expected);
    }
    assert!(samples.next().is_none());
}

#[test]
fn correction_and_missing_components_use_only_the_selected_epoch() {
    let mut controller = controller();
    let stop = signals();
    let run = |controller: &mut Controller, before, after| {
        let mut samples = [Some(before), after].into_iter().flatten();
        let (result, _, _) = controller
            .tick(
                &stop,
                Instant::now,
                || samples.next().unwrap(),
                || Ok(()),
                |_, _| panic!("no process protection"),
            )
            .unwrap();
        assert!(samples.next().is_none());
        result
    };
    let direct = run(&mut controller, reading(300, 899), None);
    assert_eq!(direct.effective_capacity_bytes, 700);
    let mut missing = reading(200, 901);
    missing.stats.as_mut().unwrap().resident_bytes = Err("resident".into());
    assert_eq!(
        run(&mut controller, reading(600, 900), Some(missing)).target_bytes,
        Some(800)
    );
    assert_eq!(controller.pool.capacity_bytes(), 700);
    let failed = AllocatorSample {
        sampled_at: SystemTime::now(),
        stats: Err(AllocatorUnavailable::JemallocRefreshFailed(
            "injected".into(),
        )),
    };
    let result = run(&mut controller, reading(300, 999), Some(failed));
    assert!(result.target_bytes.is_none());
    for expected in [700, 900] {
        assert_eq!(
            run(&mut controller, reading(100, 700), None).effective_capacity_bytes,
            expected
        );
        assert_eq!(controller.pool.capacity_bytes(), expected);
    }
}

#[test]
fn a_lost_handoff_counts_but_a_stale_selection_does_not_reset_spacing() {
    let mut controller = controller();
    let stop = signals();
    let origin = Instant::now();
    for (ms, resident, submit, eligible) in [
        (0, 1000, true, true),
        (499, 1100, false, false),
        (500, 1030, false, true),
        (501, 1100, true, true),
        (700, 800, false, false),
        (1001, 1000, true, true),
    ] {
        let now = origin + Duration::from_millis(ms);
        let mut post = false;
        let (_, _, receipt) = controller
            .tick(
                &stop,
                || now,
                || {
                    let value = if post { resident } else { 1100 };
                    post = true;
                    let mut sample = reading(700, value);
                    sample.stats.as_mut().unwrap().active_bytes = Err("active".into());
                    sample
                },
                || Ok(()),
                |limit, actual| {
                    assert_eq!((limit, actual), (1000, resident));
                    ProcessMemoryProtection {
                        candidates: Vec::new(),
                        selected: None,
                        outcome: if submit {
                            ProcessMemoryOutcome::Submitted
                        } else {
                            ProcessMemoryOutcome::Stale
                        },
                        submission: submit.then_some(ProcessMemorySubmission {
                            at: now,
                            transferred: false,
                            discarded: true,
                            error: true,
                        }),
                    }
                },
            )
            .unwrap();
        assert_eq!(receipt.is_some(), eligible);
        assert_eq!(controller.pool.capacity_bytes(), 900);
        if submit {
            assert_eq!(controller.history.last_submission, Some(now));
        }
    }
}

#[tokio::test]
async fn a_blocking_purge_cannot_renew_the_drain_deadline_or_start_more_work() {
    use novarocks_execution::runtime::termination::Termination;
    use novarocks_node_management::role_stop::FinalStop;
    for release_early in [true, false] {
        let (request, role) = role_stop_channel();
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let mut entered = Some(entered);
        let (release, resume) = mpsc::channel();
        let (exited, receipt) = mpsc::channel();
        let mut control = controller();
        let pool = control.pool.clone();
        let mut supervisor = Supervisor::start(&role, move |stop| {
            let mut samples = 0;
            let result = control.tick(
                stop,
                Instant::now,
                || {
                    samples += 1;
                    reading(800, 1000)
                },
                || {
                    entered.take().unwrap().send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(15)).unwrap();
                    Ok(())
                },
                |_, _| panic!("submission after stop"),
            );
            assert!(result.is_none());
            exited.send(samples).unwrap();
        });
        entered_rx.await.unwrap();
        request.request();
        let start = role.requested_at().unwrap();
        supervisor.stop();
        let termination = Termination::worker(Duration::from_secs(60));
        let report = |deadline| {
            role.begin_final(FinalStop {
                deadline,
                failure: false,
            })
        };
        let window = if release_early {
            Duration::from_secs(10)
        } else {
            Duration::from_millis(50)
        };
        let first = report(start + termination.timeout() + window);
        let deadline = report(Instant::now() + window);
        assert!(deadline < first);
        assert!(!supervisor.exited());
        assert!(receipt.try_recv().is_err());
        if release_early {
            release.send(()).unwrap();
            supervisor.finish_before(deadline).await.unwrap().unwrap();
        } else {
            assert!(supervisor.finish_before(deadline).await.is_none());
            assert!(!supervisor.exited());
            assert!(receipt.try_recv().is_err());
            release.send(()).unwrap();
            // Only the test owns cleanup after the original deadline.
            supervisor.task.await.unwrap().unwrap();
        }
        assert_eq!(receipt.try_recv().unwrap(), 1);
        assert_eq!(pool.capacity_bytes(), 900);
        assert_eq!(role.final_deadline(), Some(deadline));
    }
}

#[tokio::test]
async fn pressure_task_panic_is_a_supervised_failure() {
    let (_, role) = role_stop_channel();
    let mut supervisor = Supervisor::start(&role, |_| panic!("injected pressure failure"));
    let failure = supervisor
        .finish_before(Instant::now() + Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("join Worker memory pressure sampling")
    );
}

#[test]
fn stalled_cycle_skips_all_missed_sampling_points() {
    for (elapsed, wait) in [
        (0, 100),
        (1, 99),
        (99, 1),
        (100, 100),
        (389, 11),
        (12345, 55),
    ] {
        assert_eq!(
            next_delay(Duration::from_millis(elapsed)),
            Duration::from_millis(wait)
        );
    }
}

#[test]
fn slow_exit_does_not_reduce_the_new_resident_sample() {
    const GIB: u64 = 1 << 30;
    let start = Instant::now();
    let stop = signals();
    let layout = WorkerMemoryLayout::new(16 * GIB, Some(6 * GIB), Some(8 * GIB)).unwrap();
    let memory = LocalMemoryManager::from_worker_layout(layout).unwrap();
    for high in [16 * GIB, 17 * GIB, 18 * GIB] {
        let mut controller = Controller {
            disk: None,
            layout,
            pool: memory.pool_handle().unwrap(),
            history: History {
                previous_target: 10 * GIB,
                last_submission: None,
            },
        };
        let mut sent = Vec::new();
        for (ms, resident) in [
            (0, 17 * GIB),
            (499, high),
            (500, high),
            (700, high - 7 * GIB / 2),
            (1000, 14 * GIB),
        ] {
            let now = start + Duration::from_millis(ms);
            let (decision, _, _) = controller
                .tick(
                    &stop,
                    || now,
                    || reading(14 * GIB, resident),
                    || Ok(()),
                    |p, j| {
                        assert_eq!(p, 16 * GIB);
                        sent.push((ms, j));
                        ProcessMemoryProtection {
                            candidates: Vec::new(),
                            selected: None,
                            outcome: ProcessMemoryOutcome::Submitted,
                            submission: Some(ProcessMemorySubmission {
                                at: now,
                                transferred: true,
                                discarded: false,
                                error: false,
                            }),
                        }
                    },
                )
                .unwrap();
            assert_eq!(
                decision.protection_resident_bytes,
                matches!(ms, 0 | 500).then_some(resident)
            );
        }
        assert_eq!(sent, [(0, 17 * GIB), (500, high)]);
    }
}

/// Drive the actual host, notification pump and final role reports while
/// reclamation holds a blocking thread. Only the test shortens the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_drain_and_deadline_do_not_wait_for_reclamation() {
    use super::super::test_support::{PreparedWorker, WorkerComposition};
    use super::super::{GracefulShutdown, supervise};
    let composition = WorkerComposition::new();
    for mode in ["normal", "readiness_failure", "expired"] {
        let PreparedWorker {
            host,
            scan,
            pool,
            request,
            shutdown,
            mut reports,
            directory: _directory,
            ..
        } = composition.prepare(|_| {}).await;
        #[cfg(not(novarocks_dev_controls))]
        drop(pool);
        let graceful = GracefulShutdown {
            request: request.clone(),
            grace_period: Duration::ZERO,
        };
        #[cfg(novarocks_dev_controls)]
        let wait = host.memory_notification_for_test().unwrap();
        let activity = host.local_activity();
        let timeout = activity.termination().timeout();
        let (held, started) = tokio::sync::oneshot::channel();
        let mut held = Some(held);
        let (release, barrier) = mpsc::channel();
        let (exited, mut physical) = tokio::sync::oneshot::channel();
        let mut exited = Some(exited);
        let mut control = controller();
        let pressure = Supervisor::start(&shutdown, move |stop| {
            let mut count = 0;
            let outcome = control.tick(
                stop,
                Instant::now,
                || {
                    count += 1;
                    reading(800, 1000)
                },
                || {
                    held.take().unwrap().send(()).unwrap();
                    barrier.recv_timeout(Duration::from_secs(30)).unwrap();
                    Ok(())
                },
                |_, _| panic!("new submission during shutdown"),
            );
            assert!(outcome.is_none());
            exited.take().unwrap().send(count).unwrap();
        });
        started.await.unwrap();
        if mode == "readiness_failure" {
            assert!(host.publish_ready());
        }
        let window = if mode == "expired" {
            Duration::from_secs(2)
        } else {
            Duration::from_secs(10)
        };
        let execution = supervise(
            host,
            pressure,
            scan.services(),
            &shutdown,
            &graceful,
            window,
        );
        tokio::pin!(execution);
        let verify = async {
            if mode != "readiness_failure" {
                tokio::task::yield_now().await;
                #[cfg(novarocks_dev_controls)]
                {
                    let capacity = pool.capacity_bytes();
                    pool.publish_capacity_bytes(0);
                    let notified = wait.notification();
                    pool.publish_capacity_bytes(capacity);
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while !notified.is_ready() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("the original pump ran during reclamation");
                }
                request.request();
            }
            let first = reports.recv().await.unwrap();
            let tightened = reports.recv().await.unwrap();

            assert_eq!(first.failure, mode == "readiness_failure");
            if let Some(at) = shutdown.requested_at() {
                assert_eq!(first.deadline, at + timeout + window);
            }
            assert!(tightened.deadline < first.deadline);
            assert!(!activity.has_active_local_work());
            assert!(physical.try_recv().is_err());
            if mode == "expired" {
                tokio::time::sleep_until(tightened.deadline.into()).await;
            }
            assert_eq!(shutdown.final_deadline(), Some(tightened.deadline));
            release.send(()).unwrap();
        };
        tokio::select! {
            biased;
            _=verify=>{},
            premature=&mut execution=>panic!("premature role result: {premature:?}"),
        }
        assert_eq!(physical.await.unwrap(), 1);
        if mode == "expired" {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut execution)
                    .await
                    .is_err()
            );
        } else {
            let exit = execution.await;
            if mode == "readiness_failure" {
                assert!(
                    exit.unwrap_err()
                        .to_string()
                        .contains("publication was already decided")
                );
            } else {
                exit.unwrap();
            }
        }
        scan.shutdown().await.unwrap();
    }
}

#[cfg(novarocks_dev_controls)]
mod restricted_root;
