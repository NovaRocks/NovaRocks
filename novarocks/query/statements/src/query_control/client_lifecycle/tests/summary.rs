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

//! The hand-over between active statements and the process totals.

use super::*;
use crate::session_control::{GovernedQueryStatementOwner, QuerySessionLease};
use novarocks_statement_context::statement_usage::{StatementUsageWriter, UsageSums};

struct Query {
    registration: ClientQueryRegistration,
    statement: GovernedQueryStatementOwner,
    _session: QuerySessionLease,
}

impl Query {
    fn new(fixture: &Fixture) -> Self {
        let registration = fixture.post(None);
        let session = fixture.session(&registration);
        let statement = fixture.begin(session.token()).unwrap();
        Self {
            registration,
            statement,
            _session: session,
        }
    }

    fn usage(&self) -> StatementUsageWriter {
        self.statement.decision().usage_writer()
    }

    fn settle(&self, fixture: &Fixture, conclusion: ClientQueryConclusion, at: u64) {
        fixture
            .service
            .settle_client_query(&self.registration, conclusion, fixture.at(at))
            .unwrap();
    }
}

fn read(fixture: &Fixture) -> ClientQuerySummary {
    fixture.service.client_query_summary().unwrap()
}

fn work(rows: i128, input: i128, network: i128, cpu: i128) -> UsageSums {
    UsageSums {
        processed_rows: rows,
        physical_input_bytes: input,
        network_input_bytes: network,
        cpu_time_nanos: cpu,
        ..Default::default()
    }
}

/// The scan reads 100 MiB and a million rows, and the exchange receives 10 MiB
/// and a hundred thousand rows. The last 5 MiB arrive after settlement.
#[test]
fn a_settled_statement_moves_its_reported_work_once_and_late_reports_stay_out() {
    const MIB: i128 = 1 << 20;
    for conclusion in [
        ClientQueryConclusion::Finished,
        ClientQueryConclusion::Failed(ABANDONED_QUERY),
        user_canceled(),
    ] {
        for max_history in [None, Some(0), Some(10)] {
            let fixture = Fixture::new(max_history.map(|max_history| ClientQueryHistoryConfig {
                max_history,
                min_expire_age: Duration::from_millis(10),
                ..Default::default()
            }));
            assert_eq!(read(&fixture), ClientQuerySummary::default());
            let query = Query::new(&fixture);
            let usage = query.usage();
            let mut report = work(1_000_000, 100 * MIB, 0, 1_500_000_000);
            report.user_memory_bytes = 64 * MIB;
            report.runnable_drivers = 3;
            report.unfinished_tasks = 1;
            usage.apply(&report, true);
            usage.apply(&work(100_000, 0, 10 * MIB, 0), true);
            let active = read(&fixture);
            assert_eq!((active.running, active.blocked, active.queued), (1, 0, 0));
            assert_eq!(active.runnable_drivers, 3);
            assert_eq!(active.user_memory_bytes, 64 << 20);
            let expected = ClientQueryWork {
                cpu_time_nanos: 1_500_000_000,
                physical_input_bytes: 100 << 20,
                network_input_bytes: 10 << 20,
                processed_rows: 1_100_000,
            };
            assert_eq!(active.work, expected);

            query.settle(&fixture, conclusion.clone(), 2);
            let settled = ClientQuerySummary {
                work: expected,
                ..Default::default()
            };
            assert_eq!(read(&fixture), settled);
            query.settle(&fixture, ClientQueryConclusion::Finished, 3);
            usage.apply(&work(50, 5 * MIB, 0, 7), false);
            assert_eq!(read(&fixture), settled);
            // Quotas still charge the late work to its original statement.
            let quota = query.statement.decision().usage_reader().read();
            assert_eq!(quota.physical_input_bytes, 105 << 20);
            if max_history == Some(10) {
                let row = fixture.observe(&query.registration, 5);
                assert_eq!(row.usage.work.physical_input_bytes, 100 << 20);
                assert_eq!(row.usage.work.processed_rows, 1_100_000);
            }
            fixture
                .service
                .evict_client_query_history(fixture.at(50).monotonic);
            assert_eq!(read(&fixture), settled);
        }
    }
}

#[test]
fn each_unsettled_state_enters_at_most_one_of_the_three_counts() {
    let fixture = Fixture::with_workload(
        None,
        AdmissionConfig {
            query_concurrency_limit: 10,
            waiting_limit: 10,
        },
    );
    let counts = || {
        let summary = read(&fixture);
        (summary.running, summary.blocked, summary.queued)
    };
    let withdrawn = fixture.post(None);
    assert_eq!(counts(), (0, 0, 1));
    assert!(fixture.service.withdraw_client_query(&withdrawn));
    assert_eq!(read(&fixture), ClientQuerySummary::default());

    let query = Query::new(&fixture);
    let usage = query.usage();
    let progress = &query.statement.decision().progress;
    assert_eq!(counts(), (0, 0, 0), "waiting for resources");
    progress.enter_planning(fixture.at(2));
    assert_eq!(counts(), (0, 0, 0), "planning");
    progress.leave_planning(fixture.at(3));
    progress.start_scheduling();
    let blocked = UsageSums {
        blocked_drivers: 4,
        unfinished_tasks: 1,
        fully_blocked_tasks: 1,
        user_memory_bytes: 96,
        ..Default::default()
    };
    usage.apply(&blocked, false);
    assert_eq!(counts(), (0, 0, 0), "starting");
    usage.apply(&Default::default(), true);
    assert_eq!(counts(), (0, 1, 0));
    assert_eq!(read(&fixture).user_memory_bytes, 96, "blocked keeps memory");
    let peer = UsageSums {
        runnable_drivers: 1,
        unfinished_tasks: 1,
        ..Default::default()
    };
    usage.apply(&peer, true);
    assert_eq!(counts(), (1, 0, 0), "another Task can run");
    let mut finished = UsageSums::default();
    finished.replace(&peer, &UsageSums::default());
    usage.apply(&finished, true);
    assert_eq!(counts(), (0, 1, 0));
    let mut finished = UsageSums::default();
    finished.replace(&blocked, &UsageSums::default());
    usage.apply(&finished, true);
    assert_eq!(counts(), (1, 0, 0), "no unfinished Task is no block");
    assert_eq!(read(&fixture).user_memory_bytes, 0);

    // A command has no Task and still runs.
    let command = Query::new(&fixture);
    command.statement.decision().begin_execution();
    assert_eq!(counts(), (2, 0, 0));
    command.settle(&fixture, user_canceled(), 9);
    query.settle(&fixture, ClientQueryConclusion::Finished, 9);
    assert_eq!(read(&fixture), ClientQuerySummary::default());
}

/// A hundred statements use 0.6 seconds each. They always add up to a minute,
/// however many have settled, and one statement is never on both sides.
#[test]
fn readers_see_every_statement_on_exactly_one_side() {
    const EACH: i128 = 600_000_000;
    let fixture = Fixture::with_workload(
        Some(ClientQueryHistoryConfig {
            max_history: 5,
            min_expire_age: Duration::ZERO,
            ..Default::default()
        }),
        AdmissionConfig {
            query_concurrency_limit: 100,
            waiting_limit: 1,
        },
    );
    let queries: Vec<_> = (0..100).map(|_| Query::new(&fixture)).collect();
    for query in &queries {
        query.usage().apply(&work(1, 0, 0, EACH), true);
    }
    let settling = std::sync::atomic::AtomicBool::new(true);
    let start = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                start.wait();
                while settling.load(Ordering::Acquire) {
                    let summary = read(&fixture);
                    assert_eq!(summary.work.cpu_time_nanos, 60_000_000_000);
                    assert_eq!(summary.work.processed_rows, 100);
                }
            });
        }
        start.wait();
        for query in &queries {
            query.settle(&fixture, ClientQueryConclusion::Finished, 2);
        }
        settling.store(false, Ordering::Release);
    });
    let summary = read(&fixture);
    assert_eq!(summary.running, 0);
    assert_eq!(summary.work.cpu_time_nanos, 60_000_000_000);
}

/// A statement can carry more than a 64-bit sum of all statements would.
#[test]
fn totals_do_not_saturate_across_statements() {
    let fixture = Fixture::new(None);
    let full = i128::from(u64::MAX);
    for settle in [true, true, false] {
        let query = Query::new(&fixture);
        query.usage().apply(&work(full, 0, 0, 0), true);
        if settle {
            query.settle(&fixture, ClientQueryConclusion::Finished, 2);
        } else {
            let summary = read(&fixture);
            assert_eq!(summary.work.processed_rows, 3 * u128::from(u64::MAX));
        }
    }
}
