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
use crate::query_control::{ClientQueryDescription, VisibleQuery};
use crate::session_control::QueryViewLookup;
use novarocks_statement_context::statement_usage::UsageSums;

pub(super) fn find(
    fixture: &Fixture,
    registration: &ClientQueryRegistration,
    at: u64,
) -> VisibleQuery {
    let found = fixture
        .service
        .authorize_query_view(
            &unrestricted("root"),
            registration.id().as_str(),
            fixture.at(at),
        )
        .now_or_never()
        .unwrap()
        .unwrap();
    let QueryViewLookup::Visible(target) = found else {
        panic!("the owner sees the registered query")
    };
    target
}

fn describe(
    fixture: &Fixture,
    registration: &ClientQueryRegistration,
    at: u64,
) -> ClientQueryDescription {
    fixture
        .service
        .describe_query(&find(fixture, registration, at), fixture.at(at))
        .unwrap()
}

fn report(rows: i128, awaited: i128) -> UsageSums {
    UsageSums {
        scanned_rows: rows,
        processed_rows: rows,
        awaited_tasks: awaited,
        ..Default::default()
    }
}

#[test]
fn a_late_report_reaches_the_page_and_neither_the_home_page_nor_the_conclusion() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let owner = fixture.begin(session.token()).unwrap();
    let usage = owner.decision().usage_writer();
    usage.apply(&report(100, 1), true);
    let running = describe(&fixture, &registration, 2);
    assert_eq!(running.observation.usage.query.scanned_rows, 100);
    assert!(!running.finalized);

    fixture
        .service
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(3),
        )
        .unwrap();
    // History needs neither the permit nor the decision to read on.
    drop((owner, session));
    let pending = describe(&fixture, &registration, 9);
    assert_eq!(pending.observation.state, ClientQueryState::Finished);
    assert_eq!(pending.observation.usage.query.scanned_rows, 100);
    assert_eq!(pending.elapsed, Duration::from_millis(3));
    assert!(!pending.finalized);

    usage.apply(&report(20, -1), false);
    let last = describe(&fixture, &registration, 9);
    assert_eq!(last.observation.usage.query.scanned_rows, 120);
    assert!(last.finalized);
    usage.apply(&report(7, 0), false);
    let again = describe(&fixture, &registration, 10);
    assert_eq!(again.observation.usage, last.observation.usage);
    let summary = fixture.service.client_query_summary().unwrap();
    assert_eq!(summary.work.processed_rows, 100);
    let native = fixture.observe(&registration, 10);
    assert_eq!(native.usage.query.scanned_rows, 100);
}

#[test]
fn a_failure_waits_for_its_public_text_and_not_after_it_was_discarded() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig::default()));
    // It failed before the first GET, so it has no usage at all.
    let registration = fixture.post(None);
    let settle = |registration: &ClientQueryRegistration| {
        fixture
            .service
            .settle_client_query(registration, user_canceled(), fixture.at(2))
            .unwrap();
    };
    settle(&registration);
    let waiting = describe(&fixture, &registration, 3);
    assert!(waiting.failure_message.is_none() && !waiting.finalized);
    assert_eq!(waiting.observation.error, Some(USER_CANCELED));
    registration.retain_public_failure(USER_CANCELED, "Query was canceled");
    let known = describe(&fixture, &registration, 3);
    assert_eq!(
        known.failure_message.as_ref().unwrap().as_str(),
        "Query was canceled"
    );
    assert!(known.finalized);
}

#[test]
fn leaving_history_releases_the_reading_without_waiting_for_it() {
    let fixture = Fixture::new(Some(ClientQueryHistoryConfig {
        max_history: 0,
        min_expire_age: Duration::from_millis(10),
        ..Default::default()
    }));
    let registration = fixture.post(None);
    let session = fixture.session(&registration);
    let owner = fixture.begin(session.token()).unwrap();
    owner.decision().usage_writer().apply(&report(1, 1), true);
    fixture
        .service
        .settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            fixture.at(2),
        )
        .unwrap();
    let target = find(&fixture, &registration, 3);
    assert!(
        !fixture
            .service
            .describe_query(&target, fixture.at(3))
            .unwrap()
            .finalized
    );
    let status = fixture
        .service
        .evict_client_query_history(fixture.at(20).monotonic);
    assert_eq!((status.rows, status.facts_bytes), (0, 0));
    assert!(
        fixture
            .service
            .describe_query(&target, fixture.at(20))
            .is_none()
    );
}
