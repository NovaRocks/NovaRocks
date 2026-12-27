// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use novarocks_query_results::*;

#[test]
fn preparation_and_computation_share_bytes_but_only_computation_holds_a_window() {
    let service = QueryResults::default();
    let statement = service.statement();
    let observation = statement.observation();
    let prepared = statement.preparation();
    let receipt = prepared.track_payload_bytes(8).unwrap();
    assert_eq!(service.snapshot().held_positions, [0; 4]);
    assert_eq!(observation.snapshot().current_bytes, [0, 0, 8, 0, 0]);
    let window = statement.internal();
    let alias = window.retain_alias();
    assert!(receipt.belongs_to(&alias));
    assert!(!alias.belongs_to(&service.statement()));
    let more = alias.track_payload_bytes(3).unwrap();
    assert_eq!(prepared.retained_payload_bytes(), 11);
    drop((window, alias));
    assert_eq!(service.snapshot().held_positions, [0, 0, 1, 0]);
    drop(more);
    assert_eq!(service.snapshot().held_positions, [0; 4]);
    drop(receipt);
    assert_eq!(observation.snapshot().peak_retained_bytes, 11);
    assert_eq!(service.snapshot().retained_bytes, 0);
}

#[test]
fn adoption_moves_the_original_count_and_replay_outlives_delivery() {
    let service = QueryResults::default();
    let statement = service.statement();
    for class in [ResultWindowClass::Local, ResultWindowClass::Client] {
        let count = statement.admission_count(class).unwrap();
        assert!(service.statement().adopt(class, count.acquire()).is_err());
        assert_eq!(count.get(), 0);
        let position = count.acquire();
        assert_eq!(count.get(), 1);
        let window = statement.adopt(class, position).unwrap();
        assert_eq!(count.get(), 1);
        let replay = window.retain_alias().replay_usage();
        let body = replay.track(12).unwrap();
        let page = replay.page(8);
        let response = page.response();
        drop(window);
        assert_eq!(count.get(), 0);
        assert_eq!(service.snapshot().current_bytes, [12, 0, 0, 8, 8]);
        drop((body, page, response));
        assert_eq!(service.snapshot().current_bytes, [0; 5]);
    }
}

#[test]
fn closing_keeps_cut_and_failed_growth_does_not_change_existing_backing() {
    let service = QueryResults::default();
    let statement = service.statement();
    let cut = ResultClosingCut::OriginatingFailure;
    let closing = statement.closing(cut);
    assert_eq!(closing.closing_cut(), Some(cut));
    let mut receipt = closing.retain_alias().track_snapshot_bytes(1).unwrap();
    assert_eq!(
        receipt.try_grow(u64::MAX),
        Err(ResultError::ArithmeticOverflow)
    );
    assert_eq!(receipt.release_destroyed(2), Err(ResultError::Conflict));
    assert_eq!(service.snapshot().current_bytes, [0, 1, 0, 0, 0]);
    drop(closing);
    assert_eq!(service.snapshot().held_positions, [0, 0, 0, 1]);
    drop(receipt);
    assert_eq!(service.snapshot().held_positions, [0; 4]);
}
