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

//! The exact launch and phase must match before the one-shot claim is consumed.

use super::*;
use crate::mv::test_controls::tests::TestSession;
use novarocks_dev_controls::session::SessionRole;

#[tokio::test]
async fn unrelated_catalog_and_round_cannot_claim_a_barrier_or_release_it_twice() {
    let dir = tempfile::tempdir().unwrap();
    let session = TestSession::new(
        vec![
            json!({"action":"index-install","catalog":"ice","token":"late","directory":dir.path()}),
            json!({"action":"index-merge","round":2,"token":"second","directory":dir.path()}),
        ],
        SessionRole::Coordinator,
        10000,
    );
    let controls = session.controls().unwrap().index.unwrap();
    controls
        .wait(Stage::Install(catalog("other".into()).unwrap()), None)
        .await
        .unwrap();
    controls.start();
    controls.merge().await.unwrap();
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    controls.start();
    let mut merge = Box::pin(controls.merge());
    assert!(futures::poll!(&mut merge).is_pending());
    assert!(dir.path().join("second.hit").exists());
    std::fs::write(dir.path().join("second.release"), "second").unwrap();
    merge.await.unwrap();
    assert!(controls.merge().await.is_err());
    let mut install = Box::pin(controls.wait(Stage::Install(catalog("ice".into()).unwrap()), None));
    assert!(futures::poll!(&mut install).is_pending());
    std::fs::write(dir.path().join("late.release"), "another").unwrap();
    assert!(install.await.is_err());
}

#[tokio::test]
async fn closing_session_wakes_first_scan_without_authorizing_progress() {
    let dir = tempfile::tempdir().unwrap();
    let grant = json!({"action":"index-first","token":"cold","directory":dir.path()});
    let mut session = TestSession::new(vec![grant.clone()], SessionRole::Coordinator, 10000);
    let controls = session.controls().unwrap().index.unwrap();
    let mut hold = Box::pin(controls.wait(Stage::First, None));
    assert!(futures::poll!(&mut hold).is_pending());
    session.close();
    assert!(hold.await.is_err());
    assert!(
        TestSession::new(vec![grant.clone()], SessionRole::Worker, 10000)
            .controls()
            .is_err()
    );
    assert!(
        TestSession::new(vec![grant.clone(), grant], SessionRole::Coordinator, 10000)
            .controls()
            .is_err()
    );
}
