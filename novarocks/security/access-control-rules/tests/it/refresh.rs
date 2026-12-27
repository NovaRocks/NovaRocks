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
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::advance};

struct Reader {
    role: &'static str,
    calls: AtomicUsize,
    permits: Semaphore,
    bytes: Mutex<Result<Vec<u8>, String>>,
}

impl Reader {
    fn new(role: &'static str) -> Arc<Self> {
        Arc::new(Self {
            role,
            calls: AtomicUsize::new(0),
            permits: Semaphore::new(1),
            bytes: Mutex::new(Ok(b"{}".to_vec())),
        })
    }

    fn publish(&self, bytes: &str) {
        *self.bytes.lock().unwrap() = Ok(bytes.into());
        self.permits.add_permits(1);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl RuleReader for Reader {
    fn role(&self) -> &'static str {
        self.role
    }
    async fn read(&self, source: &RuleSource) -> Result<Vec<u8>, String> {
        assert!(
            matches!(source,RuleSource::Http(url) if url.as_str()=="https://rules.invalid/access")
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.permits.acquire().await.unwrap().forget();
        self.bytes.lock().unwrap().clone()
    }
}

fn remote(refresh: Option<&str>) -> FileConfig {
    FileConfig::new("https://rules.invalid/access", None, refresh).unwrap()
}

#[tokio::test(start_paused = true)]
async fn concurrent_expiry_is_one_read_and_does_not_block_another_role() {
    let fe = Reader::new("coordinator");
    let be = Reader::new("worker");
    let config = SystemPolicy::File(remote(Some("10ms")));
    let policy = config.load(fe.clone()).await.unwrap();
    let worker = SystemPolicy::File(remote(None))
        .load(be.clone())
        .await
        .unwrap();
    let user = alice();
    let execute = SystemAction::ExecuteQuery("q".into());
    advance(Duration::from_millis(9)).await;
    policy.check_system(&user, &execute).await.unwrap();
    assert_eq!(fe.calls(), 1);
    advance(Duration::from_millis(1)).await;
    let mut check = policy.check_system(&user, &execute);
    let mut filter =
        policy.filter_view_query_owned_by(&user, Names::from(["bob".into(), "carl".into()]));
    assert!(futures::poll!(&mut check).is_pending());
    assert!(futures::poll!(&mut filter).is_pending());
    assert_eq!(fe.calls(), 2);
    worker.check_system(&user, &execute).await.unwrap();
    assert_eq!(be.calls(), 1);
    fe.publish(r#"{"queries":[{"queryOwner":"bob","allow":["view"]}]}"#);
    assert!(matches!(check.await, Err(AccessError::Denied(_))));
    assert_eq!(filter.await.unwrap(), Names::from(["bob".into()]));
    assert_eq!(fe.calls(), 2);
    advance(Duration::from_millis(10)).await;
    fe.publish("{}");
    policy.check_system(&user, &execute).await.unwrap();
    assert_eq!(fe.calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn source_errors_are_shared_and_never_grant_or_hide_results() {
    let reader = Reader::new("coordinator");
    let policy = ConnectorPolicy::File(remote(Some("1ms")))
        .load(reader.clone())
        .await
        .unwrap();
    let user = alice();
    advance(Duration::from_millis(1)).await;
    let mut check = policy.check_catalog(&user, "lake", &CatalogAction::ShowSchemas);
    let mut filter = policy.filter_schemas(&user, "lake", Names::from(["sales".into()]));
    assert!(futures::poll!(&mut filter).is_pending());
    assert!(futures::poll!(&mut check).is_pending());
    let table = TableName::new("sales", "orders");
    let names = Names::from(["id".into()]);
    let mut rows = policy.get_row_filters(&user, "lake", &table);
    let mut masks = policy.get_column_masks(&user, "lake", &table, &names);
    assert!(futures::poll!(&mut rows).is_pending());
    assert!(futures::poll!(&mut masks).is_pending());
    *reader.bytes.lock().unwrap() = Err("HTTP request timed out".into());
    reader.permits.add_permits(1);
    let expected = AccessError::SourceUnavailable("HTTP request timed out".into());
    assert_eq!(filter.await, Err(expected.clone()));
    assert_eq!(rows.await, Err(expected.clone()));
    assert_eq!(masks.await, Err(ColumnMaskError::Access(expected.clone())));
    assert_eq!(check.await, Err(expected));
    assert_eq!(reader.calls(), 2);
    reader.publish(r#"{"schemas":[],"tables":[{"privileges":["bogus"]}]}"#);
    assert!(matches!(
        policy
            .check_catalog(&user, "lake", &CatalogAction::ShowSchemas)
            .await,
        Err(AccessError::SourceUnavailable(_))
    ));
    reader.publish(r#"{"schemas":[],"tables":[]}"#);
    assert!(
        policy
            .filter_schemas(&user, "lake", Names::from(["sales".into()]))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(reader.calls(), 4);
}

#[tokio::test(start_paused = true)]
async fn cancelling_all_waiters_allows_the_next_caller_to_retry() {
    let reader = Reader::new("worker");
    let policy = SystemPolicy::File(remote(Some("1ms")))
        .load(reader.clone())
        .await
        .unwrap();
    let user = alice();
    advance(Duration::from_millis(1)).await;
    let action = SystemAction::ReadSystemInformation;
    let mut check = policy.check_system(&user, &action);
    assert!(futures::poll!(&mut check).is_pending());
    drop(check);
    reader.publish(r#"{"system_information":[{"allow":["read"]}]}"#);
    policy.check_system(&user, &action).await.unwrap();
    assert_eq!(reader.calls(), 3);
}

#[tokio::test(start_paused = true)]
async fn no_period_never_reloads_the_initial_snapshot() {
    let reader = Reader::new("worker");
    let policy = SystemPolicy::File(remote(None))
        .load(reader.clone())
        .await
        .unwrap();
    reader.publish(r#"{"queries":[]}"#);
    advance(Duration::from_secs(86_400)).await;
    policy
        .check_system(&alice(), &SystemAction::ExecuteQuery("q".into()))
        .await
        .unwrap();
    assert_eq!(reader.calls(), 1);
}

#[tokio::test]
async fn json_pointer_must_resolve_to_valid_rules_at_initial_load_in_both_scopes() {
    let input = Arc::new(Static(
        br#"{"a/b":[{"~rules":{"tables":[]}},null,[]]}"#.to_vec(),
    ));
    for pointer in [
        "/a~1b/1",
        "/a~1b/2",
        "/a~1b/3",
        "/missing",
        "/a~1b/0",
        "/a~1b/00/~0rules",
    ] {
        let config = FileConfig::new("rules", Some(pointer), Some("1ms")).unwrap();
        assert!(
            SystemPolicy::File(config.clone())
                .load(input.clone())
                .await
                .is_err()
        );
        assert!(
            ConnectorPolicy::File(config)
                .load(input.clone())
                .await
                .is_err()
        );
    }
    let config = FileConfig::new("rules", Some("/a~1b/0/~0rules"), None).unwrap();
    let policy = ConnectorPolicy::File(config).load(input).await.unwrap();
    assert!(matches!(
        policy
            .check_catalog(
                &alice(),
                "lake",
                &CatalogAction::ShowColumns(TableName::new("a", "b"))
            )
            .await,
        Err(AccessError::Denied(_))
    ));
    for pointer in ["missing-slash", "/x~", "/x~2"] {
        assert!(FileConfig::new("rules", Some(pointer), None).is_err());
    }
    for period in ["0s", "0.9ms", "999us", "1day"] {
        assert!(FileConfig::new("rules", None, Some(period)).is_err());
    }
    assert!(FileConfig::new("rules", None, Some("1000us")).is_ok());
    let reader = Reader::new("coordinator");
    *reader.bytes.lock().unwrap() = Err("HTTP status 206".into());
    assert!(
        SystemPolicy::File(remote(Some("1ms")))
            .load(reader)
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_first_waiter_does_not_duplicate_the_read() {
    let reader = Reader::new("worker");
    let policy = SystemPolicy::File(remote(Some("1ms")))
        .load(reader.clone())
        .await
        .unwrap();
    let user = alice();
    advance(Duration::from_millis(1)).await;
    let action = SystemAction::ReadSystemInformation;
    let mut first = policy.check_system(&user, &action);
    let mut second = policy.check_system(&user, &action);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(first);
    reader.publish(r#"{"system_information":[{"allow":["read"]}]}"#);
    second.await.unwrap();
    assert_eq!(reader.calls(), 2);
}
