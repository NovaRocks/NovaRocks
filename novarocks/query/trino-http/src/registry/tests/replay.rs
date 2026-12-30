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

#[tokio::test(start_paused = true)]
async fn final_data_page_releases_the_statement_before_ack_and_terminal_replays_exactly() {
    let fixture = Fixture::standard();
    let (entry, queued) = fixture.register();
    assert_eq!(queued["stats"]["state"], "QUEUED");
    assert_eq!(queued["warnings"], serde_json::json!([]));
    assert_eq!(queued["stats"]["scheduled"], false);
    assert_eq!(queued["stats"]["queued"], true);
    assert_eq!(queued["stats"]["queuedTimeMillis"], 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    let data = get(&fixture.registry, &entry, 0).await;
    assert_eq!(
        json(&data)["data"],
        serde_json::json!([["row-one"], ["row-two"]])
    );
    assert_eq!(json(&data)["stats"]["state"], "RUNNING");
    assert_eq!(json(&data)["warnings"], serde_json::json!([]));
    assert_eq!(json(&data)["stats"]["queued"], false);
    assert_eq!(json(&data)["stats"]["queuedTimeMillis"], 0);
    let token = next(&data);
    fixture.outcome(&entry).await;
    fixture.assert_decided();
    let facts = entry.registration().facts().unwrap();
    assert_eq!(facts.submitted().catalog.as_deref(), Some("input_lake"));
    assert_eq!(facts.submitted().schema.as_deref(), Some("input_schema"));
    let finishing = || {
        let query = fixture.observe(entry.id.as_str(), false).unwrap();
        query.finishing
    };
    assert!(finishing().is_some(), "success was sealed");
    let observation = &fixture.registry.observation;
    assert_eq!(observation.pending_terminal_deliveries(), 1);
    tokio::time::advance(fixture.idle_timeout / 2).await;
    assert!(fixture.registry.heartbeat(&entry, 0).await);
    assert_eq!(
        entry.delivery.lock().unwrap().activity,
        tokio::time::Instant::now()
    );
    assert!(fixture.registry.heartbeat(&entry, token).await);
    assert!(!fixture.registry.heartbeat(&entry, token + 1).await);
    tokio::time::advance(fixture.idle_timeout / 2).await;
    let original = bytes(&data);
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&data, &replay));
    assert_eq!(
        entry.delivery.lock().unwrap().activity,
        tokio::time::Instant::now()
    );
    assert_eq!(observation.pending_terminal_deliveries(), 1);
    assert_eq!(bytes(&replay), original);
    assert!(
        fixture
            .registry
            .lookup(entry.id.as_str(), "wrong-slug", 0)
            .is_none()
    );
    assert_eq!(
        fixture.registry.get(&entry, token + 1).await.err().unwrap(),
        crate::delivery::GetError::Status(StatusCode::NOT_FOUND)
    );
    drop(replay);
    let column_backing = |page: &QueryResultsResponse| {
        page.chunks
            .windows(2)
            .find(|pair| pair[0].as_ref() == b",\"columns\":")
            .unwrap()[1]
            .clone()
    };
    let columns = column_backing(&data);
    let row_pointer = data
        .chunks
        .windows(2)
        .find(|pair| pair[0].as_ref() == b",\"data\":[")
        .unwrap()[1]
        .as_ptr();
    let mut body = body::response(data, entry.progress.clone()).into_body();
    let old_data = loop {
        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        let payload = frame.into_data().unwrap();
        if payload.as_ptr() == row_pointer {
            break payload;
        }
    };
    let terminal = get(&fixture.registry, &entry, token).await;
    assert!(json(&terminal).get("nextUri").is_none());
    assert!(json(&terminal).get("data").is_none());
    assert!(json(&terminal).get("updateType").is_none());
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    assert_eq!(json(&terminal)["warnings"], serde_json::json!([]));
    assert_eq!(column_backing(&terminal).as_ptr(), columns.as_ptr());
    assert_eq!(
        fixture.state.capacity.snapshot().held_positions,
        [0, 1, 0, 0]
    );
    drop(body);
    assert_eq!(
        fixture.state.capacity.snapshot().held_positions,
        [0, 1, 0, 0]
    );
    drop(old_data);
    fixture.assert_released().await;
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    let finished = finishing();
    let repeated = get(&fixture.registry, &entry, token).await;
    assert!(Arc::ptr_eq(&terminal, &repeated));
    assert_eq!(bytes(&repeated), bytes(&terminal));
    assert_eq!(finishing(), finished);
    assert!(Arc::ptr_eq(&facts, &entry.registration().facts().unwrap()));
    drop(facts);
    assert_eq!(
        fixture.registry.get(&entry, 0).await.err().unwrap(),
        crate::delivery::GetError::Status(StatusCode::GONE)
    );
    fixture.registry.cancel(&entry).await;
    assert_eq!(fixture.protocol_metrics(), (0, 1));

    let terminal_owner = Arc::downgrade(&terminal);
    let expected = columns.to_vec();
    let terminal_column_pointer = columns.as_ptr();
    let mut terminal_body = body::response(terminal, entry.progress.clone()).into_body();
    let terminal_data = loop {
        let frame = poll_fn(|cx| Pin::new(&mut terminal_body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        let payload = frame.into_data().unwrap();
        if payload.as_ptr() == terminal_column_pointer {
            break payload;
        }
    };
    drop((terminal_body, repeated, columns));
    tokio::time::advance(2 * fixture.idle_timeout).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while terminal_owner.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("expired registry entry drops the terminal page");
    assert_eq!(terminal_data.as_ref(), expected.as_slice());
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    drop(terminal_data);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn partial_response_body_drop_does_not_ack_or_reopen_the_original_statement() {
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    fixture.outcome(&entry).await;
    let expected = bytes(&page);
    let token = next(&page);
    let deadlines = WriteDeadlines::new(Duration::from_secs(30));
    let mut body = deadlines
        .wrap(body::response(page.clone(), entry.progress.clone()))
        .into_body();
    let first_frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap();
    assert!(!first_frame.data_ref().unwrap().is_empty());
    drop(first_frame);
    drop(body);
    drop(page);
    assert!(deadlines.has_pending());
    fixture.assert_decided();
    let replay = get(&fixture.registry, &entry, 0).await;
    assert_eq!(bytes(&replay), expected);
    assert_eq!(next(&replay), token);
    drop(replay);
    // A failed connection drops this transport's custody. The token is still retained.
    drop(deadlines);
    fixture.assert_decided();
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn admitted_count_rows_preserve_zero_unknown_data_ack_and_replay() {
    for (mode, count, cell) in [
        (OutputMode::Counted(0), Some(0), serde_json::json!(0)),
        (OutputMode::Counted(1), Some(1), serde_json::json!(1)),
        (OutputMode::Counted(3), Some(3), serde_json::json!(3)),
        (OutputMode::NoCount, None, serde_json::Value::Null),
    ] {
        let fixture = Fixture::configured(true, false, mode, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let pending = get(&fixture.registry, &entry, 0).await;
        let wire = json(&pending);
        assert_eq!(wire["updateType"], "INSERT");
        assert_eq!(wire["columns"][0]["name"], "rows");
        assert_eq!(wire["columns"][0]["type"], "bigint");
        assert!(wire.get("data").is_none());
        assert!(wire.get("updateCount").is_none());
        let pending_replay = get(&fixture.registry, &entry, 0).await;
        assert_eq!(bytes(&pending_replay), bytes(&pending));
        drop(pending_replay);
        let token = next(&pending);
        drop(pending);
        fixture.state.held.store(false, Ordering::Release);
        fixture.state.release.notify_waiters();
        let data = get(&fixture.registry, &entry, token).await;
        let wire = json(&data);
        assert_eq!(wire["updateType"], "INSERT");
        assert_eq!(wire["warnings"], serde_json::json!([]));
        assert_eq!(wire["data"], serde_json::json!([[cell]]));
        assert_eq!(wire.get("updateCount").and_then(Value::as_u64), count);
        fixture.assert_decided();
        assert_eq!(
            data._window.as_ref().unwrap().class(),
            ResultWindowClass::Internal
        );
        let replay = get(&fixture.registry, &entry, token).await;
        assert!(Arc::ptr_eq(&data, &replay));
        assert_eq!(bytes(&data), bytes(&replay));
        let final_token = next(&data);
        drop(data);
        drop(replay);
        let terminal = get(&fixture.registry, &entry, final_token).await;
        let wire = json(&terminal);
        assert_eq!(wire["stats"]["state"], "FINISHED");
        assert_eq!(wire["updateType"], "INSERT");
        assert_eq!(wire["warnings"], serde_json::json!([]));
        assert_eq!(wire.get("updateCount").and_then(Value::as_u64), count);
        assert!(wire.get("data").is_none());
        assert!(wire.get("nextUri").is_none());
        let replay = get(&fixture.registry, &entry, final_token).await;
        assert!(Arc::ptr_eq(&terminal, &replay));
        assert_eq!(bytes(&terminal), bytes(&replay));
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test]
async fn idle_history_expiry_does_not_consume_a_live_terminal_replay() {
    let fixture = Fixture::configured_with_history(
        false,
        false,
        OutputMode::Rows,
        Duration::from_secs(60),
        None,
        ClientQueryHistoryConfig {
            max_history: 0,
            min_expire_age: Duration::from_millis(40),
            ..Default::default()
        },
        1,
    );
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    let token = next(&page);
    fixture.assert_decided();
    let observer = fixture
        .observe(entry.id.as_str(), true)
        .unwrap()
        .query
        .unwrap();
    let expiry = fixture.registry.expire_query_history();
    tokio::pin!(expiry);
    tokio::select! {
        _ = &mut expiry => panic!("listener-scoped history wake exited"),
        result = tokio::time::timeout(Duration::from_secs(5), async {
            while fixture.observe(entry.id.as_str(), false).is_some() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }) => result.expect("idle listener woke for history expiry"),
    }
    let retained = fixture
        .state
        .control
        .evict_client_query_history(std::time::Instant::now());
    assert_eq!(retained.rows, 0);
    assert!(retained.next_expiry.is_none());
    assert_eq!(observer.as_str(), "SELECT fixture");
    drop(observer);
    assert!(fixture.observe(entry.id.as_str(), false).is_none());
    assert_eq!(
        bytes(get(&fixture.registry, &entry, 0).await.as_ref()),
        bytes(&page)
    );
    drop(page);
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    assert_eq!(
        bytes(get(&fixture.registry, &entry, token).await.as_ref()),
        bytes(&terminal)
    );
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn long_public_base_survives_control_data_replay_terminal_and_refusal() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let base = format!("https://gateway.example:8443/{}", "p".repeat(128 * 1024));
    let denied = json(&fixture.registry.denied(&base));
    let denied_id = denied["id"].as_str().unwrap();
    assert_eq!(denied["error"]["errorName"], "PERMISSION_DENIED");
    assert_eq!(denied["infoUri"], format!("{base}/v1/query/{denied_id}"));
    assert!(denied.get("nextUri").is_none());
    assert!(fixture.observe(denied_id, true).is_none());
    assert_eq!(fixture.protocol_metrics(), (0, 0));

    let (entry, queued) = fixture.register_at(&base, "SELECT fixture".into(), None);
    let info = format!("{base}/v1/query/{}", entry.id);
    let next_uri = |token| {
        format!(
            "{base}/v1/statement/executing/{}/{}/{token}",
            entry.id,
            entry.uris.slug(token)
        )
    };
    assert_eq!(queued["infoUri"], info);
    assert_eq!(queued["nextUri"], next_uri(0));
    let heartbeat = get(&fixture.registry, &entry, 0).await;
    assert_eq!(json(&heartbeat)["infoUri"], info);
    assert_eq!(json(&heartbeat)["nextUri"], next_uri(1));
    assert!(json(&heartbeat).get("data").is_none());
    drop(heartbeat);
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, 1).await;
    assert_eq!(json(&data)["infoUri"], info);
    assert_eq!(json(&data)["nextUri"], next_uri(2));
    assert!(json(&data).get("data").is_some());
    let replay = get(&fixture.registry, &entry, 1).await;
    assert!(Arc::ptr_eq(&replay, &data));
    // The old fixed reservation rejected this public base. The original
    // page now accounts for both encoded URIs once, even on replay.
    fixture.outcome(&entry).await;
    fixture.assert_decided();
    let replay_bytes = || fixture.state.capacity.snapshot().current_bytes[3];
    let terminal = get(&fixture.registry, &entry, 2).await;
    // Both pages are still live. Neither replay adds a second charge.
    let both = (bytes(&data).len() + bytes(&terminal).len()) as u64;
    assert_eq!(replay_bytes(), both);
    drop(data);
    assert_eq!(replay_bytes(), both);
    drop(replay);
    assert_eq!(replay_bytes(), bytes(&terminal).len() as u64);
    assert!(Arc::ptr_eq(
        &terminal,
        &get(&fixture.registry, &entry, 2).await
    ));
    let wire = json(&terminal);
    assert_eq!(wire["infoUri"], info);
    assert!(wire.get("nextUri").is_none());
    assert_eq!(wire["stats"]["state"], "FINISHED");
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn logical_plan_warning_is_published_once_per_success_page_and_replays_verbatim() {
    const DOCUMENT: &str = r#"{"0":{"name":"表😀","details":["a\"b"]}}"#;
    let fixture = Fixture::configured(
        true,
        false,
        OutputMode::LogicalExplain(|| DOCUMENT.to_owned()),
        Duration::from_secs(60),
        None,
    );
    let (entry, queued) = fixture.register();
    assert_eq!(queued["warnings"], serde_json::json!([]));
    let pending = get(&fixture.registry, &entry, 0).await;
    assert_eq!(json(&pending)["warnings"], serde_json::json!([]));
    let token = next(&pending);
    let original = bytes(&pending);
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, token).await;
    assert_eq!(bytes(&pending), original);
    drop(pending);
    fixture.outcome(&entry).await;
    fixture.assert_decided();

    let warnings = serde_json::json!([{
        "warningCode": {"code": 5, "name": "DEPRECATED_SYNTAX"},
        "message": "EXPLAIN TYPE LOGICAL is deprecated. Please use EXPLAIN TYPE DISTRIBUTED instead."
    }]);
    let width = DOCUMENT.chars().count();
    let columns = serde_json::json!([{
        "name": "Query Plan",
        "type": format!("varchar({width})"),
        "typeSignature": {"rawType": "varchar", "arguments": [{"kind": "LONG", "value": width}]}
    }]);
    let check = |wire: &Value| {
        assert_eq!(wire["warnings"], warnings);
        assert_eq!(wire["columns"], columns);
        assert!(wire.get("error").is_none());
        assert!(wire.get("updateType").is_none());
        assert!(wire.get("updateCount").is_none());
    };
    let wire = json(&data);
    check(&wire);
    assert_eq!(wire["data"], serde_json::json!([[DOCUMENT]]));
    let terminal_token = next(&data);
    let replay = get(&fixture.registry, &entry, token).await;
    assert!(Arc::ptr_eq(&data, &replay));
    assert_eq!(bytes(&data), bytes(&replay));
    let terminal = get(&fixture.registry, &entry, terminal_token).await;
    let wire = json(&terminal);
    check(&wire);
    assert_eq!(wire["stats"]["state"], "FINISHED");
    assert!(wire.get("data").is_none());
    assert!(wire.get("nextUri").is_none());
    let repeated = get(&fixture.registry, &entry, terminal_token).await;
    assert!(Arc::ptr_eq(&terminal, &repeated));
    assert_eq!(bytes(&terminal), bytes(&repeated));
    let retained = || fixture.state.capacity.snapshot().current_bytes[3];
    assert_eq!(
        retained(),
        (bytes(&data).len() + bytes(&terminal).len()) as u64
    );
    drop((data, replay));
    fixture.assert_released().await;
    assert_eq!(retained(), bytes(&terminal).len() as u64);
    drop((terminal, repeated));
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn failed_plan_row_has_no_success_warning_or_partial_data() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::LogicalExplain(|| {
            let limit = novarocks_result_types::RootProfileV1::ROW_PAYLOAD_BYTES as usize;
            let document = r#"{"p":""}"#;
            let fixed = serde_json::to_vec(&[document]).unwrap().len();
            let mut body = String::with_capacity(limit);
            body.push_str(document);
            body.extend(std::iter::repeat_n(' ', limit + 1 - fixed));
            body
        }),
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let mut token = 0;
    loop {
        let response = get(&fixture.registry, &entry, token).await;
        let page = json(&response);
        assert!(page.get("data").is_none());
        assert_eq!(page["warnings"], serde_json::json!([]));
        if page.get("nextUri").is_some() {
            token = next(&response);
            continue;
        }
        assert_eq!(page["stats"]["state"], "FAILED");
        assert_eq!(page["error"]["errorName"], "GENERIC_INSUFFICIENT_RESOURCES");
        assert!(page.get("columns").is_none());
        assert_eq!(
            bytes(&response),
            bytes(get(&fixture.registry, &entry, token).await.as_ref())
        );
        break;
    }
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}
