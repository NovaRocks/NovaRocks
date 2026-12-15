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

#[tokio::test]
async fn final_data_page_retains_original_scope_until_ack_and_terminal_replays_exactly() {
    let fixture = Fixture::standard();
    let (entry, queued) = fixture.register();
    assert_eq!(queued["stats"]["state"], "QUEUED");
    assert_eq!(queued["stats"]["scheduled"], false);
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    let data = get(&fixture.registry, &entry, 0).await;
    assert_eq!(
        json(&data)["data"],
        serde_json::json!([["row-one"], ["row-two"]])
    );
    assert_eq!(json(&data)["stats"]["state"], "RUNNING");
    let token = next(&data);
    fixture.outcome(&entry).await;
    fixture.assert_live_original();
    assert_eq!(fixture.protocol_metrics(), (1, 0));
    let original = bytes(&data);
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&data, &replay));
    assert_eq!(bytes(&replay), original);
    assert!(
        fixture
            .registry
            .lookup(entry.id.as_str(), "wrong-slug", 0)
            .is_none()
    );
    assert_eq!(
        fixture.registry.get(&entry, token + 1).await.err().unwrap(),
        StatusCode::NOT_FOUND
    );
    drop(replay);
    let column_backing = |page: &Page| {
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
    let repeated = get(&fixture.registry, &entry, token).await;
    assert!(Arc::ptr_eq(&terminal, &repeated));
    assert_eq!(bytes(&repeated), bytes(&terminal));
    assert_eq!(
        fixture.registry.get(&entry, 0).await.err().unwrap(),
        StatusCode::GONE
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
    *entry.touched.lock().unwrap() = std::time::Instant::now() - 2 * fixture.idle_timeout;
    entry.requests.notify_one();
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

#[tokio::test(start_paused = true)]
async fn long_public_base_survives_control_data_replay_terminal_and_refusal() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let base = format!("https://gateway.example:8443/{}", "p".repeat(32 * 1024));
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
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, 1).await;
    assert_eq!(json(&data)["infoUri"], info);
    assert_eq!(json(&data)["nextUri"], next_uri(2));
    assert!(json(&data).get("data").is_some());
    let replay = get(&fixture.registry, &entry, 1).await;
    assert!(Arc::ptr_eq(&replay, &data));
    drop((data, replay));
    let terminal = get(&fixture.registry, &entry, 2).await;
    let wire = json(&terminal);
    assert_eq!(wire["infoUri"], info);
    assert!(wire.get("nextUri").is_none());
    assert_eq!(wire["stats"]["state"], "FINISHED");
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}
