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
            .lookup(entry.id.as_str(), "wrong-slug")
            .is_none()
    );
    assert_eq!(
        fixture.registry.get(&entry, token + 1).await.err().unwrap(),
        StatusCode::NOT_FOUND
    );
    drop(replay);
    drop(data);
    let terminal = get(&fixture.registry, &entry, token).await;
    assert!(json(&terminal).get("nextUri").is_none());
    assert!(json(&terminal).get("data").is_none());
    assert!(json(&terminal).get("updateType").is_none());
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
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
    fixture.registry.finalize().await;
}
