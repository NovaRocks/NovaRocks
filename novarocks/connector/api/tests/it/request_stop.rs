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

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES, MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
};
use novarocks_resource_api::stop::StopSource;
use std::time::{Duration, Instant};

#[test]
fn file_and_post_effect_tokens_keep_their_source_after_request_release() {
    let source = StopSource::new();
    let request = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        source.view(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let file = request.stop().clone();
    let post = request.after_external_effect();
    let stop = post.stop().clone();
    drop(post);
    assert!(!file.is_stopped() && !stop.is_stopped());
    source.request_stop();
    assert!(file.is_stopped() && stop.is_stopped());
}
