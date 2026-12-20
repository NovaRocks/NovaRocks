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

use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

#[test]
fn cleanup_context_never_replaces_the_primary_read_error() {
    let error = ConnectorError::new(ConnectorErrorKind::Unavailable, "reader failed")
        .with_retryable_before_progress()
        .with_cleanup_context("close failed");

    assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
    assert!(error.retryable_before_progress());
    assert!(error.to_string().contains("cleanup: close failed"));
}
