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

//! Check which malformed fields the private streaming credential view rejects.

use super::{CREDENTIAL_VALUE_LIMIT, CredentialsSink, MAX_KEY_LEN, ScanError, scan_complete};

#[test]
fn credentials_validate_structure_and_config_values() {
    let scan = |document: String| scan_complete(CredentialsSink::new(), document.as_bytes());
    let cases = [
        (
            r#"{"storage-credentials":[{"config":{}}]}"#.to_owned(),
            ScanError::MissingField("storage-credentials[].prefix"),
        ),
        (
            r#"{"storage-credentials":[{"prefix":"p"}]}"#.to_owned(),
            ScanError::MissingField("storage-credentials[].config"),
        ),
        (
            r#"{"storage-credentials":[{"prefix":"p","prefix":"p","config":{}}]}"#.to_owned(),
            ScanError::DuplicateField("storage-credentials[].prefix"),
        ),
        (
            r#"{"storage-credentials":[{"prefix":"p","config":{"k":"a","k":"b"}}]}"#.to_owned(),
            ScanError::DuplicateField("storage-credentials[].config"),
        ),
        (
            r#"{"storage-credentials":[{"prefix":"p","config":{"k":1}}]}"#.to_owned(),
            ScanError::UnexpectedType("storage-credentials[].config"),
        ),
        (
            r#"{"storage-credentials":{}}"#.to_owned(),
            ScanError::UnexpectedType("storage-credentials"),
        ),
        (
            r#"{"storage-credentials":[],"storage-credentials":[]}"#.to_owned(),
            ScanError::DuplicateField("storage-credentials"),
        ),
        (
            format!(
                r#"{{"storage-credentials":[{{"prefix":"p","config":{{"k":"{}"}}}}]}}"#,
                "v".repeat(CREDENTIAL_VALUE_LIMIT + 1)
            ),
            ScanError::ValueTooLong("storage-credentials[].config"),
        ),
        (
            format!(
                r#"{{"storage-credentials":[{{"prefix":"p","config":{{"{}":"v"}}}}]}}"#,
                "k".repeat(MAX_KEY_LEN + 1)
            ),
            ScanError::ValueTooLong("storage-credentials[].config key"),
        ),
    ];
    for (document, error) in cases {
        assert_eq!(scan(document.clone()).map(|_| ()), Err(error), "{document}");
    }
}
