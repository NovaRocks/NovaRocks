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

use super::declarations::{Impact, Policy};
use novarocks_config_declaration::classify_unlisted;

/// Class-level rules apply only within an upstream binding.
pub(crate) fn classify(class: &str, key: &str) -> (Policy, &'static str) {
    if matches!(
        key,
        "http-server.https.enabled" | "web-ui.authentication.type"
    ) {
        return (
            Policy::Unsupported(Impact::Security),
            "Authentication or TLS configuration",
        );
    }
    if matches!(
        key,
        "s3.aws-access-key"
            | "s3.aws-secret-key"
            | "iceberg.rest-catalog.vended-credentials-enabled"
    ) {
        return (
            Policy::Unsupported(Impact::Security),
            "Storage credential policy",
        );
    }
    if key == "spiller-spill-path" {
        return (
            Policy::Unsupported(Impact::Persistence),
            "Spill storage location",
        );
    }
    classify_unlisted(class)
}
