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

//! Immutable query-options facts shared by the role-local task hosts.
//!
//! An established query context is the only owner of its query-wide options.
//! A task carries no copy of them -- its parallelism is the one task-local
//! option, and the task descriptor owns it -- so there is nothing for a task
//! to be checked against here.

use std::sync::Arc;

use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution_types::task_execution::domain::{CodecOwnedContent, ContentFingerprint};
use novarocks_rpc_codec::domain::WireContent;
use novarocks_rpc_codec::operation::CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG;

#[derive(Clone, Debug)]
pub struct EstablishedQueryOptions {
    identity: novarocks_connector_types::OperationIdentity,
    runtime: Arc<QueryOptions>,
    fingerprint: ContentFingerprint,
}

/// The content identity of the exact wire options one establish installed.
pub fn query_options_fingerprint(
    wire: novarocks_proto::novarocks::QueryOptions,
) -> ContentFingerprint {
    WireContent::new(CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG, wire).fingerprint()
}

impl EstablishedQueryOptions {
    pub const fn new(
        runtime: Arc<QueryOptions>,
        fingerprint: ContentFingerprint,
        identity: novarocks_connector_types::OperationIdentity,
    ) -> Self {
        Self {
            identity,
            runtime,
            fingerprint,
        }
    }

    /// Operation subject frozen by the same Establish as these options.
    pub fn identity(&self) -> &novarocks_connector_types::OperationIdentity {
        &self.identity
    }

    pub fn runtime(&self) -> &Arc<QueryOptions> {
        &self.runtime
    }

    pub const fn fingerprint(&self) -> ContentFingerprint {
        self.fingerprint
    }
}

#[cfg(test)]
mod tests {
    use novarocks_proto::novarocks::QueryOptions;

    use super::query_options_fingerprint;

    #[test]
    fn the_wire_witness_keeps_every_original_field_distinct() {
        let original = QueryOptions {
            task_concurrency: Some(8),
            query_max_run_time_ms: None,
            runtime_filter_wait_timeout_ms: Some(0),
            ..Default::default()
        };
        let mut changed = original;
        changed.query_max_run_time_ms = Some(0);
        assert_ne!(
            query_options_fingerprint(original),
            query_options_fingerprint(changed),
            "absent and explicit zero must remain distinct"
        );
        changed.query_max_run_time_ms = None;
        changed.runtime_filter_wait_timeout_ms = None;
        assert_ne!(
            query_options_fingerprint(original),
            query_options_fingerprint(changed),
            "an explicitly present zero must remain distinct from absence"
        );
    }
}
