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

use bytes::Bytes;
use novarocks_connector_api::connector::StatisticsArtifactDraft;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES,
};
use std::sync::Arc;

#[test]
fn statistics_artifacts_allow_wide_bodies_and_still_bound_properties() {
    let body = Bytes::from(vec![0xaf; 24 << 20]);
    let artifact =
        StatisticsArtifactDraft::try_new(vec![1], "test", body.clone(), Default::default())
            .unwrap();
    assert_eq!(artifact.body().len(), body.len());

    let failure = StatisticsArtifactDraft::try_new(
        vec![1],
        "test",
        body,
        [(
            "key".into(),
            "x".repeat(MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES),
        )]
        .into(),
    )
    .unwrap_err();
    assert_eq!(failure.kind(), ConnectorErrorKind::ResourceExhausted);
}

#[test]
fn statistics_body_alias_releases_only_its_own_retained_backing() {
    use novarocks_connector_api::connector::StatisticsArtifactIdentity;
    use novarocks_connector_api::connector::{
        ConnectorPayloadByteBudget, ConnectorPayloadRetentionGuard,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Budget(Arc<AtomicUsize>);
    struct Receipt {
        live: Arc<AtomicUsize>,
        bytes: usize,
    }
    impl Drop for Receipt {
        fn drop(&mut self) {
            self.live.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
    impl ConnectorPayloadByteBudget for Budget {
        fn reserve_bytes(
            &self,
            bytes: usize,
        ) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            self.0.fetch_add(bytes, Ordering::Relaxed);
            Ok(ConnectorPayloadRetentionGuard::new(Receipt {
                live: Arc::clone(&self.0),
                bytes,
            }))
        }
    }

    let live = Arc::new(AtomicUsize::new(0));
    let author = ConnectorPayloadRetentionGuard::from_byte_budget(Arc::new(Budget(live.clone())));
    let blob: Arc<str> = Arc::from("test");
    let identity_bytes = size_of::<i32>();
    let identity = author
        .allocate_owned(identity_bytes, || {
            StatisticsArtifactIdentity::try_new(vec![7], blob.clone()).unwrap()
        })
        .unwrap();
    let body_data = b"some statistics";
    let body_bytes = StatisticsArtifactDraft::copied_body_bytes(body_data.len()).unwrap();
    let body = author
        .allocate_owned(body_bytes, || Bytes::copy_from_slice(body_data))
        .unwrap();
    let artifact = StatisticsArtifactDraft::from_retained_parts(identity, body, None).unwrap();
    assert_eq!(artifact.identity().blob_type().as_ptr(), blob.as_ptr());
    assert_eq!(live.load(Ordering::Relaxed), identity_bytes + body_bytes);

    let alias = artifact.body().slice(5..);
    drop(artifact);
    assert_eq!(live.load(Ordering::Relaxed), body_bytes);
    assert_eq!(alias.as_ref(), b"statistics");
    drop(alias);
    assert_eq!(live.load(Ordering::Relaxed), 0);
}
