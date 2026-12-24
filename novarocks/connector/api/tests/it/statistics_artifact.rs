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

use arrow_schema::DataType;
use bytes::Bytes;
use novarocks_connector_api::connector::{
    StatisticsArtifactDraft, StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, StatisticsScanColumn};
use novarocks_scalar_types::FunctionValueType;
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn statistics_aggregation_preserves_ordered_composite_fields_and_long_names() {
    let fields = (1..=1_025).rev().collect::<Vec<_>>();
    let blob_type = "type".repeat(20_000);
    let identity = StatisticsArtifactIdentity::try_new(fields.clone(), blob_type.clone()).unwrap();
    let column = "column".repeat(20_000);
    let input = StatisticsScanColumn::try_new(
        0,
        column.clone(),
        FunctionValueType::new(DataType::Int32, true),
    )
    .unwrap();
    let function = "aggregate".repeat(10_000);
    let required =
        StatisticsRequiredAggregation::try_new(input.clone(), function.clone(), identity.clone())
            .unwrap();
    assert_eq!(required.input().name(), column);
    assert_eq!(required.function_name(), function);
    assert_eq!(required.artifact().input_fields(), fields);
    assert_eq!(required.artifact().blob_type(), blob_type);
    assert!(StatisticsRequiredAggregation::try_new(input, "", identity).is_err());
}

#[test]
fn statistics_artifact_requires_distinct_positive_fields_and_nonempty_names() {
    for (fields, blob_type) in [
        (vec![], "test"),
        (vec![1, 0], "test"),
        (vec![-1], "test"),
        (vec![7, 4, 7], "test"),
        (vec![1], ""),
    ] {
        assert_eq!(
            StatisticsArtifactIdentity::try_new(fields, blob_type)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
    }
    assert!(
        StatisticsScanColumn::try_new(0, "", FunctionValueType::new(DataType::Int32, true))
            .is_err()
    );
    let properties = BTreeMap::from([(String::new(), "value".into())]);
    assert_eq!(
        StatisticsArtifactDraft::try_new(vec![1], "test", Bytes::new(), properties)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest,
    );
}

#[test]
fn statistics_artifacts_preserve_wide_bodies_and_properties() {
    let body = Bytes::from(vec![0xaf; 24 << 20]);
    let properties = BTreeMap::from([("key".repeat(30_000), "value".repeat(20_000))]);
    let artifact =
        StatisticsArtifactDraft::try_new(vec![1], "test", body.clone(), properties.clone())
            .unwrap();
    assert_eq!(artifact.body(), &body);
    assert_eq!(artifact.properties(), &properties);
}

#[test]
fn statistics_body_alias_releases_only_its_own_retained_backing() {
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
