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

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDataMutationPlanningRequest, ConnectorRequestContext,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorDataMutationOperation,
    ConnectorDataMutationPlanSummary, ConnectorDataMutationReceipt, ConnectorMutationOperationId,
    ConnectorName, ConnectorTableHandle, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};

fn context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

#[test]
fn delete_request_binds_the_original_predicate_digest_and_generation() {
    use novarocks_connector_api::connector::ConnectorProcessLocalPayload;
    use novarocks_connector_types::ConnectorDeleteCondition;
    let catalog_name = CatalogName::parse("analytics").unwrap();
    let owner = LocalConnectorBindingKey {
        catalog_name: catalog_name.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([4; 16]),
    };
    let table = ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"table")).unwrap();
    let request = |condition, payload| {
        ConnectorDataMutationPlanningRequest::try_new_with_process_local(
            ConnectorMutationOperationId::from_bytes([3; 16]),
            owner.clone(),
            ConnectorDataMutationOperation::DeleteByCondition {
                table: table.clone(),
                condition,
            },
            payload,
            context(),
        )
    };
    let sealed = |tag| ConnectorDeleteCondition::SealedPredicate { digest: [tag; 32] };
    let payload = ConnectorProcessLocalPayload::new(owner.clone(), Arc::new("proof"));
    let all = request(ConnectorDeleteCondition::AllRows, None).unwrap();
    let filtered = request(sealed(1), Some(payload.clone())).unwrap();
    let changed = request(sealed(2), Some(payload.clone())).unwrap();
    assert_ne!(all.request_digest(), filtered.request_digest());
    assert_ne!(filtered.request_digest(), changed.request_digest());

    assert!(request(sealed(1), None).is_err());
    assert!(request(ConnectorDeleteCondition::AllRows, Some(payload)).is_err());
    let wrong = ConnectorProcessLocalPayload::new(
        LocalConnectorBindingKey {
            catalog_name: owner.catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([5; 16]),
        },
        Arc::new("proof"),
    );
    assert!(request(sealed(1), Some(wrong)).is_err());
}

#[test]
fn delete_receipt_preserves_an_optional_bigint_count() {
    use novarocks_connector_types::DELETE_KIND;
    let receipt = |kind| {
        ConnectorDataMutationReceipt::try_new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("analytics").unwrap(),
            },
            LocalConnectorBindingEpoch::from_bytes([4; 16]),
            ConnectorMutationOperationId::from_bytes([3; 16]),
            kind,
            [5; 32],
            [6; 32],
            [7; 32],
            ConnectorDataMutationPlanSummary::default(),
        )
        .unwrap()
    };
    for count in [None, Some(0), Some(i64::MAX as u64)] {
        let original = receipt(DELETE_KIND).try_with_deleted_rows(count).unwrap();
        assert_eq!(original.deleted_rows(), count);
    }
    assert!(
        receipt(DELETE_KIND)
            .try_with_deleted_rows(Some(i64::MAX as u64 + 1))
            .is_err()
    );
    assert!(
        receipt(novarocks_connector_types::TRUNCATE_KIND)
            .try_with_deleted_rows(Some(0))
            .is_err()
    );
}

#[test]
fn writes_and_whole_branch_deletes_require_nonempty_refs_without_control_characters() {
    use novarocks_connector_api::connector::ConnectorWriteTargetRef;
    let table = ConnectorTableHandle::try_new(
        CatalogName::parse("analytics").unwrap(),
        Bytes::from_static(b"table"),
    )
    .unwrap();
    for name in ["", "a\nb", "a\u{7f}"] {
        assert!(ConnectorWriteTargetRef::parse(name).is_err());
        assert!(ConnectorDataMutationOperation::truncate(table.clone(), name).is_err());
    }
    let name = "x".repeat(1025);
    assert_eq!(
        ConnectorWriteTargetRef::parse(name.as_str())
            .unwrap()
            .as_str(),
        name
    );
    ConnectorDataMutationOperation::truncate(table, name).unwrap();
}
