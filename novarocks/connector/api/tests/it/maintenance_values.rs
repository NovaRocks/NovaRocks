// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorExpireSnapshotsExecute, ConnectorMetadataMaintenanceOperation,
    ConnectorMetadataMaintenancePlanningRequest, ConnectorRequestContext,
};
use novarocks_connector_types::{
    CatalogName, ConnectorDataSize, ConnectorMaintenanceDuration, ConnectorMaintenanceRetention,
    ConnectorMutationOperationId, ConnectorTableHandle, ConnectorTableObjectId,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use novarocks_resource_api::stop::StopSource;

#[test]
fn data_size_parser_preserves_the_original_control_failure() {
    let mut observed = 0;
    let error = ConnectorDataSize::parse(
        "123456789.125kB",
        || {
            observed += 1;
            if observed == 7 {
                Err("original control refusal")
            } else {
                Ok(())
            }
        },
        |_, _| panic!("an observed stop must not be replaced by a parse failure"),
    )
    .unwrap_err();
    assert_eq!(observed, 7);
    assert_eq!(error, "original control refusal");
}

#[test]
fn expire_snapshots_v2_request_digest_retains_original_duration_unit() {
    let selected_catalog_name = CatalogName::parse("maintenance-values").unwrap();
    let owner = LocalConnectorBindingKey {
        catalog_name: selected_catalog_name.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
    };
    let table =
        ConnectorTableHandle::try_new(selected_catalog_name, Bytes::from_static(b"table")).unwrap();
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let seven_days = ConnectorMaintenanceDuration::SEVEN_DAYS;
    for (text, expected) in [
        (
            "168h",
            "891dbb7c0a415a136dd7e2cbdc6bf8af1596762c06ff79dff3ea7034dc6ce3ac",
        ),
        (
            "7d",
            "45f85513fc828f1c6475834f2463a35a263aa4afdc7cdd194ba60e22a0629269",
        ),
    ] {
        let requested = ConnectorMaintenanceDuration::parse(text).unwrap();
        assert_eq!(requested.rounded_millis(), seven_days.rounded_millis());
        let operation = ConnectorMetadataMaintenanceOperation::expire_snapshots(
            table.clone(),
            1_726_000_000_000,
            Some(3),
            ConnectorExpireSnapshotsExecute {
                retention: ConnectorMaintenanceRetention {
                    requested,
                    session_minimum: Some(seven_days),
                },
                clean_expired_metadata: true,
            },
        )
        .unwrap();
        let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
            ConnectorMutationOperationId::from_bytes([4; 16]),
            owner.clone(),
            operation,
            context.clone(),
        )
        .unwrap();
        assert_eq!(
            request.request_digest(),
            <[u8; 32]>::try_from(
                (0..expected.len())
                    .step_by(2)
                    .map(|offset| u8::from_str_radix(&expected[offset..offset + 2], 16).unwrap())
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            "{text}",
        );
    }
}

#[test]
fn metadata_request_binds_the_storage_object_and_role() {
    use novarocks_connector_api::connector::{
        ConnectorMvMaintenanceTarget, ConnectorMvStorageRole,
    };
    let catalog_name = CatalogName::parse("maintenance-values").unwrap();
    let owner = LocalConnectorBindingKey {
        catalog_name: catalog_name.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
    };
    let table = ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"table")).unwrap();
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let digest = |operation| {
        ConnectorMetadataMaintenancePlanningRequest::try_new(
            ConnectorMutationOperationId::from_bytes([4; 16]),
            owner.clone(),
            operation,
            context.clone(),
        )
        .unwrap()
        .request_digest()
    };
    let refresh = |role, id, cutoff, batch| {
        ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(
            table.clone(),
            ConnectorMvMaintenanceTarget {
                role,
                object: ConnectorTableObjectId::try_new(Bytes::from(vec![id; 16])).unwrap(),
            },
            cutoff,
            batch,
        )
    };
    let storage = ConnectorMvStorageRole::Result;
    for (time, count) in [(-1, 1), (0, 0), (1, 2147483648)] {
        assert!(refresh(storage, 1, time, count).is_err());
    }
    let original = digest(refresh(storage, 1, 0, 1).unwrap());
    for variant in [
        refresh(storage, 2, 0, 1),
        refresh(storage, 1, 1, 1),
        refresh(storage, 1, 0, 2),
        refresh(ConnectorMvStorageRole::AggregateState, 1, 0, 1),
    ] {
        assert_ne!(original, digest(variant.unwrap()));
    }
    let ordinary = ConnectorMetadataMaintenanceOperation::optimize_manifests(table);
    let private = |role, id| {
        digest(
            ordinary
                .clone()
                .try_with_mv_target(ConnectorMvMaintenanceTarget {
                    role,
                    object: ConnectorTableObjectId::try_new(Bytes::from(vec![id; 16])).unwrap(),
                })
                .unwrap(),
        )
    };
    let result = private(ConnectorMvStorageRole::Result, 1);
    assert_ne!(result, digest(ordinary.clone()));
    assert_ne!(result, private(ConnectorMvStorageRole::AggregateState, 1));
    assert_ne!(result, private(ConnectorMvStorageRole::Result, 2));
}
