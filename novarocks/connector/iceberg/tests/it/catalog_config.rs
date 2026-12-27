// SPDX-License-Identifier: Apache-2.0

use novarocks_iceberg::catalog_config::{
    IcebergCatalogDeploymentSettings, IcebergCatalogMaintenanceConfig, IcebergDeploymentText,
    REFRESH_MAX_SNAPSHOTS, REFRESH_SNAPSHOT_RETENTION, prepare_rest_deployment_configuration,
};

#[test]
fn refresh_expiry_validates_properties_and_deployment_at_load_time() {
    let defaults = IcebergCatalogMaintenanceConfig::from_properties(&[]).unwrap();
    assert_eq!(defaults.refresh_snapshot_retention_ms, 14_400_000);
    assert_eq!(defaults.refresh_max_snapshots_to_expire, 200);
    for (duration, batch, expected) in [
        ("0s", "0", Some((0, 0))),
        ("499us", "2147483647", Some((0, 2147483647))),
        ("500us", "1", Some((1, 1))),
        ("4h", "200", Some((14400000, 200))),
        ("-1s", "1", None),
        ("4h", "-1", None),
        ("4h", "2147483648", None),
        ("1day", "0", None),
        ("9223372036854777856ms", "1", None),
    ] {
        let properties = [
            (REFRESH_SNAPSHOT_RETENTION.into(), duration.into()),
            (REFRESH_MAX_SNAPSHOTS.into(), batch.into()),
        ];
        let project = |cfg: IcebergCatalogMaintenanceConfig| {
            (
                cfg.refresh_snapshot_retention_ms,
                cfg.refresh_max_snapshots_to_expire,
            )
        };
        assert_eq!(
            IcebergCatalogMaintenanceConfig::from_properties(&properties)
                .ok()
                .map(project),
            expected,
            "{duration} {batch}"
        );
        let mut config = prepare_rest_deployment_configuration(
            IcebergDeploymentText {
                value: "https://lake.example",
                sensitive: false,
            },
            None,
        )
        .unwrap();
        let before = config.session_defaults();
        let result = config.apply_deployment_settings(IcebergCatalogDeploymentSettings {
            refresh_snapshot_retention: Some(duration),
            refresh_max_snapshots_to_expire: Some(batch),
            ..Default::default()
        });
        assert_eq!(
            result.ok().map(|_| project(config.maintenance)),
            expected,
            "{duration} {batch}"
        );
        assert_eq!(before, config.session_defaults());
    }
}
