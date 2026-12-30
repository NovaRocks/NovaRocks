// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_fs::SecretValue;

#[derive(Clone)]
pub(crate) struct GlueSettings {
    pub catalog_id: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub sts_region: Option<String>,
    pub sts_endpoint: Option<String>,
    pub web_identity: bool,
    pub role: Option<String>,
    pub external_id: Option<SecretValue>,
    pub keys: Option<(SecretValue, SecretValue)>,
    pub connections: usize,
    pub attempts: u32,
    pub skip_archive: bool,
    pub cache_metadata: bool,
    pub parallelism: usize,
    pub unique_location: bool,
    pub warehouse: Option<String>,
}

pub fn prepare_glue_deployment_configuration<'a>(
    input: impl Fn(&'static str) -> Option<IcebergDeploymentText<'a>>,
) -> Result<IcebergCatalogConfiguration, &'static str> {
    let text = |key| input(key).map(|v| v.value.to_owned());
    let secret = |key| input(key).map(|v| SecretValue::new(v.value));
    let boolean = |key, default| {
        input(key).map_or(Ok(default), |v| {
            novarocks_config_value::parse_boolean(v.value).map_err(|_| key)
        })
    };
    let integer = |key, default, minimum| {
        input(key).map_or(Ok(default), |v| {
            v.value
                .parse::<i32>()
                .ok()
                .filter(|n| *n >= minimum)
                .ok_or(key)
        })
    };
    let endpoint = |key| {
        text(key)
            .map(|s| {
                let url = url::Url::parse(&s).map_err(|_| key)?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                    || url.query().is_some()
                {
                    return Err(key);
                }
                Ok(s)
            })
            .transpose()
    };
    let region = text("hive.metastore.glue.region");
    let glue_endpoint = endpoint("hive.metastore.glue.endpoint-url")?;
    if glue_endpoint.is_some() && region.is_none() {
        return Err("hive.metastore.glue.region");
    }
    // Both the pinned region provider and the implicit SDK provider use
    // the default AWS region chain in 484. Resolution occurs at installation.
    boolean("hive.metastore.glue.pin-client-to-current-region", false)?;
    let sts_region = text("hive.metastore.glue.sts.region");
    let sts_endpoint =
        endpoint("hive.metastore.glue.sts.endpoint")?.filter(|_| sts_region.is_some());
    let warehouse = input("hive.metastore.glue.default-warehouse-dir");
    let settings = GlueSettings {
        catalog_id: text("hive.metastore.glue.catalogid"),
        region,
        endpoint: glue_endpoint,
        sts_region,
        sts_endpoint,
        web_identity: boolean(
            "hive.metastore.glue.use-web-identity-token-credentials-provider",
            false,
        )?,
        role: text("hive.metastore.glue.iam-role"),
        external_id: secret("hive.metastore.glue.external-id"),
        keys: secret("hive.metastore.glue.aws-access-key")
            .zip(secret("hive.metastore.glue.aws-secret-key")),
        connections: integer("hive.metastore.glue.max-connections", 30, 1)? as usize,
        attempts: integer("hive.metastore.glue.max-error-retries", 10, 0)? as u32,
        skip_archive: boolean("hive.metastore.glue.skip-archive", true)?,
        cache_metadata: boolean("iceberg.glue.cache-table-metadata", true)?,
        parallelism: integer("iceberg.metadata.parallelism", 8, 1)? as usize,
        unique_location: boolean("iceberg.unique-table-location", true)?,
        warehouse: warehouse.as_ref().map(|v| v.value.to_owned()),
    };
    let properties = HashMap::from([
        ("type".to_owned(), "iceberg".to_owned()),
        ("iceberg.catalog.type".to_owned(), "glue".to_owned()),
    ]);
    let invalid = |_: String| "iceberg.catalog.type";
    Ok(IcebergCatalogConfiguration {
        kind: IcebergCatalogKind::Glue,
        warehouse_uri: settings.warehouse.clone().unwrap_or_default(),
        glue: Some(settings),
        table_defaults: Default::default(),
        rest_uri: None,
        hms_uris: None,
        properties: sorted_properties(&properties),
        object_store_config: None,
        write: IcebergCatalogWriteConfig::parse(&properties).map_err(invalid)?,
        read: IcebergCatalogReadConfig::parse(&properties)
            .map_err(invalid)?
            .0,
        manifest_reads: IcebergCatalogManifestReadConfig::parse(&properties).map_err(invalid)?,
        add_files_enabled: false,
        register_table_enabled: false,
        maintenance: IcebergCatalogMaintenanceConfig::parse(&properties).map_err(invalid)?,
        session: IcebergCatalogSessionConfig::parse(&properties).map_err(invalid)?,
        deployment_sensitivity: DeploymentSensitivity {
            uri: false,
            warehouse: warehouse.is_some_and(|v| v.sensitive),
        },
    })
}
