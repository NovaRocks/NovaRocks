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

use std::fmt;
use std::path::PathBuf;

use novarocks_fs::is_object_store_location_parse_only;

use super::{
    DeploymentSensitivity, IcebergCatalogConfiguration, IcebergCatalogKind, IcebergDeploymentText,
    IcebergS3Deployment, IcebergS3DeploymentAuthority, normalize_warehouse_location,
};

const WAREHOUSE: &str = "iceberg.catalog.warehouse";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergHadoopDeploymentError {
    MissingWarehouse,
    InvalidWarehouse,
    MissingStorageAuthority,
}

impl IcebergHadoopDeploymentError {
    pub const fn property_key(self) -> &'static str {
        match self {
            Self::MissingWarehouse | Self::InvalidWarehouse => WAREHOUSE,
            Self::MissingStorageAuthority => "fs.s3.enabled",
        }
    }
}

impl fmt::Display for IcebergHadoopDeploymentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingWarehouse => "Iceberg Hadoop catalog requires a nonempty warehouse",
            Self::InvalidWarehouse => "Unsupported Iceberg Hadoop warehouse location",
            Self::MissingStorageAuthority => {
                "Iceberg Hadoop object-store warehouse requires its own admitted S3 authority"
            }
        })
    }
}

impl std::error::Error for IcebergHadoopDeploymentError {}

/// Normalize the warehouse without creating directories or opening a Provider.
/// Workspace I/O is taken later by the generation's original file I/O owner.
pub fn prepare_hadoop_deployment_configuration(
    warehouse: Option<IcebergDeploymentText<'_>>,
    storage: Option<&IcebergS3Deployment>,
) -> Result<IcebergCatalogConfiguration, IcebergHadoopDeploymentError> {
    use IcebergHadoopDeploymentError as Error;
    let warehouse = warehouse
        .filter(|text| !text.value.trim().is_empty())
        .ok_or(Error::MissingWarehouse)?;
    let object_store = is_object_store_location_parse_only(warehouse.value)
        .map_err(|_| Error::InvalidWarehouse)?;
    let (warehouse_uri, warehouse_path) = if object_store {
        let authority = storage.map(IcebergS3Deployment::authority);
        if !matches!(
            authority,
            Some(IcebergS3DeploymentAuthority::Static(_) | IcebergS3DeploymentAuthority::Ecs(_))
        ) {
            return Err(Error::MissingStorageAuthority);
        }
        (
            warehouse.value.to_owned(),
            PathBuf::from("/__novarocks_hadoop_object_store_has_no_local_warehouse__"),
        )
    } else {
        normalize_warehouse_location(warehouse.value).map_err(|_| Error::InvalidWarehouse)?
    };
    let properties = vec![
        ("iceberg.catalog.type".into(), "hadoop".into()),
        (WAREHOUSE.into(), warehouse_uri.clone()),
        ("type".into(), "iceberg".into()),
    ];
    Ok(IcebergCatalogConfiguration {
        kind: IcebergCatalogKind::Hadoop,
        warehouse_uri,
        rest_uri: None,
        hms_uris: None,
        properties,
        object_store_config: None,
        warehouse_path,
        write: Default::default(),
        read: Default::default(),
        add_files_enabled: false,
        maintenance: Default::default(),
        session: Default::default(),
        deployment_sensitivity: DeploymentSensitivity {
            uri: false,
            warehouse: warehouse.sensitive,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preparing_the_hadoop_warehouse_does_not_create_directories() {
        let root = tempfile::tempdir().unwrap();
        let location = root.path().join("private-warehouse");
        let result = prepare_hadoop_deployment_configuration(
            Some(IcebergDeploymentText {
                value: location.to_str().unwrap(),
                sensitive: true,
            }),
            None,
        )
        .unwrap();
        assert_eq!(result.warehouse_path, location);
        assert!(!location.exists());
        assert!(!format!("{result:?}").contains("private-warehouse"));
    }

    #[test]
    fn never_opens_an_unbound_object_store_warehouse() {
        let result = prepare_hadoop_deployment_configuration(
            Some(IcebergDeploymentText {
                value: "s3://example-bucket/root",
                sensitive: false,
            }),
            None,
        );
        assert_eq!(
            result.err(),
            Some(IcebergHadoopDeploymentError::MissingStorageAuthority)
        );
    }

    #[test]
    fn a_decoded_catalog_name_is_one_cache_component() {
        let root = std::env::temp_dir().join("novarocks_iceberg_cache");
        let path = super::super::object_store_cache_directory("region/north");
        assert_eq!(path.parent(), Some(root.as_path()));
        assert_ne!(path, super::super::object_store_cache_directory("region"));
    }
}
