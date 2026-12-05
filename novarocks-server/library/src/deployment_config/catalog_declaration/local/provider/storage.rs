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

use anyhow::Result;
use novarocks_iceberg::catalog_config::{
    IcebergCatalogConfiguration, IcebergCatalogKind, IcebergS3Deployment, IcebergS3DeploymentInput,
    prepare_hadoop_deployment_configuration, prepare_s3_deployment,
};

use super::IcebergRoleInputs;

impl IcebergRoleInputs {
    /// Prepare only the active local filesystem. A different role may have
    /// selected a different filesystem through a shared template.
    pub fn prepare_storage(&self) -> Result<Option<IcebergS3Deployment>> {
        if !self.s3_enabled {
            return Ok(None);
        }
        prepare_s3_deployment(IcebergS3DeploymentInput {
            role: self.role,
            enabled: self.s3_enabled,
            vended: self.vended,
            endpoint: self.value("s3.endpoint"),
            region: self.value("s3.region"),
            protocol: self.value("s3.storage-protocol"),
            oss_conditional_create: self.optional_boolean("s3.oss.conditional-create.enabled")?,
            path_style_access: self.optional_boolean("s3.path-style-access")?,
            access_key: self.value("s3.aws-access-key"),
            secret_key: self.value("s3.aws-secret-key"),
            session_token: self.value("s3.session-token"),
            credential_source: self.value("s3.credential-source"),
            role_name: self.value("s3.role-name"),
            ecs_scopes: self.ecs_scopes.as_ref(),
        })
        .map_err(|error| self.provider_error(error.property_key(), error))
    }

    /// Keep the validated warehouse and its local authority together before
    /// any directory creation or Provider startup.
    pub fn prepare_hadoop(
        &self,
    ) -> Result<Option<(IcebergCatalogConfiguration, Option<IcebergS3Deployment>)>> {
        if self.kind != IcebergCatalogKind::Hadoop {
            return Ok(None);
        }
        let storage = self.prepare_storage()?;
        let mut configuration = prepare_hadoop_deployment_configuration(
            self.for_provider("iceberg.catalog.warehouse"),
            storage.as_ref(),
        )
        .map_err(|error| self.provider_error(error.property_key(), error))?;
        self.apply_settings(&mut configuration)?;
        Ok(Some((configuration, storage)))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use novarocks_connector_contract::ConnectorInstanceId;
    use novarocks_iceberg::catalog_config::IcebergS3DeploymentAuthority;
    use novarocks_types::ClusterRole;

    use crate::deployment_config::{
        CatalogFiles, DeclarationRegistry, prepare_iceberg_catalog_definition,
    };

    #[test]
    fn passes_the_frozen_scopes_to_each_local_provider() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let properties = dir.join("lake.properties");
        let extension = dir.join("extension.properties");
        fs::write(
            &properties,
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=REST\n",
                "iceberg.rest-catalog.uri=http://rest.example\n",
                "fs.s3.enabled=true\n",
            ),
        )
        .unwrap();
        fs::write(
            &extension,
            concat!(
                "s3.credential-source=aliyun-ecs-ram-role\n",
                "s3.role-name=lake-role\n",
                "s3.metadata.scope-prefixes-file=metadata.json\n",
                "s3.data.scope-prefixes-file=data.json\n",
            ),
        )
        .unwrap();
        fs::write(dir.join("metadata.json"), br#"["s3://warehouse/meta/"]"#).unwrap();
        fs::write(dir.join("data.json"), br#"["s3://warehouse/data/"]"#).unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
        let declaration = prepare_iceberg_catalog_definition(
            &registry,
            ConnectorInstanceId::try_from_canonical("lake").unwrap(),
            &CatalogFiles::Trino {
                properties,
                extension: Some(extension),
            },
        )
        .unwrap();

        fs::write(dir.join("data.json"), br#"["s3://warehouse/changed/"]"#).unwrap();
        for (role, prefix) in [
            (ClusterRole::Fe, "s3://warehouse/meta/"),
            (ClusterRole::Be, "s3://warehouse/data/"),
        ] {
            let local = declaration
                .resolve_role_inputs(&registry, role, None, |_| {
                    panic!("literal properties must not resolve environment")
                })
                .unwrap();
            let storage = local.prepare_storage().unwrap().unwrap();
            let IcebergS3DeploymentAuthority::Ecs(role) = storage.authority() else {
                panic!("expected the role-local ECS authority");
            };
            assert_eq!(role.scope_prefixes()[0].as_str(), prefix);
        }
    }

    #[test]
    fn prepares_the_proprietary_hadoop_directory_without_creating_it() {
        let root = tempfile::tempdir().unwrap();
        let warehouse = root.path().join("warehouse");
        let properties = root.path().join("lake.properties");
        fs::write(
            &properties,
            format!(
                "connector.name=iceberg\niceberg.catalog.type=hadoop\niceberg.catalog.warehouse={}\n",
                warehouse.display()
            ),
        ).unwrap();
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
        let declaration = prepare_iceberg_catalog_definition(
            &registry,
            ConnectorInstanceId::try_from_canonical("lake").unwrap(),
            &CatalogFiles::NovaRocks { properties },
        )
        .unwrap();
        let local = declaration
            .resolve_role_inputs(&registry, ClusterRole::Fe, None, |_| {
                panic!("literal properties must not resolve environment")
            })
            .unwrap();
        let (prepared, storage) = local.prepare_hadoop().unwrap().unwrap();
        assert!(storage.is_none());
        assert_eq!(prepared.warehouse_path, warehouse);
        assert!(!warehouse.exists());
    }
}
