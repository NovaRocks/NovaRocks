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
    IcebergS3Deployment, IcebergS3DeploymentInput, prepare_s3_deployment,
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
            rest_signing: self.security == super::super::RestSecurity::SigV4,
            endpoint: self.value("s3.endpoint"),
            region: self.value("s3.region"),
            protocol: self.value("s3.storage-protocol"),
            path_style_access: self.optional_boolean("s3.path-style-access")?,
            auth_type: self.value("s3.auth-type"),
            iam_role: self.value("s3.iam-role"),
            role_session_name: self.value("s3.role-session-name"),
            external_id: self.value("s3.external-id"),
            sts_endpoint: self.value("s3.sts.endpoint"),
            sts_region: self.value("s3.sts.region"),
            access_key: self.value("s3.aws-access-key"),
            secret_key: self.value("s3.aws-secret-key"),
            session_token: self.value("s3.session-token"),
            credential_source: self.value("s3.credential-source"),
            role_name: self.value("s3.role-name"),
            ecs_scopes: self.ecs_scopes.as_ref(),
        })
        .map_err(|error| self.connector_error(error.property_key(), error))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use novarocks_cluster_types::ClusterRole;
    use novarocks_connector_types::CatalogName;
    use novarocks_iceberg::catalog_config::IcebergS3DeploymentAuthority;

    use crate::deployment_config::{
        CatalogFiles, DeclarationRegistry, prepare_iceberg_catalog_definition,
    };

    #[test]
    fn signed_vending_keeps_the_catalog_key_out_of_both_file_clients() {
        let root = tempfile::tempdir().unwrap();
        let properties = root.path().join("lake.properties");
        fs::write(
            &properties,
            concat!(
                "connector.name=iceberg\n",
                "iceberg.catalog.type=REST\n",
                "iceberg.rest-catalog.uri=https://rest.example\n",
                "iceberg.rest-catalog.security=SIGV4\n",
                "iceberg.rest-catalog.signing-name=glue\n",
                "iceberg.rest-catalog.vended-credentials-enabled=true\n",
                "fs.s3.enabled=true\ns3.region=us-east-1\n",
                "s3.aws-access-key=catalog-key\ns3.aws-secret-key=catalog-secret\n",
            ),
        )
        .unwrap();
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare_iceberg_catalog_definition(
            registry,
            CatalogName::try_from_canonical("lake").unwrap(),
            &CatalogFiles::Trino {
                properties,
                extension: None,
            },
        )
        .unwrap();
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let local = declaration
                .resolve_role_inputs(registry, role, None, |_| unreachable!())
                .unwrap();
            let rest = local.prepare_rest().unwrap().unwrap();
            assert!(rest.access.vended_credentials_enabled());
            let storage = local.prepare_storage().unwrap().unwrap();
            assert!(matches!(
                storage.authority(),
                IcebergS3DeploymentAuthority::Vended
            ));
            assert_eq!(storage.region(), Some("us-east-1"));
        }
    }

    #[test]
    fn passes_the_frozen_scopes_to_each_local_connector() {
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
        let registry = DeclarationRegistry::trino_484().unwrap();
        let declaration = prepare_iceberg_catalog_definition(
            registry,
            CatalogName::try_from_canonical("lake").unwrap(),
            &CatalogFiles::Trino {
                properties,
                extension: Some(extension),
            },
        )
        .unwrap();

        fs::write(dir.join("data.json"), br#"["s3://warehouse/changed/"]"#).unwrap();
        for (role, prefix) in [
            (ClusterRole::Coordinator, "s3://warehouse/meta/"),
            (ClusterRole::Worker, "s3://warehouse/data/"),
        ] {
            let local = declaration
                .resolve_role_inputs(registry, role, None, |_| {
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
}
