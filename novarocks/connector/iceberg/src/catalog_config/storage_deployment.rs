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

use novarocks_fs::{
    AliyunEcsRamRoleConfig, ObjectStoreProtocol, ObjectStoreSecretMaterial, SecretValue,
    normalize_s3_endpoint,
};
use novarocks_types::ClusterRole;

use super::IcebergEcsStorageScopes;

/// The role's declared S3 settings. No environment or network access occurs
/// here. ECS declaration and signing share the preflighted scope objects.
pub struct IcebergS3DeploymentInput<'a> {
    pub role: ClusterRole,
    pub enabled: bool,
    pub vended: bool,
    pub endpoint: Option<&'a str>,
    pub region: Option<&'a str>,
    pub protocol: Option<&'a str>,
    pub oss_conditional_create: Option<bool>,
    pub path_style_access: Option<bool>,
    pub access_key: Option<&'a str>,
    pub secret_key: Option<&'a str>,
    pub session_token: Option<&'a str>,
    pub credential_source: Option<&'a str>,
    pub role_name: Option<&'a str>,
    pub ecs_scopes: Option<&'a IcebergEcsStorageScopes>,
}

/// Process-local settings for an enabled S3 filesystem. An absent endpoint
/// remains absent until the admitted provider selects an actual endpoint.
#[derive(Clone)]
pub struct IcebergS3Deployment {
    role: ClusterRole,
    endpoint: Option<String>,
    region: Option<String>,
    protocol: ObjectStoreProtocol,
    path_style_access: bool,
    authority: IcebergS3DeploymentAuthority,
}

#[derive(Clone)]
pub enum IcebergS3DeploymentAuthority {
    /// The filesystem is enabled but has no admitted credential source.
    Unbound,
    Static(ObjectStoreSecretMaterial),
    Ecs(AliyunEcsRamRoleConfig),
    Vended,
}

impl IcebergS3Deployment {
    pub const fn role(&self) -> ClusterRole {
        self.role
    }

    pub fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref()
    }

    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }

    pub const fn protocol(&self) -> ObjectStoreProtocol {
        self.protocol
    }

    pub fn path_style_access(&self) -> bool {
        self.path_style_access
    }

    pub fn authority(&self) -> &IcebergS3DeploymentAuthority {
        &self.authority
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergS3DeploymentError {
    property: &'static str,
    reason: &'static str,
}

impl IcebergS3DeploymentError {
    fn new(property: &'static str, reason: &'static str) -> Self {
        Self { property, reason }
    }

    pub const fn property_key(self) -> &'static str {
        self.property
    }
}

impl fmt::Display for IcebergS3DeploymentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.property, self.reason)
    }
}

impl std::error::Error for IcebergS3DeploymentError {}

pub fn prepare_s3_deployment(
    input: IcebergS3DeploymentInput<'_>,
) -> Result<Option<IcebergS3Deployment>, IcebergS3DeploymentError> {
    use IcebergS3DeploymentError as Error;
    const SOURCE: &str = "s3.credential-source";
    const VENDING: &str = "iceberg.rest-catalog.vended-credentials-enabled";
    const ACCESS: &str = "s3.aws-access-key";
    const SECRET: &str = "s3.aws-secret-key";
    const TOKEN: &str = "s3.session-token";
    const ROLE: &str = "s3.role-name";
    const SCOPE: &str = "s3.metadata.scope-prefixes-file";
    const PROTOCOL: &str = "s3.storage-protocol";
    const CONDITIONAL: &str = "s3.oss.conditional-create.enabled";

    let first_static = [
        (ACCESS, input.access_key),
        (SECRET, input.secret_key),
        (TOKEN, input.session_token),
    ]
    .into_iter()
    .find_map(|(key, value)| value.map(|_| key));
    let role_setting = input
        .role_name
        .map(|_| ROLE)
        .or_else(|| input.ecs_scopes.map(|_| SCOPE));

    if !input.enabled {
        let specified = input
            .vended
            .then_some(VENDING)
            .or_else(|| input.credential_source.map(|_| SOURCE))
            .or(first_static)
            .or(role_setting)
            .or_else(|| input.endpoint.map(|_| "s3.endpoint"))
            .or_else(|| input.region.map(|_| "s3.region"))
            .or_else(|| input.protocol.map(|_| PROTOCOL))
            .or_else(|| input.oss_conditional_create.map(|_| CONDITIONAL))
            .or_else(|| input.path_style_access.map(|_| "s3.path-style-access"));
        if let Some(key) = specified {
            return Err(Error::new(key, "requires fs.s3.enabled=true"));
        }
        return Ok(None);
    }

    let protocol = match (input.protocol, input.oss_conditional_create) {
        (None | Some("s3"), None) => ObjectStoreProtocol::S3,
        (None | Some("s3"), Some(_)) => {
            return Err(Error::new(CONDITIONAL, "requires s3.storage-protocol=oss"));
        }
        (Some("oss"), declared) => {
            if input.endpoint.is_none() {
                return Err(Error::new(
                    "s3.endpoint",
                    "OSS storage requires an explicit endpoint",
                ));
            }
            if input.region.is_none() {
                return Err(Error::new(
                    "s3.region",
                    "OSS storage requires an explicit region",
                ));
            }
            ObjectStoreProtocol::Oss {
                conditional_create: declared.unwrap_or(false),
            }
        }
        (Some(_), _) => return Err(Error::new(PROTOCOL, "requires s3 or oss")),
    };

    let authority = match (input.vended, input.credential_source, first_static) {
        (true, Some(_), _) | (true, None, Some(_)) => {
            return Err(Error::new(
                VENDING,
                "conflicts with explicit local S3 credentials",
            ));
        }
        (true, None, None) => {
            if let Some(key) = role_setting {
                return Err(Error::new(key, "conflicts with REST credential vending"));
            }
            IcebergS3DeploymentAuthority::Vended
        }
        (false, Some("aliyun-ecs-ram-role"), None) => {
            let role_name = input
                .role_name
                .ok_or(Error::new(ROLE, "requires a role name"))?;
            let scope = input
                .ecs_scopes
                .ok_or(Error::new(
                    SCOPE,
                    "requires both frozen metadata and data scopes",
                ))?
                .for_role(input.role)
                .clone();
            let credentials = AliyunEcsRamRoleConfig::with_scope(role_name, scope)
                .map_err(|_| Error::new(ROLE, "requires a valid ECS RAM role name"))?;
            IcebergS3DeploymentAuthority::Ecs(credentials)
        }
        (false, Some("aliyun-ecs-ram-role"), Some(key)) => {
            return Err(Error::new(key, "conflicts with the ECS RAM role"));
        }
        (false, Some(_), _) => {
            return Err(Error::new(SOURCE, "only supports aliyun-ecs-ram-role"));
        }
        (false, None, static_setting) => {
            if let Some(key) = role_setting {
                return Err(Error::new(
                    key,
                    "requires s3.credential-source=aliyun-ecs-ram-role",
                ));
            }
            if static_setting.is_some() {
                let access_key_id = secret(input.access_key, ACCESS)?;
                let access_key_secret = secret(input.secret_key, SECRET)?;
                let session_token = input
                    .session_token
                    .map(|text| secret(Some(text), TOKEN))
                    .transpose()?;
                IcebergS3DeploymentAuthority::Static(ObjectStoreSecretMaterial {
                    access_key_id,
                    access_key_secret,
                    session_token,
                })
            } else {
                IcebergS3DeploymentAuthority::Unbound
            }
        }
    };
    let endpoint = input
        .endpoint
        .map(normalize_s3_endpoint)
        .transpose()
        .map_err(|_| {
            Error::new(
                "s3.endpoint",
                "requires a valid HTTP or HTTPS endpoint without credentials",
            )
        })?;
    let region = input
        .region
        .map(|value| {
            if value.trim().is_empty() {
                Err(Error::new("s3.region", "requires a nonempty region"))
            } else {
                Ok(value.to_owned())
            }
        })
        .transpose()?;
    Ok(Some(IcebergS3Deployment {
        role: input.role,
        endpoint,
        region,
        protocol,
        path_style_access: input.path_style_access.unwrap_or(false),
        authority,
    }))
}

fn secret(input: Option<&str>, key: &'static str) -> Result<SecretValue, IcebergS3DeploymentError> {
    input
        .filter(|text| !text.trim().is_empty())
        .map(SecretValue::new)
        .ok_or(IcebergS3DeploymentError::new(
            key,
            "requires a nonempty value when configuring static S3 credentials",
        ))
}

#[cfg(test)]
mod tests {
    use novarocks_fs::AliyunEcsStorageScope;

    use super::*;

    fn inputs() -> IcebergS3DeploymentInput<'static> {
        IcebergS3DeploymentInput {
            role: ClusterRole::Fe,
            enabled: true,
            vended: false,
            endpoint: None,
            region: None,
            path_style_access: None,
            protocol: None,
            oss_conditional_create: None,
            access_key: None,
            secret_key: None,
            session_token: None,
            credential_source: None,
            role_name: None,
            ecs_scopes: None,
        }
    }

    #[test]
    fn admits_a_static_pair_without_inventing_an_endpoint() {
        let local = prepare_s3_deployment(IcebergS3DeploymentInput {
            access_key: Some("configured-access"),
            secret_key: Some("configured-secret"),
            session_token: Some("configured-session"),
            region: Some("us-west-2"),
            ..inputs()
        })
        .unwrap()
        .unwrap();
        assert_eq!(local.endpoint(), None);
        assert_eq!(local.region(), Some("us-west-2"));
        assert!(!local.path_style_access());
        let IcebergS3DeploymentAuthority::Static(key) = local.authority() else {
            panic!("expected the configured static pair");
        };
        assert_eq!(key.access_key_id.expose_secret(), "configured-access");
        assert_eq!(
            key.session_token.as_ref().unwrap().expose_secret(),
            "configured-session"
        );
    }

    #[test]
    fn rejects_partial_static_credentials_and_conflicting_sources() {
        for (input, key) in [
            (
                IcebergS3DeploymentInput {
                    access_key: Some("private-access"),
                    ..inputs()
                },
                "s3.aws-secret-key",
            ),
            (
                IcebergS3DeploymentInput {
                    vended: true,
                    access_key: Some("private-access"),
                    ..inputs()
                },
                "iceberg.rest-catalog.vended-credentials-enabled",
            ),
            (
                IcebergS3DeploymentInput {
                    credential_source: Some("aliyun-ecs-ram-role"),
                    secret_key: Some("private-secret"),
                    ..inputs()
                },
                "s3.aws-secret-key",
            ),
        ] {
            let error = prepare_s3_deployment(input).err().unwrap();
            assert_eq!(error.property_key(), key);
            assert!(!error.to_string().contains("private-"));
        }
    }

    #[test]
    fn binds_only_the_frozen_scope_for_the_local_role() {
        let scopes = IcebergEcsStorageScopes {
            metadata: AliyunEcsStorageScope::try_new(&["s3://bucket/metadata/".into()]).unwrap(),
            data: AliyunEcsStorageScope::try_new(&["s3://bucket/data/".into()]).unwrap(),
        };
        for role in [ClusterRole::Fe, ClusterRole::Be] {
            let deployment = prepare_s3_deployment(IcebergS3DeploymentInput {
                role,
                credential_source: Some("aliyun-ecs-ram-role"),
                role_name: Some("test-role"),
                ecs_scopes: Some(&scopes),
                ..inputs()
            })
            .unwrap()
            .unwrap();
            let IcebergS3DeploymentAuthority::Ecs(ecs) = deployment.authority() else {
                panic!("expected the configured ECS role");
            };
            assert_eq!(ecs.scope_prefixes(), scopes.for_role(role).prefixes());
        }
    }
}
