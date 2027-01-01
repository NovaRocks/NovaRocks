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

use novarocks_cluster_types::ClusterRole;
use novarocks_fs::{
    AliyunEcsRamRoleConfig, ObjectStoreProtocol, ObjectStoreSecretMaterial, SecretValue,
    normalize_s3_endpoint,
};

use novarocks_fs::{AliyunEcsStorageScope, FileError, FileResult, ObjectStoreEndpointConfig};
mod access;
pub use access::{RoleStorage, S3Material};
pub const S3_AUTH_TYPES: &[&str] = &["DEFAULT", "IAM_ROLE", "WEB_IDENTITY", "ANONYMOUS"];

/// The canonical scopes covered by the declaration for each consumer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EcsStorageScopes {
    pub metadata: AliyunEcsStorageScope,
    pub data: AliyunEcsStorageScope,
}

impl EcsStorageScopes {
    pub fn for_role(&self, role: ClusterRole) -> &AliyunEcsStorageScope {
        match role {
            ClusterRole::Coordinator => &self.metadata,
            ClusterRole::Worker => &self.data,
        }
    }
}

/// The role's declared S3 settings. No environment or network access occurs
/// here. ECS declaration and signing share the preflighted scope objects.
pub struct S3DeploymentInput<'a> {
    pub role: ClusterRole,
    pub enabled: bool,
    pub vended: bool,
    pub rest_signing: bool,
    pub endpoint: Option<&'a str>,
    pub region: Option<&'a str>,
    pub protocol: Option<&'a str>,
    pub cross_region_access: Option<bool>,
    pub path_style_access: Option<bool>,
    pub auth_type: Option<&'a str>,
    pub iam_role: Option<&'a str>,
    pub role_session_name: Option<&'a str>,
    pub external_id: Option<&'a str>,
    pub sts_endpoint: Option<&'a str>,
    pub sts_region: Option<&'a str>,
    pub access_key: Option<&'a str>,
    pub secret_key: Option<&'a str>,
    pub session_token: Option<&'a str>,
    pub credential_source: Option<&'a str>,
    pub role_name: Option<&'a str>,
    pub ecs_scopes: Option<&'a EcsStorageScopes>,
}

/// Process-local settings for an enabled S3 filesystem. An absent endpoint
/// remains absent until the admitted connector selects an actual endpoint.
#[derive(Clone)]
pub struct S3Deployment {
    role: ClusterRole,
    endpoint: Option<String>,
    region: Option<String>,
    resolved_region: Option<novarocks_aws::Region>,
    protocol: ObjectStoreProtocol,
    cross_region_access: bool,
    path_style_access: bool,
    authority: S3DeploymentAuthority,
    pub(crate) aws: Option<std::sync::Arc<dyn novarocks_fs::AwsSigningProvider>>,
}

#[derive(Clone)]
pub enum S3DeploymentAuthority {
    /// Native OSS without a configured signing source.
    Unbound,
    DefaultChain,
    WebIdentity,
    Anonymous,
    AssumeRole {
        arn: String,
        session_name: String,
        external_id: Option<String>,
        sts_endpoint: Option<String>,
        sts_region: Option<String>,
        base: Option<ObjectStoreSecretMaterial>,
    },
    Static(ObjectStoreSecretMaterial),
    Ecs(AliyunEcsRamRoleConfig),
    Vended,
}

impl S3Deployment {
    // Design: ADR-0453 (docs/adr/ADR-0453-install-aws-storage-identities-per-role.md)
    /// Called on the role runtime before publishing the catalog. Previews
    /// only parse the declaration and never inspect AWS environment or IMDS.
    pub async fn install_storage(&mut self) -> Result<(), novarocks_aws::IdentityError> {
        use S3DeploymentAuthority as Auth;
        use novarocks_aws::{AssumeRole, AwsIdentity, Credentials, Region};

        if self.protocol != ObjectStoreProtocol::S3 {
            return Ok(());
        }
        let region = novarocks_aws::resolve_region(self.region()).await?;
        self.resolved_region = Some(region.clone());
        let identity = match &self.authority {
            Auth::DefaultChain => AwsIdentity::default_chain(region),
            Auth::WebIdentity => AwsIdentity::web_identity(region),
            Auth::AssumeRole {
                arn,
                session_name,
                external_id,
                sts_endpoint,
                sts_region,
                base,
            } => {
                let sts_region = sts_region.clone().map(Region::new).unwrap_or(region);
                let source = match base {
                    Some(keys) => AwsIdentity::fixed(Credentials::new(
                        keys.access_key_id.expose_secret(),
                        keys.access_key_secret.expose_secret(),
                        keys.session_token
                            .as_ref()
                            .map(|token| token.expose_secret().to_owned()),
                        None,
                        "S3StaticBase",
                    )),
                    None => AwsIdentity::default_chain(sts_region.clone()),
                };
                source
                    .assume_role(AssumeRole {
                        arn,
                        session_name,
                        external_id: external_id.as_deref(),
                        endpoint: sts_endpoint.as_deref(),
                        region: sts_region,
                    })
                    .await
            }
            Auth::Anonymous | Auth::Vended | Auth::Static(_) | Auth::Ecs(_) | Auth::Unbound => {
                return Ok(());
            }
        };
        self.aws = Some(std::sync::Arc::new(S3Provider(identity)));
        Ok(())
    }

    pub const fn role(&self) -> ClusterRole {
        self.role
    }

    pub fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref()
    }

    /// Only an explicit region satisfies catalog settings that require s3.region.
    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }

    pub(crate) fn signing_region(&self) -> Option<&str> {
        self.resolved_region
            .as_ref()
            .map(AsRef::as_ref)
            .or(self.region())
    }

    pub const fn protocol(&self) -> ObjectStoreProtocol {
        self.protocol
    }

    pub fn path_style_access(&self) -> bool {
        self.path_style_access
    }

    pub fn authority(&self) -> &S3DeploymentAuthority {
        &self.authority
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct S3DeploymentError {
    property: &'static str,
    reason: &'static str,
}

impl S3DeploymentError {
    fn new(property: &'static str, reason: &'static str) -> Self {
        Self { property, reason }
    }

    pub const fn property_key(self) -> &'static str {
        self.property
    }
}

impl fmt::Display for S3DeploymentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.property, self.reason)
    }
}

impl std::error::Error for S3DeploymentError {}

pub fn prepare_s3_deployment(
    input: S3DeploymentInput<'_>,
) -> Result<Option<S3Deployment>, S3DeploymentError> {
    use S3DeploymentError as Error;
    const SOURCE: &str = "s3.credential-source";
    const VENDING: &str = "iceberg.rest-catalog.vended-credentials-enabled";
    const ACCESS: &str = "s3.aws-access-key";
    const SECRET: &str = "s3.aws-secret-key";
    const TOKEN: &str = "s3.session-token";
    const ROLE: &str = "s3.role-name";
    const SCOPE: &str = "s3.metadata.scope-prefixes-file";
    const PROTOCOL: &str = "s3.storage-protocol";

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

    let first_aws = [
        ("s3.auth-type", input.auth_type),
        ("s3.iam-role", input.iam_role),
        ("s3.role-session-name", input.role_session_name),
        ("s3.external-id", input.external_id),
        ("s3.sts.endpoint", input.sts_endpoint),
        ("s3.sts.region", input.sts_region),
    ]
    .into_iter()
    .find_map(|(key, value)| value.map(|_| key));

    if !input.enabled {
        let specified = input
            .vended
            .then_some(VENDING)
            .or_else(|| input.credential_source.map(|_| SOURCE))
            .or(first_static)
            .or(first_aws)
            .or(role_setting)
            .or_else(|| input.endpoint.map(|_| "s3.endpoint"))
            .or_else(|| input.region.map(|_| "s3.region"))
            .or_else(|| input.protocol.map(|_| PROTOCOL))
            .or_else(|| input.cross_region_access.map(|_| "s3.cross-region-access"))
            .or_else(|| input.path_style_access.map(|_| "s3.path-style-access"));
        if let Some(key) = specified {
            return Err(Error::new(key, "requires fs.s3.enabled=true"));
        }
        return Ok(None);
    }

    let protocol = match input.protocol {
        None | Some("s3") => ObjectStoreProtocol::S3,
        Some("oss") => {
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
            ObjectStoreProtocol::Oss
        }
        Some(_) => return Err(Error::new(PROTOCOL, "requires s3 or oss")),
    };

    if protocol == ObjectStoreProtocol::Oss && input.cross_region_access == Some(true) {
        return Err(Error::new(
            "s3.cross-region-access",
            "requires the S3 protocol",
        ));
    }
    let auth =
        novarocks_config_value::parse_enum(input.auth_type.unwrap_or("DEFAULT"), S3_AUTH_TYPES)
            .map_err(|_| {
                Error::new(
                    "s3.auth-type",
                    "requires DEFAULT, IAM_ROLE, WEB_IDENTITY or ANONYMOUS",
                )
            })?;
    if (auth == "IAM_ROLE") != input.iam_role.is_some() {
        return Err(Error::new(
            "s3.iam-role",
            "must be set if and only if s3.auth-type=IAM_ROLE",
        ));
    }
    if matches!(auth, "WEB_IDENTITY" | "ANONYMOUS")
        && let Some(key) = first_static
            .or_else(|| input.external_id.map(|_| "s3.external-id"))
            .or_else(|| input.sts_endpoint.map(|_| "s3.sts.endpoint"))
            .or_else(|| input.sts_region.map(|_| "s3.sts.region"))
    {
        return Err(Error::new(key, "conflicts with the S3 authentication mode"));
    }
    // The REST signer consumes the AWS pair and optional role independently.
    // Neither is an object-store identity when the catalog vends file grants.
    let signing_only = input.rest_signing && input.vended;
    if auth != "DEFAULT"
        && ((input.vended && (!input.rest_signing || auth != "IAM_ROLE"))
            || input.credential_source.is_some()
            || protocol == ObjectStoreProtocol::Oss)
    {
        return Err(Error::new(
            "s3.auth-type",
            "conflicts with the selected storage authority",
        ));
    }

    let file_static = if signing_only {
        input.session_token.map(|_| TOKEN)
    } else {
        first_static
    };
    let authority = match (input.vended, input.credential_source, file_static) {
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
            S3DeploymentAuthority::Vended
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
            S3DeploymentAuthority::Ecs(credentials)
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
            let base = if static_setting.is_some() {
                let access_key_id = secret(input.access_key, ACCESS)?;
                let access_key_secret = secret(input.secret_key, SECRET)?;
                let session_token = input
                    .session_token
                    .map(|text| secret(Some(text), TOKEN))
                    .transpose()?;
                Some(ObjectStoreSecretMaterial {
                    access_key_id,
                    access_key_secret,
                    session_token,
                })
            } else {
                None
            };
            use S3DeploymentAuthority as Authority;
            match (auth, input.iam_role, base) {
                ("IAM_ROLE", Some(arn), base) => Authority::AssumeRole {
                    arn: arn.to_owned(),
                    session_name: input
                        .role_session_name
                        .unwrap_or("trino-filesystem")
                        .to_owned(),
                    external_id: input.external_id.map(str::to_owned),
                    sts_endpoint: input
                        .sts_endpoint
                        .map(normalize_s3_endpoint)
                        .transpose()
                        .map_err(|_| {
                            Error::new("s3.sts.endpoint", "requires a valid STS endpoint")
                        })?,
                    sts_region: input.sts_region.map(str::to_owned),
                    base,
                },
                ("WEB_IDENTITY", _, _) => Authority::WebIdentity,
                ("ANONYMOUS", _, _) => Authority::Anonymous,
                (_, _, Some(material)) => Authority::Static(material),
                (_, _, None) if protocol == ObjectStoreProtocol::Oss => Authority::Unbound,
                _ => Authority::DefaultChain,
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
    Ok(Some(S3Deployment {
        role: input.role,
        endpoint,
        region,
        resolved_region: None,
        protocol,
        cross_region_access: input.cross_region_access.unwrap_or(false),
        path_style_access: input.path_style_access.unwrap_or(false),
        authority,
        aws: None,
    }))
}

fn secret(input: Option<&str>, key: &'static str) -> Result<SecretValue, S3DeploymentError> {
    input
        .filter(|text| !text.trim().is_empty())
        .map(SecretValue::new)
        .ok_or(S3DeploymentError::new(
            key,
            "requires a nonempty value when configuring static S3 credentials",
        ))
}

struct S3Provider(novarocks_aws::AwsIdentity);
impl novarocks_fs::AwsSigningProvider for S3Provider {
    fn credentials(
        &self,
    ) -> futures::future::BoxFuture<'_, novarocks_fs::FileResult<ObjectStoreSecretMaterial>> {
        Box::pin(async move {
            let value = self.0.credentials().await.map_err(|error| {
                novarocks_fs::FileError::new(
                    novarocks_fs::FileErrorKind::Permission,
                    error.to_string(),
                )
            })?;
            Ok(ObjectStoreSecretMaterial {
                access_key_id: SecretValue::new(value.access_key_id()),
                access_key_secret: SecretValue::new(value.secret_access_key()),
                session_token: value.session_token().map(SecretValue::new),
            })
        })
    }
}
impl S3Deployment {
    pub fn endpoint_config(&self) -> FileResult<ObjectStoreEndpointConfig> {
        let region = self
            .signing_region()
            .ok_or_else(|| FileError::invalid("S3 region is unresolved"))?;
        let endpoint = match self.endpoint() {
            Some(endpoint) => endpoint.to_owned(),
            None => novarocks_fs::regional_s3_endpoint(region)?,
        };
        Ok(ObjectStoreEndpointConfig {
            endpoint,
            enable_path_style_access: Some(self.path_style_access()),
            protocol: self.protocol(),
            region: Some(region.to_owned()),
            retry_max_times: None,
            retry_min_delay_ms: None,
            retry_max_delay_ms: None,
            timeout_ms: None,
            io_timeout_ms: None,
        })
    }
}
