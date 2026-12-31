// SPDX-License-Identifier: Apache-2.0
//! Role-local REST client settings. The S3 file identity has its own lifetime.

use novarocks_aws::{AssumeRole, AwsIdentity, Credentials, Region};
use novarocks_fs::SecretValue;
use std::sync::Arc;
use tokio::sync::OnceCell;

use super::IcebergRestDeploymentAccess;
use super::declarations::{
    DEFAULT_SIGNING_NAME, REST_MAX_RETRIES, REST_SECURITY, REST_SERVER_LOCATION, REST_SIGNING_NAME,
    RestSecurity,
};

pub(crate) struct RestSigning {
    pub(crate) name: String,
    pub(crate) region: String,
    keys: Option<Credentials>,
    role: Option<String>,
    external_id: Option<SecretValue>,
    sts_region: Option<String>,
    endpoint: Option<String>,
    identity: OnceCell<AwsIdentity>,
}

impl IcebergRestDeploymentAccess {
    pub fn configure_client<'a>(
        &mut self,
        security: RestSecurity,
        get: impl Fn(&str) -> Option<&'a str>,
    ) -> Result<(), (&'static str, &'static str)> {
        self.server_location = get(REST_SERVER_LOCATION)
            .map(novarocks_config_value::parse_boolean)
            .transpose()
            .map_err(|_| (REST_SERVER_LOCATION, "requires true or false"))?
            .unwrap_or(false);
        if self.role() != novarocks_cluster_types::ClusterRole::Coordinator
            && !self.vended_credentials_enabled()
        {
            return Ok(());
        }
        self.max_retries = get(REST_MAX_RETRIES)
            .unwrap_or("5")
            .parse::<i32>()
            .ok()
            .filter(|v| *v > 0)
            .ok_or((REST_MAX_RETRIES, "requires a positive integer"))?
            as u32;
        if security != RestSecurity::SigV4 {
            return Ok(());
        }
        if self.vended_credentials_enabled() {
            return Err((
                REST_SECURITY,
                "SIGV4 with vended credentials is not supported",
            ));
        }
        let region = get("s3.region")
            .filter(|v| !v.is_empty())
            .ok_or(("s3.region", "required by REST SIGV4"))?;
        let keys = match (get("s3.aws-access-key"), get("s3.aws-secret-key")) {
            (Some(id), Some(secret)) if !id.is_empty() && !secret.is_empty() => {
                Some(Credentials::new(id, secret, None, None, "iceberg-rest"))
            }
            (None, None) => None,
            _ => return Err(("s3.aws-access-key", "requires a complete AWS key pair")),
        };
        self.signing = Some(Arc::new(RestSigning {
            name: get(REST_SIGNING_NAME)
                .unwrap_or(DEFAULT_SIGNING_NAME)
                .to_owned(),
            region: region.to_owned(),
            keys,
            role: get("s3.iam-role").map(str::to_owned),
            external_id: get("s3.external-id").map(SecretValue::new),
            sts_region: get("s3.sts.region").map(str::to_owned),
            endpoint: get("s3.sts.endpoint").map(str::to_owned),
            identity: OnceCell::new(),
        }));
        Ok(())
    }
}

impl RestSigning {
    // Cache only the provider. Every attempt asks it for current credentials.
    pub(crate) async fn identity(&self) -> &AwsIdentity {
        self.identity
            .get_or_init(|| async {
                let region = if self.role.is_some() {
                    self.sts_region.as_ref().unwrap_or(&self.region)
                } else {
                    &self.region
                };
                let region = Region::new(region.clone());
                let base = match &self.keys {
                    Some(keys) => AwsIdentity::fixed(keys.clone()),
                    None => AwsIdentity::default_chain(region.clone()),
                };
                let Some(arn) = self.role.as_deref() else {
                    return base;
                };
                base.assume_role(AssumeRole {
                    arn,
                    session_name: "trino-iceberg-rest-catalog",
                    external_id: self.external_id.as_ref().map(SecretValue::expose_secret),
                    endpoint: self.endpoint.as_deref(),
                    region,
                })
                .await
            })
            .await
    }
}
