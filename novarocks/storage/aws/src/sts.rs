// SPDX-License-Identifier: Apache-2.0

use aws_config::{BehaviorVersion, sts::AssumeRoleProvider};

use crate::{AwsIdentity, IdentityError, Region, http_client};

pub struct AssumeRole<'a> {
    pub arn: &'a str,
    pub session_name: &'a str,
    pub external_id: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub region: Region,
}

impl AwsIdentity {
    /// The caller chooses the STS target separately for each service. Always
    /// inject the admitted base identity, even when that base is a chain.
    pub async fn assume_role(self, role: AssumeRole<'_>) -> Self {
        let mut config = aws_config::defaults(BehaviorVersion::latest())
            .region(role.region)
            .credentials_provider(self)
            .http_client(http_client());
        if let Some(endpoint) = role.endpoint {
            config = config.endpoint_url(endpoint);
        }
        let mut provider = AssumeRoleProvider::builder(role.arn)
            .session_name(role.session_name)
            .configure(&config.load().await);
        if let Some(external_id) = role.external_id {
            provider = provider.external_id(external_id);
        }
        Self::single(provider.build().await, IdentityError::AssumeRole)
    }
}
