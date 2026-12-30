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

// The SDK token-file provider does not expose an independent STS endpoint.
// Use the same SDK operation with the service-specific endpoint when supplied.
#[derive(Debug)]
struct TokenFile(aws_sdk_sts::Client);

impl AwsIdentity {
    pub fn web_identity_at(region: Region, endpoint: Option<&str>) -> Self {
        let Some(endpoint) = endpoint else {
            return Self::web_identity(region);
        };
        let config = aws_sdk_sts::Config::builder()
            .behavior_version_latest()
            .region(region)
            .endpoint_url(endpoint)
            .http_client(http_client())
            .build();
        Self::single(
            TokenFile(aws_sdk_sts::Client::from_conf(config)),
            IdentityError::WebIdentity,
        )
    }
}

impl aws_credential_types::provider::ProvideCredentials for TokenFile {
    fn provide_credentials<'a>(
        &'a self,
    ) -> aws_credential_types::provider::future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        use aws_credential_types::provider::{error::CredentialsError, future};
        future::ProvideCredentials::new(async move {
            let failed = || CredentialsError::provider_error(IdentityError::WebIdentity);
            let path = std::env::var_os("AWS_WEB_IDENTITY_TOKEN_FILE").ok_or_else(failed)?;
            let token = tokio::fs::read_to_string(path)
                .await
                .map_err(|_| failed())?;
            let role = std::env::var("AWS_ROLE_ARN").map_err(|_| failed())?;
            let session = std::env::var("AWS_ROLE_SESSION_NAME")
                .unwrap_or_else(|_| format!("aws-sdk-rust-{}", std::process::id()));
            let result = self
                .0
                .assume_role_with_web_identity()
                .role_arn(role)
                .web_identity_token(token)
                .role_session_name(session)
                .send()
                .await
                .map_err(|_| failed())?;
            let credentials = result.credentials().ok_or_else(failed)?;
            let expiration =
                std::time::SystemTime::try_from(*credentials.expiration()).map_err(|_| failed())?;
            Ok(crate::Credentials::new(
                credentials.access_key_id(),
                credentials.secret_access_key(),
                Some(credentials.session_token().to_owned()),
                Some(expiration),
                "WebIdentityToken",
            ))
        })
    }
}
