// SPDX-License-Identifier: Apache-2.0

//! Process-local AWS credential providers. No catalog or query state lives here.

mod identity;
mod region;
mod sts;

pub use aws_credential_types::Credentials;
pub use aws_types::region::Region;
pub use identity::{AwsIdentity, IdentityError};
pub use region::resolve_region;
pub use sts::AssumeRole;

use aws_config::{BehaviorVersion, provider_config::ProviderConfig};
use aws_smithy_http_client::{
    Builder,
    tls::{self, rustls_provider::CryptoMode},
};

/// Use the same rustls provider as RPC and HTTP security. Enabling the SDK's
/// default HTTPS client would enable a second process-wide crypto provider.
pub fn http_client() -> aws_sdk_sts::config::SharedHttpClient {
    Builder::new()
        .tls_provider(tls::Provider::Rustls(CryptoMode::Ring))
        .build_https()
}

fn config(region: Option<Region>) -> ProviderConfig {
    ProviderConfig::without_region()
        .with_behavior_version(Some(BehaviorVersion::latest()))
        .with_http_client(http_client())
        .with_region(region)
}
