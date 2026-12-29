// SPDX-License-Identifier: Apache-2.0

use std::{
    fmt,
    sync::Arc,
    time::{Duration, SystemTime},
};

use aws_config::{
    ecs::EcsCredentialsProvider, environment::EnvironmentVariableCredentialsProvider,
    imds::credentials::ImdsCredentialsProvider, profile::ProfileFileCredentialsProvider,
    web_identity_token::WebIdentityTokenCredentialsProvider,
};
use aws_credential_types::provider::{
    ProvideCredentials, SharedCredentialsProvider, error::CredentialsError, future,
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use tokio::sync::Mutex;

use crate::{Credentials, Region, config};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityError {
    Region,
    Lookup,
    WebIdentity,
    AssumeRole,
    Refresh,
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Region => "AWS region is unavailable",
            Self::Lookup => "AWS credential lookup failed",
            Self::WebIdentity => "AWS web identity exchange failed",
            Self::AssumeRole => "AWS STS AssumeRole failed",
            Self::Refresh => "AWS credential refresh failed",
        })
    }
}
impl std::error::Error for IdentityError {}

type Load = Shared<BoxFuture<'static, Result<(usize, Credentials), IdentityError>>>;

#[derive(Default)]
struct State {
    current: Option<(usize, Credentials)>,
    loading: Option<Load>,
}

struct Source {
    providers: Vec<SharedCredentialsProvider>,
    failure: IdentityError,
    state: Mutex<State>,
}

/// Each installation owns its chain. Only a successful first lookup chooses
/// a provider. Subsequent service failures cannot change the principal.
#[derive(Clone)]
pub struct AwsIdentity(Arc<Source>);

impl fmt::Debug for AwsIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsIdentity").finish_non_exhaustive()
    }
}

impl AwsIdentity {
    fn new(providers: Vec<SharedCredentialsProvider>, failure: IdentityError) -> Self {
        Self(Arc::new(Source {
            providers,
            failure,
            state: Mutex::default(),
        }))
    }

    pub(crate) fn single(
        provider: impl ProvideCredentials + 'static,
        failure: IdentityError,
    ) -> Self {
        Self::new(vec![SharedCredentialsProvider::new(provider)], failure)
    }

    pub fn fixed(credentials: Credentials) -> Self {
        Self::single(credentials, IdentityError::Lookup)
    }

    pub fn web_identity(region: Region) -> Self {
        let config = config(Some(region));
        Self::single(
            WebIdentityTokenCredentialsProvider::builder()
                .configure(&config)
                .build(),
            IdentityError::WebIdentity,
        )
    }

    pub fn default_chain(region: Region) -> Self {
        let config = config(Some(region));
        let mut providers = Vec::new();
        // The Rust environment provider also accepts SECRET_ACCESS_KEY.
        // Only admit the pair recognized by Trino's Java SDK.
        if std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|v| !v.trim().is_empty()) {
            providers.push(SharedCredentialsProvider::new(
                EnvironmentVariableCredentialsProvider::new(),
            ));
        }
        providers.extend([
            SharedCredentialsProvider::new(
                WebIdentityTokenCredentialsProvider::builder()
                    .configure(&config)
                    .build(),
            ),
            SharedCredentialsProvider::new(
                ProfileFileCredentialsProvider::builder()
                    .configure(&config)
                    .profile_name(std::env::var("AWS_PROFILE").unwrap_or_else(|_| "default".into()))
                    .build(),
            ),
            SharedCredentialsProvider::new(
                EcsCredentialsProvider::builder().configure(&config).build(),
            ),
            SharedCredentialsProvider::new(
                ImdsCredentialsProvider::builder()
                    .configure(&config)
                    .build(),
            ),
        ]);
        Self::new(providers, IdentityError::Lookup)
    }

    pub async fn credentials(&self) -> Result<Credentials, IdentityError> {
        // Match the Smithy lazy cache's refresh buffer without imposing an
        // artificial lifetime on credentials with no expiration.
        const BUFFER: Duration = Duration::from_secs(10);
        let load = {
            let mut state = self.0.state.lock().await;
            if let Some((_, credentials)) = &state.current
                && valid_at(credentials, SystemTime::now() + BUFFER)
            {
                return Ok(credentials.clone());
            }
            let selected = state.current.as_ref().map(|(index, _)| *index);
            state
                .loading
                .get_or_insert_with(|| {
                    // Do not capture the cache in its own future. A canceled waiter
                    // leaves the same load available to the next local consumer.
                    let providers = self.0.providers.clone();
                    let failure = self.0.failure;
                    async move {
                        for (index, provider) in providers.iter().enumerate() {
                            if selected.is_some_and(|chosen| chosen != index) {
                                continue;
                            }
                            if let Ok(value) = provider.provide_credentials().await
                                && valid_at(&value, SystemTime::now())
                            {
                                return Ok((index, value));
                            }
                        }
                        Err(if selected.is_some() {
                            IdentityError::Refresh
                        } else {
                            failure
                        })
                    }
                    .boxed()
                    .shared()
                })
                .clone()
        };
        let result = load.clone().await;
        let mut state = self.0.state.lock().await;
        if state
            .loading
            .as_ref()
            .is_some_and(|pending| pending.ptr_eq(&load))
        {
            state.loading = None;
            if let Ok(current) = &result {
                state.current = Some(current.clone());
            }
        }
        if let Some((_, credentials)) = &state.current
            && valid_at(credentials, SystemTime::now())
        {
            return Ok(credentials.clone());
        }
        Err(result.err().unwrap_or(IdentityError::Refresh))
    }
}

fn valid_at(credentials: &Credentials, now: SystemTime) -> bool {
    credentials
        .expiry()
        .is_none_or(|expiration| expiration > now)
}

impl ProvideCredentials for AwsIdentity {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            self.credentials()
                .await
                .map_err(CredentialsError::provider_error)
        })
    }
}

#[cfg(test)]
mod tests;
