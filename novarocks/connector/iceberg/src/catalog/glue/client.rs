// SPDX-License-Identifier: Apache-2.0
use crate::{access_binding::IcebergReadBinding, catalog_config::GlueSettings};
use aws_sdk_glue::{
    Client, Config,
    config::retry::RetryConfig,
    error::{ProvideErrorMetadata, SdkError},
};
use novarocks_aws::{AssumeRole, AwsIdentity, resolve_region};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::time::Duration;
use tokio::sync::Semaphore;

pub(crate) struct GlueClient {
    pub(crate) sdk: Client,
    pub(crate) settings: GlueSettings,
    pub(crate) binding: IcebergReadBinding,
    pub(crate) runtime: crate::iceberg::Runtime,
    limit: Semaphore,
}

#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) code: String,
    pub(crate) uncertain: bool,
    request: Option<String>,
    retry: bool,
}

impl Failure {
    fn from_sdk<E: ProvideErrorMetadata>(error: SdkError<E>) -> Self {
        let code = error
            .as_service_error()
            .and_then(|e| e.code())
            .unwrap_or("GlueRequestFailed")
            .to_owned();
        let request = error
            .raw_response()
            .and_then(|r| r.headers().get("x-amzn-requestid"))
            .map(str::to_owned);
        let server = error
            .raw_response()
            .is_some_and(|r| r.status().as_u16() >= 500);
        let transport = matches!(
            &error,
            SdkError::DispatchFailure(_) | SdkError::TimeoutError(_) | SdkError::ResponseError(_)
        );
        let throttle = matches!(
            code.as_str(),
            "ConcurrentModificationException"
                | "ThrottlingException"
                | "TooManyRequestsException"
                | "Throttling"
        );
        let uncertain = !throttle && (server || transport || code == "OperationTimeoutException");
        Self {
            code,
            request,
            uncertain,
            retry: throttle || uncertain,
        }
    }

    pub(crate) fn message(&self) -> String {
        format!(
            "Glue {} (request {})",
            self.code,
            self.request.as_deref().unwrap_or("unavailable")
        )
    }
}
impl From<Failure> for ConnectorError {
    fn from(f: Failure) -> Self {
        let kind = match f.code.as_str() {
            "AccessDeniedException" | "AccessDenied" | "UnrecognizedClientException" => {
                ConnectorErrorKind::PermissionDenied
            }
            "EntityNotFoundException" => ConnectorErrorKind::NotFound,
            "InvalidInputException" | "AlreadyExistsException" => {
                ConnectorErrorKind::InvalidRequest
            }
            _ => ConnectorErrorKind::Unavailable,
        };
        ConnectorError::new(kind, f.message())
    }
}

impl GlueClient {
    pub(crate) async fn install(
        settings: GlueSettings,
        binding: IcebergReadBinding,
        runtime: crate::iceberg::Runtime,
    ) -> Result<Self, String> {
        if settings.attempts == 0 {
            return Err("hive.metastore.glue.max-error-retries must be positive when building a Glue client".into());
        }
        let region = resolve_region(settings.region.as_deref())
            .await
            .map_err(|e| e.to_string())?;
        let base = |region| match &settings.keys {
            Some((key, secret)) => AwsIdentity::fixed(aws_credential_types::Credentials::new(
                key.expose_secret(),
                secret.expose_secret(),
                None,
                None,
                "Glue",
            )),
            None => AwsIdentity::default_chain(region),
        };
        let identity = if settings.web_identity || settings.role.is_some() {
            let sts_region = resolve_region(settings.sts_region.as_deref())
                .await
                .map_err(|e| e.to_string())?;
            if settings.web_identity {
                AwsIdentity::web_identity_at(sts_region, settings.sts_endpoint.as_deref())
            } else {
                base(sts_region.clone())
                    .assume_role(AssumeRole {
                        arn: settings.role.as_deref().expect("selected role"),
                        session_name: "trino-session",
                        external_id: settings.external_id.as_ref().map(|v| v.expose_secret()),
                        endpoint: settings.sts_endpoint.as_deref(),
                        region: sts_region,
                    })
                    .await
            }
        } else {
            base(region.clone())
        };
        let mut builder = Config::builder()
            .behavior_version_latest()
            .region(region)
            .credentials_provider(identity)
            .http_client(novarocks_aws::http_client())
            .retry_config(RetryConfig::disabled());
        if let Some(url) = settings.endpoint.as_ref() {
            builder = builder.endpoint_url(url);
        }
        Ok(Self {
            sdk: Client::from_conf(builder.build()),
            limit: Semaphore::new(settings.connections),
            settings,
            binding,
            runtime,
        })
    }

    pub(crate) fn catalog_id(&self) -> Option<String> {
        self.settings.catalog_id.clone()
    }

    /// Unconditional mutations cannot be replayed on transport failure.
    pub(crate) async fn call<
        T,
        E: ProvideErrorMetadata,
        F: Future<Output = Result<T, SdkError<E>>>,
    >(
        &self,
        read: bool,
        send: impl FnMut() -> F,
    ) -> Result<T, Failure> {
        self.attempts(read, false, send).await
    }

    /// All attempts use the same VersionId and candidate. The table owner
    /// must evaluate a conflict against the entire attempt history.
    pub(super) async fn conditional<
        T,
        E: ProvideErrorMetadata,
        F: Future<Output = Result<T, SdkError<E>>>,
    >(
        &self,
        send: impl FnMut() -> F,
    ) -> Result<T, Failure> {
        self.attempts(true, true, send).await
    }

    async fn attempts<T, E: ProvideErrorMetadata, F: Future<Output = Result<T, SdkError<E>>>>(
        &self,
        replayable: bool,
        conditional: bool,
        mut send: impl FnMut() -> F,
    ) -> Result<T, Failure> {
        let mut unknown = false;
        let mut backoff = 20_u64;
        let mut remaining = self.settings.attempts;
        loop {
            let permit = self
                .limit
                .acquire()
                .await
                .expect("Glue admission remains open");
            let result = send().await;
            drop(permit);
            let mut failure = match result {
                Ok(value) => return Ok(value),
                Err(error) => Failure::from_sdk(error),
            };
            remaining -= 1;
            unknown |= failure.uncertain;
            if remaining == 0
                || !failure.retry
                || (!replayable && unknown)
                || (conditional && failure.code == "ConcurrentModificationException")
            {
                failure.uncertain = unknown;
                return Err(failure);
            }
            let delay = rand::random::<u64>() % (backoff + 1);
            tokio::time::sleep(Duration::from_millis(delay)).await;
            backoff = (backoff * 2).min(1500);
        }
    }
}
