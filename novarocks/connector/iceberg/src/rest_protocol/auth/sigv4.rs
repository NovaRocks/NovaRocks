// SPDX-License-Identifier: Apache-2.0
//! The AWS identity belongs to the local role. Only a fully built catalog
//! request may be signed. OAuth token requests use the inner client directly.

use std::time::SystemTime;

use aws_sigv4::http_request::{
    PayloadChecksumKind, SignableBody, SignableRequest, SigningSettings, sign,
};
use aws_sigv4::sign::v4;
use novarocks_aws::Credentials;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use reqwest::Request;
use reqwest::header::{AUTHORIZATION, HeaderValue};

use super::{AttemptFailure, BindingFailure, BindingStepError, RestAuthOwner};
use crate::catalog_config::RestSigning;

const ORIGINAL: &str = "original-authorization";
const SECURITY_TOKEN: &str = "x-amz-security-token";

fn failure(kind: ConnectorErrorKind, message: &'static str) -> AttemptFailure {
    AttemptFailure::local(BindingStepError::from_original(
        BindingFailure::TokenUnavailable,
        ConnectorError::new(kind, message),
    ))
}

impl RestAuthOwner {
    /// The caller builds a new request for each transport attempt. In
    /// particular, the credential provider may rotate between attempts.
    pub(crate) async fn sign_request(&self, request: &mut Request) -> Result<(), AttemptFailure> {
        let Some(access) = self.access.as_ref() else {
            return Ok(());
        };
        let Some(signing) = access.signing.as_ref() else {
            return Ok(());
        };
        if !access.allows_credential_request(request.url()) {
            return Err(failure(
                ConnectorErrorKind::PermissionDenied,
                "Iceberg REST signing destination is outside the deployed origins",
            ));
        }
        let credentials = signing.identity().await.credentials().await.map_err(|_| {
            failure(
                ConnectorErrorKind::Unavailable,
                "Iceberg REST signing credentials are unavailable",
            )
        })?;
        sign_at(request, signing, credentials, SystemTime::now())
    }
}

fn invalid_request() -> AttemptFailure {
    failure(
        ConnectorErrorKind::InvalidRequest,
        "Iceberg REST request cannot be signed",
    )
}

fn sign_at(
    request: &mut Request,
    signing: &RestSigning,
    credentials: Credentials,
    now: SystemTime,
) -> Result<(), AttemptFailure> {
    let headers = request.headers_mut();
    if [
        ORIGINAL,
        SECURITY_TOKEN,
        "x-amz-date",
        "x-amz-content-sha256",
        "host",
    ]
    .iter()
    .any(|name| headers.contains_key(*name))
    {
        return Err(invalid_request());
    }
    if let Some(bearer) = headers.remove(AUTHORIZATION) {
        if !bearer.is_sensitive() || !bearer.as_bytes().starts_with(b"Bearer ") {
            return Err(invalid_request());
        }
        headers.insert(ORIGINAL, bearer);
    }
    let bytes = match request.body() {
        Some(body) => body.as_bytes().ok_or_else(invalid_request)?,
        None => &[],
    };
    let headers = request
        .headers()
        .iter()
        .map(|(name, value)| {
            value
                .to_str()
                .map(|v| (name.as_str(), v))
                .map_err(|_| invalid_request())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let signable = SignableRequest::new(
        request.method().as_str(),
        request.url().as_str(),
        headers.into_iter(),
        SignableBody::Bytes(bytes),
    )
    .map_err(|_| invalid_request())?;
    let mut settings = SigningSettings::default();
    settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
    let identity = credentials.into();
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(&signing.region)
        .name(&signing.name)
        .time(now)
        .settings(settings)
        .build()
        .map_err(|_| invalid_request())?
        .into();
    // The SDK's trace events include the canonical headers as plain text.
    // Suppress only this synchronous call, preserving tracing on all I/O.
    let output = tracing::dispatcher::with_default(&tracing::dispatcher::Dispatch::none(), || {
        sign(signable, &params)
    })
    .map_err(|_| invalid_request())?;
    let (instructions, _) = output.into_parts();
    for header in instructions.into_parts().0 {
        let mut value = HeaderValue::from_str(header.value()).map_err(|_| invalid_request())?;
        value.set_sensitive(
            header.sensitive()
                || header.name() == AUTHORIZATION.as_str()
                || header.name() == SECURITY_TOKEN,
        );
        request.headers_mut().insert(header.name(), value);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
