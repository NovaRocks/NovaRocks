// SPDX-License-Identifier: Apache-2.0
//! One logical operation owns the body, session, deduplication key and budget.
//! OAuth traffic goes through the unsigned single-attempt transport.

use super::*;
use crate::rest_protocol::auth::{RestAuthOwner, oauth2::object::ObjectSession};
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LakePublicationDisposition};
use rand::Rng;
use std::time::SystemTime;

pub(super) fn parse_delay(raw: &str, now: SystemTime) -> Option<Duration> {
    raw.trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
        .or_else(|| {
            httpdate::parse_http_date(raw)
                .ok()?
                .duration_since(now)
                .ok()
        })
        .filter(|d| !d.is_zero())
}

fn backoff(retry: u32) -> Duration {
    let ms = 1000u64 << retry.min(6);
    Duration::from_millis(ms + rand::thread_rng().gen_range(0..ms / 10))
}

fn eligible(stage: &RestSendStage, read: bool, keyed: bool) -> bool {
    match stage {
        // A throttle is a definite rejection. An unkeyed DELETE cannot
        // otherwise be retried merely because its HTTP verb is idempotent.
        RestSendStage::Status { code: 429, .. } => true,
        RestSendStage::Status {
            code: 408 | 500 | 502 | 503 | 504,
            ..
        }
        | RestSendStage::WrittenNoStatus(NoStatusCause::Other) => read || keyed,
        _ => false,
    }
}

type Response = (RestSendStage, Option<ResponseBody>);

/// Discovery borrows a caller's budget but must never acquire its USER grant.
pub(crate) enum RetryAuthorization<'a> {
    Bootstrap,
    Operation(Option<&'a ObjectSession>),
}

impl RestAuthOwner {
    pub(crate) async fn send_catalog(
        &self,
        request: RestRequest,
        success: &[u16],
        context: &RequestContext,
        object: Option<&ObjectSession>,
    ) -> Result<Response, ConnectorError> {
        self.send_operation(
            request,
            success,
            context,
            context,
            RetryAuthorization::Operation(object),
            None,
        )
        .await
    }

    pub(crate) async fn send_operation(
        &self,
        request: RestRequest,
        success: &[u16],
        context: &RequestContext,
        authorization: &RequestContext,
        scope: RetryAuthorization<'_>,
        lifetime: Option<Duration>,
    ) -> Result<Response, ConnectorError> {
        let read = matches!(request.method, Method::GET | Method::HEAD);
        let start = Instant::now();
        let valid = || lifetime.is_none_or(|duration| start.elapsed() < duration);
        let mut previous: Option<RestSendStage> = None;
        let mut unknown = None;
        let mut retry = 0;
        // A legacy single-send mutation without a journal cannot claim
        // another send permission.
        let max = if read || context.mutation.is_some() {
            self.max_retries()
        } else {
            0
        };
        loop {
            let mut delay = None;
            let result = async {
                let mut wire = request.clone().build(&self.http().inner).map_err(|_| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Invalid Iceberg REST request",
                    )
                })?;
                let prepare = async {
                    if retry != 0 {
                        let headers = wire.headers_mut();
                        headers.remove(reqwest::header::AUTHORIZATION);
                        match scope {
                            RetryAuthorization::Bootstrap => {
                                self.authorize_bootstrap(headers, authorization).await?
                            }
                            RetryAuthorization::Operation(Some(session)) => {
                                session.authorize(self, authorization, headers).await?
                            }
                            RetryAuthorization::Operation(None) => {
                                self.authorize_in(headers, authorization).await?
                            }
                        }
                    }
                    self.sign_request(&mut wire).await
                };
                bounded(authorization, context, async {
                    prepare.await.map_err(|failure| {
                        failure.into_connector(|_| {
                            ConnectorError::new(
                                ConnectorErrorKind::PermissionDenied,
                                "Iceberg REST request authorization failed",
                            )
                        })
                    })
                })
                .await?;
                let replay = lifetime
                    .filter(|_| retry != 0)
                    .map(|window| (start, window));
                // After the handoff the evidence phase, rather than caller
                // cancellation, determines how long we can collect a result.
                self.http()
                    .execute_attempt(wire, success, context, authorization, &mut delay, replay)
                    .await
            }
            .await;
            let (stage, body) = match result {
                Ok(outcome) => outcome,
                Err(e) => {
                    return match unknown.or(previous) {
                        Some(stage) if !read => Ok((stage, None)),
                        _ => Err(e),
                    };
                }
            };
            if body.is_some() {
                return Ok((stage, body));
            }
            if !read
                && matches!(stage, RestSendStage::NotWritten(_))
                && let Some(prior) = previous
            {
                return Ok((unknown.unwrap_or(prior), None));
            }
            if retry >= max || !eligible(&stage, read, lifetime.is_some()) || !valid() {
                return Ok((unknown.unwrap_or(stage), None));
            }
            let wait = delay.unwrap_or_else(|| backoff(retry));
            if Instant::now().checked_add(wait).is_none() {
                return Ok((unknown.unwrap_or(stage), None));
            }
            if lifetime.is_some_and(|window| start.elapsed().saturating_add(wait) >= window) {
                return Ok((unknown.unwrap_or(stage), None));
            }
            if let Some(handoff) = &context.mutation {
                if !matches!(stage, RestSendStage::Status { code: 429, .. }) {
                    unknown.get_or_insert_with(|| stage.clone());
                }
                handoff.observe_attempt(if unknown.is_some() {
                    LakePublicationDisposition::CommitUnknown
                } else {
                    LakePublicationDisposition::KnownUncommitted
                });
            }
            if let Err(e) = bounded(authorization, context, async {
                tokio::time::sleep(wait).await;
                Ok(())
            })
            .await
            {
                return if read {
                    Err(e)
                } else {
                    Ok((unknown.unwrap_or(stage), None))
                };
            }
            previous = Some(stage);
            retry += 1;
        }
    }
}

async fn bounded<T>(
    authorization: &RequestContext,
    evidence: &RequestContext,
    work: impl std::future::Future<Output = Result<T, ConnectorError>>,
) -> Result<T, ConnectorError> {
    let original = authorization.connector();
    if let Some(original) = original {
        original.check_active()?;
    }
    let deadline = authorization
        .deadline()
        .into_iter()
        .chain(evidence.deadline())
        .min();
    tokio::select! {
        biased;
        _ = async {if let Some(original)=original {original.stop().stopped().await;}else{std::future::pending::<()>().await;}} =>
            Err(ConnectorError::new(ConnectorErrorKind::Cancelled,"Iceberg REST request cancelled")),
        _ = async {if let Some(end)=deadline {tokio::time::sleep_until(end).await;}else{std::future::pending::<()>().await;}} =>
            Err(ConnectorError::new(ConnectorErrorKind::DeadlineExceeded,"Iceberg REST deadline elapsed")),
        result = work => result,
    }
}
