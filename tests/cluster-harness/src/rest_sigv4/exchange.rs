// SPDX-License-Identifier: Apache-2.0
//! Controlled Iceberg delegation endpoint. Only the decoded, non-secret
//! identity claims are exposed to the scenario.

use super::{Authorization, Request, TABLE_SUBJECT, TABLE_TOKEN, USER_TOKEN, pairs};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http::{HeaderMap, Method, request::Parts};
use serde_json::Value;
use std::collections::BTreeMap;

const ACCESS: &str = "urn:ietf:params:oauth:token-type:access_token";
const JWT: &str = "urn:ietf:params:oauth:token-type:jwt";

pub struct UserClaims {
    pub user: String,
    pub source: String,
    pub catalog: String,
    pub version: String,
}

impl UserClaims {
    fn parse(assertion: &str) -> Option<Self> {
        let (header, payload) = assertion.strip_suffix('.')?.split_once('.')?;
        let decode =
            |part: &str| serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(part).ok()?).ok();
        if decode(header)?["alg"] != "none" {
            return None;
        }
        let claims = decode(payload)?;
        let user = claims["user"].as_str()?;
        let version = claims["trinoVersion"].as_str()?;
        if claims["sub"] != user || claims["iss"] != version || claims["iat"].as_u64().is_none() {
            return None;
        }
        Some(Self {
            user: user.into(),
            source: claims["source"].as_str()?.into(),
            catalog: claims["trinoCatalog"].as_str()?.into(),
            version: version.into(),
        })
    }
}

fn token(value: &str) -> Option<Authorization> {
    match value {
        USER_TOKEN => Some(Authorization::User),
        TABLE_TOKEN => Some(Authorization::Table),
        _ => None,
    }
}

pub(super) fn bearer(headers: &HeaderMap, name: &str) -> Option<Authorization> {
    match headers.get(name) {
        None => Some(Authorization::None),
        Some(value) => token(value.to_str().ok()?.strip_prefix("Bearer ")?),
    }
}

pub(super) fn verify(request: &mut Request, parts: &Parts) -> Option<()> {
    let headers = &parts.headers;
    if parts.method != Method::POST
        || headers
            .get("content-type")?
            .to_str()
            .ok()?
            .split(';')
            .next()?
            != "application/x-www-form-urlencoded"
        || headers
            .keys()
            .any(|name| name.as_str().starts_with("x-amz-"))
        || headers.contains_key("original-authorization")
        || request.has_key
    {
        return None;
    }
    // Never pass a token form to a scenario callback or retain it for replay.
    let mut fields = BTreeMap::new();
    for (k, v) in pairs(std::str::from_utf8(&request.body).ok()?)? {
        if fields.insert(k, v).is_some() {
            return None;
        }
    }
    request.body.clear();
    let get = |k: &str| fields.get(k).map(String::as_str);
    if get("grant_type")? != "urn:ietf:params:oauth:grant-type:token-exchange"
        || get("client_secret").is_some()
        || get("scope")?.is_empty()
    {
        return None;
    }
    let subject = get("subject_token")?;
    let parent = bearer(headers, "authorization")?;
    request.actor = match (get("actor_token"), get("actor_token_type")) {
        (None, None) => Authorization::None,
        (Some(value), Some(ACCESS)) => token(value)?,
        _ => return None,
    };
    request.authorization = Authorization::Exchange;
    match (get("subject_token_type")?, subject) {
        // Either context may receive a typed grant from a loaded object.
        (
            JWT
            | ACCESS
            | "urn:ietf:params:oauth:token-type:id_token"
            | "urn:ietf:params:oauth:token-type:saml2"
            | "urn:ietf:params:oauth:token-type:saml1",
            TABLE_SUBJECT,
        ) if parent == request.actor
            && matches!(parent, Authorization::None | Authorization::User) =>
        {
            request.subject = Authorization::Table;
        }
        (JWT, assertion)
            if parent == Authorization::None && request.actor == Authorization::None =>
        {
            request.user = Some(UserClaims::parse(assertion)?);
            request.subject = Authorization::User;
        }
        (ACCESS, value) if request.actor == Authorization::None => {
            // A refresh uses the original token, without introducing a new actor.
            request.subject = token(value)?;
            if request.subject != parent {
                return None;
            }
            request.refresh = true;
        }
        _ => return None,
    }
    Some(())
}
