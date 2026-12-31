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

//! Only a coordinator-issued JWE can supply refresh material. The type distinguishes
//! this private format from native provider tokens, including dotted opaque values.
use super::*;
use crate::config::RefreshTokens;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jose4rs::{
    jwe::{ContentEncryptionAlgorithm, JsonWebEncryption, KeyManagementAlgorithm},
    jwk::{JsonWebKey, oct::OctetSequenceJsonWebKey},
    jwx::{HeaderParameter, JsonWebStructure},
};
use novarocks_secret::SecretValue;
use serde::Serialize;

const KIND: &str = "novarocks-oauth2-session";

pub(super) struct SessionCodec {
    issuer: String,
    audience: String,
    lifetime: Duration,
    key: JsonWebKey,
    encryption: ContentEncryptionAlgorithm,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Grant {
    pub access: String,
    pub expires: SystemTime,
    pub refresh: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Session<G> {
    iss: String,
    aud: String,
    exp: SystemTime,
    principal: String,
    grant: G,
}

/// Classify before parsing the complete JWE. Even a malformed private session
/// must stay on the coordinator instead of being submitted to UserInfo.
pub(super) fn has_session_type(token: &str) -> bool {
    token
        .split_once('.')
        .and_then(|(head, _)| URL_SAFE_NO_PAD.decode(head).ok())
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|header| header.get("typ").and_then(|v| v.as_str()) == Some(KIND))
}

impl SessionCodec {
    pub(super) fn new(settings: &RefreshTokens, version: &str) -> Result<Self, String> {
        let key = settings
            .key
            .as_ref()
            .map_or_else(|| rand::random::<[u8; 32]>().to_vec(), |key| key.0.clone());
        let encryption = match key.len() {
            16 => ContentEncryptionAlgorithm::Aes128Gcm,
            24 => ContentEncryptionAlgorithm::Aes192Gcm,
            32 => ContentEncryptionAlgorithm::Aes256Gcm,
            _ => return Err("Invalid OAuth2 refresh key length".into()),
        };
        Ok(Self {
            issuer: format!("{}_{}", settings.issuer, version),
            audience: settings.audience.clone(),
            lifetime: settings.timeout,
            key: OctetSequenceJsonWebKey::from_bytes(key).into(),
            encryption,
        })
    }

    pub(super) fn expires(&self, now: SystemTime) -> Option<SystemTime> {
        now.checked_add(self.lifetime)
    }

    pub(super) fn issue(
        &self,
        grant: &Grant,
        principal: &str,
        now: SystemTime,
    ) -> Option<SecretValue> {
        let payload = serde_json::to_vec(&Session {
            iss: self.issuer.clone(),
            aud: self.audience.clone(),
            exp: self.expires(now)?,
            principal: principal.into(),
            grant,
        })
        .ok()?;
        let mut jwe = JsonWebEncryption::new();
        jwe.set_algorithm(KeyManagementAlgorithm::Direct);
        jwe.set_encryption_method(self.encryption);
        jwe.set_header(HeaderParameter::Type, KIND);
        jwe.set_payload(payload);
        jwe.encrypt(&self.key).ok()?;
        Some(SecretValue::new(jwe.compact_serialization().ok()?))
    }

    pub(super) fn open(&self, token: &str, now: SystemTime) -> Option<Grant> {
        let mut jwe = JsonWebEncryption::from_compact_serialization(token).ok()?;
        if jwe.header(HeaderParameter::Type) != Some(KIND)
            || jwe.algorithm() != Some("dir")
            || jwe.encryption_method() != Some(self.encryption.name())
        {
            return None;
        }
        let payload = jwe.payload(&self.key).ok()?;
        let session: Session<Grant> = serde_json::from_slice(payload).ok()?;
        (session.iss == self.issuer && session.aud == self.audience && now < session.exp)
            .then_some(session.grant)
    }
}
