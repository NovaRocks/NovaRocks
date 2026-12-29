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
use josekit::jwe::{
    self, JweHeader,
    alg::direct::{DirectJweDecrypter, DirectJweEncrypter},
};
use novarocks_secret::SecretValue;
use serde::Serialize;

const KIND: &str = "novarocks-oauth2-session";

pub(super) struct SessionCodec {
    issuer: String,
    audience: String,
    lifetime: Duration,
    header: JweHeader,
    encrypter: DirectJweEncrypter,
    decrypter: DirectJweDecrypter,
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

pub(super) fn protected_header(token: &str) -> Option<JweHeader> {
    let (head, _) = token.split_once('.')?;
    let header = JweHeader::from_bytes(&URL_SAFE_NO_PAD.decode(head).ok()?).ok()?;
    (header.token_type() == Some(KIND)).then_some(header)
}

impl SessionCodec {
    pub(super) fn new(settings: &RefreshTokens, version: &str) -> Result<Self, String> {
        let key = settings
            .key
            .as_ref()
            .map_or_else(|| rand::random::<[u8; 32]>().to_vec(), |key| key.0.clone());
        let mut header = JweHeader::new();
        header.set_token_type(KIND);
        header.set_content_encryption(match key.len() {
            16 => "A128GCM",
            24 => "A192GCM",
            32 => "A256GCM",
            _ => return Err("Invalid OAuth2 refresh key length".into()),
        });
        Ok(Self {
            issuer: format!("{}_{}", settings.issuer, version),
            audience: settings.audience.clone(),
            lifetime: settings.timeout,
            header,
            encrypter: jwe::Dir
                .encrypter_from_bytes(&key)
                .map_err(|_| "Cannot initialize OAuth2 session encryption")?,
            decrypter: jwe::Dir
                .decrypter_from_bytes(&key)
                .map_err(|_| "Cannot initialize OAuth2 session decryption")?,
        })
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
            exp: now.checked_add(self.lifetime)?,
            principal: principal.into(),
            grant,
        })
        .ok()?;
        let token = jwe::serialize_compact(&payload, &self.header, &self.encrypter).ok()?;
        Some(SecretValue::new(token))
    }

    pub(super) fn open(&self, token: &str, header: &JweHeader, now: SystemTime) -> Option<Grant> {
        if header.algorithm() != Some("dir")
            || header.content_encryption() != self.header.content_encryption()
            || header.compression().is_some()
        {
            return None;
        }
        let (payload, _) = jwe::deserialize_compact(token, &self.decrypter).ok()?;
        let session: Session<Grant> = serde_json::from_slice(&payload).ok()?;
        (session.iss == self.issuer && session.aud == self.audience && now < session.exp)
            .then_some(session.grant)
    }
}
