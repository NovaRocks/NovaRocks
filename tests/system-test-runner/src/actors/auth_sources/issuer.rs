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

use super::{Connection, Listener, TlsFixture};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use p521::{
    ecdsa::{Signature, signature::Signer},
    pkcs8::{EncodePublicKey, LineEnding},
};
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::watch,
};

pub(crate) enum Algorithm {
    Es256,
    Es512,
}
enum SignerKey {
    Small(Box<EcdsaKeyPair>),
    Large(Box<p521::ecdsa::SigningKey>),
}

pub(crate) struct SigningKey {
    key: SignerKey,
    jwk: Value,
    public: String,
}

impl SigningKey {
    pub(crate) fn new(kid: &str, algorithm: Algorithm) -> Result<Self> {
        let (key, public, point, crv, alg) = match algorithm {
            Algorithm::Es256 => {
                let pair = rcgen::KeyPair::generate()?;
                let key = EcdsaKeyPair::from_pkcs8(
                    &ECDSA_P256_SHA256_FIXED_SIGNING,
                    pair.serialized_der(),
                    &SystemRandom::new(),
                )
                .ok()
                .context("Generate P-256 signing key")?;
                (
                    SignerKey::Small(Box::new(key)),
                    pair.public_key_pem(),
                    pair.public_key_raw().to_vec(),
                    "P-256",
                    "ES256",
                )
            }
            Algorithm::Es512 => {
                let secret = p521::SecretKey::random(&mut rand_core::OsRng);
                let public = secret.public_key().to_public_key_pem(LineEnding::LF)?;
                let key = p521::ecdsa::SigningKey::from_bytes(&secret.to_bytes())
                    .ok()
                    .context("Generate P-521 signing key")?;
                let point = p521::ecdsa::VerifyingKey::from(&key).to_encoded_point(false);
                (
                    SignerKey::Large(Box::new(key)),
                    public,
                    point.as_bytes().to_vec(),
                    "P-521",
                    "ES512",
                )
            }
        };
        ensure!(point.first() == Some(&4));
        let (x, y) = point[1..].split_at(point.len() / 2);
        let jwk =
            json!({"kty":"EC","crv":crv,"alg":alg,"kid":kid,"x":B64.encode(x),"y":B64.encode(y)});
        Ok(Self { key, jwk, public })
    }
    pub(crate) fn jwk(&self) -> Value {
        self.jwk.clone()
    }
    pub(crate) fn pem(&self) -> Result<String> {
        Ok(self.public.clone())
    }
    pub(crate) fn token(&self, sub: &str, exp: Option<u64>) -> Result<String> {
        let header = json!({"alg":self.jwk["alg"],"kid":self.jwk["kid"],"typ":"JWT"});
        let mut claims = json!({"sub":sub});
        if let Some(exp) = exp {
            claims["exp"] = exp.into();
        }
        let input = format!(
            "{}.{}",
            B64.encode(header.to_string()),
            B64.encode(claims.to_string())
        );
        let signature = match &self.key {
            SignerKey::Small(key) => B64.encode(
                key.sign(&SystemRandom::new(), input.as_bytes())
                    .ok()
                    .context("Sign ES256 token")?
                    .as_ref(),
            ),
            SignerKey::Large(key) => {
                let signature: Signature = key
                    .try_sign(input.as_bytes())
                    .ok()
                    .context("Sign ES512 token")?;
                B64.encode(signature.to_bytes())
            }
        };
        Ok(format!("{input}.{signature}"))
    }
}

struct IssuerState {
    reply: Mutex<(u16, String)>,
    requests: Mutex<BTreeMap<String, usize>>,
    paused: watch::Sender<bool>,
}
pub(crate) struct Issuer {
    listener: Listener,
    state: Arc<IssuerState>,
    scheme: &'static str,
}

fn jwks(keys: &[&SigningKey]) -> String {
    json!({"keys":keys.iter().map(|k| k.jwk()).collect::<Vec<_>>()}).to_string()
}

impl Issuer {
    pub(crate) fn start(tls: Option<&TlsFixture>, keys: &[&SigningKey]) -> Result<Self> {
        let state = Arc::new(IssuerState {
            reply: Mutex::new((200, jwks(keys))),
            requests: Mutex::default(),
            paused: watch::channel(false).0,
        });
        let shared = state.clone();
        let listener = Listener::start(tls, false, move |stream| serve(stream, shared.clone()))?;
        Ok(Self {
            listener,
            state,
            scheme: if tls.is_some() { "https" } else { "http" },
        })
    }
    pub(crate) fn url(&self, role: &str) -> String {
        format!("{}://{}/{}", self.scheme, self.listener.address, role)
    }
    pub(crate) fn requests(&self, role: &str) -> usize {
        self.state
            .requests
            .lock()
            .unwrap()
            .get(role)
            .copied()
            .unwrap_or_default()
    }
    pub(crate) fn publish(&self, keys: &[&SigningKey]) {
        self.reply(200, &jwks(keys))
    }
    pub(crate) fn reply(&self, status: u16, body: &str) {
        *self.state.reply.lock().unwrap() = (status, body.to_owned());
    }
    pub(crate) fn pause(&self, paused: bool) {
        self.state.paused.send_replace(paused);
    }
    pub(crate) fn close(&mut self) -> Result<()> {
        self.listener.close()
    }
}

async fn serve(stream: Connection, state: Arc<IssuerState>) -> Result<()> {
    let mut client = BufReader::new(stream);
    let mut line = String::new();
    client.read_line(&mut line).await?;
    let role = line
        .strip_prefix("GET /")
        .and_then(|s| s.split_once(' '))
        .context("Expected JWKS retrieval")?
        .0
        .to_owned();
    loop {
        line.clear();
        ensure!(client.read_line(&mut line).await? != 0);
        if line == "\r\n" {
            break;
        }
    }
    *state.requests.lock().unwrap().entry(role).or_default() += 1;
    state.paused.subscribe().wait_for(|p| !*p).await?;
    let (code, body) = state.reply.lock().unwrap().clone();
    let message = format!(
        "HTTP/1.1 {code} Fixture\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    client.write_all(message.as_bytes()).await?;
    client.shutdown().await?;
    Ok(())
}
