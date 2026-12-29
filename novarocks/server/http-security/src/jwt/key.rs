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
//! Public key parsing and signature verification only. The JOSE algorithm
//! selects a compatible operation on the already selected key.

use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, general_purpose::PAD},
};
use p521::ecdsa::signature::Verifier;
use ring::{hmac, signature};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashMap, path::Path, sync::Arc};

pub(super) type KeySet = HashMap<String, Arc<Key>>;

const BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);
const BASE64_URL: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
pub(super) enum Algorithm {
    Hs256,
    Hs384,
    Hs512,
    Rs256,
    Rs384,
    Rs512,
    Ps256,
    Ps384,
    Ps512,
    Es256,
    Es384,
    Es512,
}

pub(super) enum Key {
    Mac(Vec<u8>),
    Rsa(signature::RsaPublicKeyComponents<Vec<u8>>),
    P256(p256::ecdsa::VerifyingKey),
    P384(p384::ecdsa::VerifyingKey),
    P521(p521::ecdsa::VerifyingKey),
}

impl Key {
    pub(super) fn verify(&self, algorithm: Algorithm, message: &[u8], sig: &[u8]) -> bool {
        use Algorithm::*;
        match self {
            Self::Mac(raw) => {
                let alg = match algorithm {
                    Hs256 => hmac::HMAC_SHA256,
                    Hs384 => hmac::HMAC_SHA384,
                    Hs512 => hmac::HMAC_SHA512,
                    _ => return false,
                };
                // RFC 7518 §3.2 requires at least the size of the hash output.
                raw.len() >= alg.digest_algorithm().output_len()
                    && hmac::verify(&hmac::Key::new(alg, raw), message, sig).is_ok()
            }
            Self::Rsa(key) => {
                let alg = match algorithm {
                    Rs256 => &signature::RSA_PKCS1_2048_8192_SHA256,
                    Rs384 => &signature::RSA_PKCS1_2048_8192_SHA384,
                    Rs512 => &signature::RSA_PKCS1_2048_8192_SHA512,
                    Ps256 => &signature::RSA_PSS_2048_8192_SHA256,
                    Ps384 => &signature::RSA_PSS_2048_8192_SHA384,
                    Ps512 => &signature::RSA_PSS_2048_8192_SHA512,
                    _ => return false,
                };
                key.verify(alg, message, sig).is_ok()
            }
            Self::P256(key) if matches!(algorithm, Es256) => {
                p256::ecdsa::Signature::from_slice(sig)
                    .and_then(|sig| key.verify(message, &sig))
                    .is_ok()
            }
            Self::P384(key) if matches!(algorithm, Es384) => {
                p384::ecdsa::Signature::from_slice(sig)
                    .and_then(|sig| key.verify(message, &sig))
                    .is_ok()
            }
            Self::P521(key) if matches!(algorithm, Es512) => {
                p521::ecdsa::Signature::from_slice(sig)
                    .and_then(|sig| key.verify(message, &sig))
                    .is_ok()
            }
            _ => false,
        }
    }

    pub(super) fn load(path: &Path) -> Option<Self> {
        let bytes = std::fs::read(path).ok()?;
        if bytes.trim_ascii_start().starts_with(b"-----BEGIN") {
            let pem = pem::parse(bytes).ok()?;
            return match pem.tag() {
                "PUBLIC KEY" => {
                    let info = spki::SubjectPublicKeyInfoRef::try_from(pem.contents()).ok()?;
                    let key = info.subject_public_key.as_bytes()?;
                    match info.algorithm.oid.to_string().as_str() {
                        "1.2.840.113549.1.1.1" => Self::pkcs1(key),
                        "1.2.840.10045.2.1" => {
                            let curve =
                                match info.algorithm.parameters_oid().ok()?.to_string().as_str() {
                                    "1.2.840.10045.3.1.7" => "P-256",
                                    "1.3.132.0.34" => "P-384",
                                    "1.3.132.0.35" => "P-521",
                                    _ => return None,
                                };
                            Self::ec(curve, key)
                        }
                        _ => None,
                    }
                }
                "RSA PUBLIC KEY" => Self::pkcs1(pem.contents()),
                _ => None,
            };
        }
        let text = bytes
            .into_iter()
            .filter(|b| !b.is_ascii_whitespace())
            .collect::<Vec<_>>();
        let raw = BASE64.decode(text).ok()?;
        (raw.len() >= hmac::HMAC_SHA256.digest_algorithm().output_len()).then_some(Self::Mac(raw))
    }

    fn pkcs1(bytes: &[u8]) -> Option<Self> {
        let rsa = pkcs1::RsaPublicKey::try_from(bytes).ok()?;
        Some(Self::Rsa(signature::RsaPublicKeyComponents {
            n: rsa.modulus.as_bytes().to_vec(),
            e: rsa.public_exponent.as_bytes().to_vec(),
        }))
    }

    fn ec(curve: &str, point: &[u8]) -> Option<Self> {
        match curve {
            "P-256" => p256::ecdsa::VerifyingKey::from_sec1_bytes(point)
                .ok()
                .map(Self::P256),
            "P-384" => p384::ecdsa::VerifyingKey::from_sec1_bytes(point)
                .ok()
                .map(Self::P384),
            "P-521" => p521::ecdsa::VerifyingKey::from_sec1_bytes(point)
                .ok()
                .map(Self::P521),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Document {
    pub(super) keys: Vec<Jwk>,
}

#[derive(Deserialize)]
pub(super) struct Jwk {
    kty: String,
    pub(super) kid: Option<String>,
    #[serde(flatten)]
    pub(super) parameters: HashMap<String, Value>,
}

impl Jwk {
    pub(super) fn decode(&self) -> Option<Key> {
        let param = |name: &str| {
            self.parameters
                .get(name)?
                .as_str()
                .filter(|s| !s.is_empty())
        };
        let bytes = |name| BASE64_URL.decode(param(name)?).ok();
        match self.kty.as_str() {
            "RSA" => Some(Key::Rsa(signature::RsaPublicKeyComponents {
                n: bytes("n")?,
                e: bytes("e")?,
            })),
            "EC" => {
                let curve = param("crv")?;
                let width = match curve {
                    "P-256" => 32,
                    "P-384" => 48,
                    "P-521" => 66,
                    _ => return None,
                };
                // Trino decodes x and y as unsigned integers. Left-pad to the
                // curve's field width when constructing the SEC1 point.
                let mut point = vec![0; 1 + 2 * width];
                point[0] = 4;
                for (name, field) in ["x", "y"].into_iter().zip(point[1..].chunks_mut(width)) {
                    let value = bytes(name)?;
                    let start = width.checked_sub(value.len())?;
                    field[start..].copy_from_slice(&value);
                }
                Key::ec(curve, &point)
            }
            _ => None,
        }
    }
}

pub(super) fn decode_set(body: &[u8]) -> Result<KeySet, &'static str> {
    // A positional array must never be accepted as a key set and revoke keys.
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err("invalid JWKS document");
    }
    let doc: Document = serde_json::from_slice(body).map_err(|_| "invalid JWKS document")?;
    let mut keys = KeySet::new();
    for mut jwk in doc.keys {
        let Some(id) = jwk.kid.take().filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(key) = jwk.decode() else { continue };
        if keys.insert(id, Arc::new(key)).is_some() {
            return Err("duplicate JWKS key identifier");
        }
    }
    Ok(keys)
}
