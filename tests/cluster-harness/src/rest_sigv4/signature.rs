// SPDX-License-Identifier: Apache-2.0
//! Verify the received bytes, independently of the connector and its AWS SDK.

use crate::isolated_iceberg_rest::{aws_v4_signing_key, hex_encode, hmac_sha256, sha256_hex};
use http::{HeaderMap, request::Parts};
use novarocks_secret::SecretValue;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

pub struct SigningKey {
    alias: u32,
    id: SecretValue,
    secret: SecretValue,
    token: Option<SecretValue>,
}

impl SigningKey {
    pub fn new(alias: u32, id: &str, secret: &str, token: Option<&str>) -> Self {
        Self {
            alias,
            id: SecretValue::new(id),
            secret: SecretValue::new(secret),
            token: token.map(SecretValue::new),
        }
    }
}

pub(super) struct Verifier {
    pub region: String,
    pub service: String,
    pub keys: Vec<SigningKey>,
}

fn encode(text: &str) -> String {
    const ESCAPES: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    utf8_percent_encode(text, ESCAPES).to_string()
}

fn canonical_query(pairs: &[(String, String)]) -> String {
    let mut ordered = pairs
        .iter()
        .map(|(k, v)| (encode(k), encode(v)))
        .collect::<Vec<_>>();
    ordered.sort_unstable();
    ordered
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_headers(headers: &HeaderMap, signed: &str) -> Option<String> {
    let names = signed.split(';').collect::<Vec<_>>();
    if !names.windows(2).all(|w| w[0] < w[1])
        || !names.contains(&"host")
        || !names.contains(&"x-amz-date")
    {
        return None;
    }
    for name in headers.keys().map(|key| key.as_str()) {
        if (name.starts_with("x-amz-")
            || matches!(
                name,
                "original-authorization"
                    | "x-iceberg-access-delegation"
                    | "idempotency-key"
                    | "if-match"
                    | "if-none-match"
            ))
            && !names.contains(&name)
        {
            return None;
        }
    }
    let mut text = String::new();
    for name in names {
        let values = headers
            .get_all(name)
            .iter()
            .map(|value| {
                Some(
                    value
                        .to_str()
                        .ok()?
                        .split_ascii_whitespace()
                        .collect::<Vec<_>>()
                        .join(" "),
                )
            })
            .collect::<Option<Vec<_>>>()?;
        if values.is_empty() {
            return None;
        }
        text.push_str(name);
        text.push(':');
        text.push_str(&values.join(","));
        text.push('\n');
    }
    Some(text)
}

impl Verifier {
    pub fn verify(&self, parts: &Parts, query: &[(String, String)], body: &[u8]) -> Option<u32> {
        let headers = &parts.headers;
        let (credential, rest) = headers
            .get("authorization")?
            .to_str()
            .ok()?
            .strip_prefix("AWS4-HMAC-SHA256 Credential=")?
            .split_once(',')?;
        let (id, scope) = credential.split_once('/')?;
        let (signed, sig) = rest
            .trim()
            .strip_prefix("SignedHeaders=")?
            .split_once(',')?;
        let signature = sig.trim().strip_prefix("Signature=")?;
        let stamp = headers.get("x-amz-date")?.to_str().ok()?;
        let day = stamp.get(..8)?;
        if stamp.len() != 16
            || !stamp.ends_with('Z')
            || scope != format!("{day}/{}/{}/aws4_request", self.region, self.service)
        {
            return None;
        }
        let key = self.keys.iter().find(|key| {
            key.id.expose_secret() == id
                && key.token.as_ref().map(|s| s.expose_secret().as_bytes())
                    == headers.get("x-amz-security-token").map(|v| v.as_bytes())
        })?;
        let payload = sha256_hex(body);
        if let Some(checksum) = headers.get("x-amz-content-sha256")
            && checksum.as_bytes() != payload.as_bytes()
        {
            return None;
        }
        // A REST path was encoded by the client before signing. The '%' of
        // every existing escape is itself escaped in the canonical request.
        let path = parts
            .uri
            .path()
            .split('/')
            .map(encode)
            .collect::<Vec<_>>()
            .join("/");
        let canonical = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            parts.method,
            path,
            canonical_query(query),
            canonical_headers(headers, signed)?,
            signed,
            payload
        );
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let signing =
            aws_v4_signing_key(key.secret.expose_secret(), day, &self.region, &self.service);
        (hex_encode(&hmac_sha256(&signing, to_sign.as_bytes())) == signature).then_some(key.alias)
    }
}
