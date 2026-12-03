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

use std::fmt;

use novarocks_secret::SecretValue;
use sha2::{Digest, Sha256};

use crate::NativeTrustFailureKind;

/// Public, exact trust-domain identifier. It is never inferred or normalized.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DeploymentId(String);

impl DeploymentId {
    /// Freeze the full Airlift environment name into the Native trust domain.
    pub fn from_node_environment(environment: &str) -> Result<Self, NativeTrustFailureKind> {
        let mut bytes = environment.bytes();
        let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        if !bytes.next().is_some_and(alphanumeric)
            || !bytes.all(|byte| alphanumeric(byte) || byte == b'_')
        {
            return Err(NativeTrustFailureKind::InvalidDeploymentId);
        }

        let mut sha256 = Sha256::new();
        sha256.update(b"novarocks/native-environment/v1\0");
        sha256.update(environment.as_bytes());
        let digest = sha256.finalize();

        const BASE32_LOWER: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
        let mut domain = String::from("env1.");
        let mut pending = 0u16;
        let mut bits = 0;
        for byte in digest {
            pending = (pending << 8) | u16::from(byte);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                let index = usize::from((pending >> bits) & 31);
                domain.push(char::from(BASE32_LOWER[index]));
            }
        }
        // SHA-256 supplies 256 bits, leaving one bit for the last symbol.
        let index = usize::from((pending & 1) << 4);
        domain.push(char::from(BASE32_LOWER[index]));
        Self::parse(domain)
    }

    pub fn parse(value: impl Into<String>) -> Result<Self, NativeTrustFailureKind> {
        let value = value.into();
        let bytes = value.as_bytes();
        if !(1..=64).contains(&bytes.len()) || !value.is_ascii() {
            return Err(NativeTrustFailureKind::InvalidDeploymentId);
        }
        let first = bytes[0];
        let last = bytes[bytes.len() - 1];
        if !first.is_ascii_lowercase() && !first.is_ascii_digit()
            || !last.is_ascii_lowercase() && !last.is_ascii_digit()
            || !bytes.iter().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(*byte, b'.' | b'_' | b'-')
            })
        {
            return Err(NativeTrustFailureKind::InvalidDeploymentId);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for DeploymentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("DeploymentId")
            .field(&self.0)
            .finish()
    }
}

impl fmt::Display for DeploymentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Validated secret input. This wrapper never exposes its source value; only
/// `NativeTrust` consumes it at the cryptographic construction boundary.
#[derive(Clone)]
pub struct ValidatedSharedSecret(SecretValue);

impl ValidatedSharedSecret {
    pub fn new(value: SecretValue) -> Result<Self, NativeTrustFailureKind> {
        if value.expose_secret().len() < 32 {
            return Err(NativeTrustFailureKind::InvalidSharedSecret);
        }
        Ok(Self(value))
    }

    pub(crate) fn expose_for_kdf(&self) -> &[u8] {
        self.0.expose_secret().as_bytes()
    }
}

impl fmt::Debug for ValidatedSharedSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ValidatedSharedSecret(REDACTED)")
    }
}

#[cfg(test)]
mod tests {
    use super::{DeploymentId, NativeTrustFailureKind, SecretValue, ValidatedSharedSecret};

    #[test]
    fn environment_domain_keeps_every_input_byte() {
        let long = "x".repeat(257);
        let vectors = [
            (
                "blue_".to_owned(),
                "env1.lusqjjglyhmkkk4hk3hx4twfgb3prcrv5frvhvw4lxrl6mtblyla",
            ),
            (
                format!("{long}_"),
                "env1.pq3ykz5eyeev7npa365tauys2gkz3hyo3gfvluh6fnsiwqhmlj6q",
            ),
            (
                format!("{long}1"),
                "env1.7wqoyui5y7lbd6copaxdavus3rebzcjoutp7qeuuun6ffndmy7xq",
            ),
        ];
        for (input, expected) in vectors {
            let domain = DeploymentId::from_node_environment(&input).unwrap();
            assert_eq!(domain.as_str(), expected);
            assert_eq!(domain.as_str().len(), 57);
        }
    }

    #[test]
    fn environment_and_native_domain_have_distinct_grammars() {
        for invalid in [
            "",
            "_blue",
            "Uppercase",
            "hyphen-name",
            "dot.name",
            "内部",
            " x",
        ] {
            assert_eq!(
                DeploymentId::from_node_environment(invalid),
                Err(NativeTrustFailureKind::InvalidDeploymentId),
            );
        }
        assert!(DeploymentId::from_node_environment("0_x").is_ok());
        assert!(DeploymentId::from_node_environment(&"x".repeat(65)).is_ok());
    }

    #[test]
    fn shared_secret_accepts_full_utf8_without_a_maximum() {
        assert_eq!(
            ValidatedSharedSecret::new(SecretValue::new("é".repeat(15))).unwrap_err(),
            NativeTrustFailureKind::InvalidSharedSecret,
        );
        let exactly_32_bytes = "é".repeat(16);
        assert!(ValidatedSharedSecret::new(SecretValue::new(exactly_32_bytes)).is_ok());

        let input = format!(" clé {} 秘密 ", "x".repeat(4097));
        let secret = ValidatedSharedSecret::new(SecretValue::new(input.clone())).unwrap();
        assert_eq!(secret.expose_for_kdf(), input.as_bytes());
        assert_eq!(format!("{secret:?}"), "ValidatedSharedSecret(REDACTED)");
    }
}
