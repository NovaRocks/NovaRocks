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

//! Read-only access to the JKS container: big-endian entries, followed by a
//! password-keyed SHA-1 digest. Every length is checked against the remaining
//! input before use, and none of them sizes an allocation.

use ring::digest;
use spki::{
    AlgorithmIdentifierRef,
    der::{Reader, SliceReader, asn1::OctetStringRef},
};

pub(super) const MAGIC: [u8; 4] = [0xfe, 0xed, 0xfe, 0xed];
const DIGEST: usize = 20;
const KEY_PROTECTOR: &str = "1.3.6.1.4.1.42.2.17.1.1";
const INVALID: &str = "The JKS store is damaged or unsupported";
const PASSWORD: &str = "The JKS store is damaged or its password is incorrect";

pub(super) enum Entry<'a> {
    Key {
        protected: &'a [u8],
        chain: Vec<&'a [u8]>,
    },
    Trusted(&'a [u8]),
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], &'static str> {
        let (head, tail) = self.0.split_at_checked(len).ok_or(INVALID)?;
        self.0 = tail;
        Ok(head)
    }

    fn number(&mut self) -> Result<u32, &'static str> {
        let bytes = self.take(4)?.try_into().expect("four bytes");
        Ok(u32::from_be_bytes(bytes))
    }

    fn block(&mut self) -> Result<&'a [u8], &'static str> {
        let len = self.number()?;
        self.take(usize::try_from(len).map_err(|_| INVALID)?)
    }

    fn text(&mut self) -> Result<&'a [u8], &'static str> {
        let bytes = self.take(2)?.try_into().expect("two bytes");
        self.take(usize::from(u16::from_be_bytes(bytes)))
    }

    fn certificate(&mut self, version: u32) -> Result<&'a [u8], &'static str> {
        if version == 2 && self.text()? != b"X.509" {
            return Err(INVALID);
        }
        self.block()
    }
}

fn keyed(password: &str) -> digest::Context {
    let mut digest = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    for unit in password.encode_utf16() {
        digest.update(&unit.to_be_bytes());
    }
    digest
}

/// Without a password the entries are readable, but their integrity is unchecked.
pub(super) fn read<'a>(
    bytes: &'a [u8],
    password: Option<&str>,
) -> Result<Vec<Entry<'a>>, &'static str> {
    let split = bytes.len().checked_sub(DIGEST).ok_or(INVALID)?;
    let (body, expected) = bytes.split_at(split);
    let mut input = Input(body);
    if input.take(MAGIC.len())? != MAGIC {
        return Err(INVALID);
    }
    if let Some(password) = password {
        let mut digest = keyed(password);
        digest.update(b"Mighty Aphrodite");
        digest.update(body);
        if digest.finish().as_ref() != expected {
            return Err(PASSWORD);
        }
    }
    let version = input.number()?;
    if !matches!(version, 1 | 2) {
        return Err(INVALID);
    }
    let mut entries = Vec::new();
    for _ in 0..input.number()? {
        let kind = input.number()?;
        input.text()?; // alias
        input.take(8)?; // creation date
        entries.push(match kind {
            1 => {
                let protected = input.block()?;
                let mut chain = Vec::new();
                for _ in 0..input.number()? {
                    chain.push(input.certificate(version)?);
                }
                Entry::Key { protected, chain }
            }
            2 => Entry::Trusted(input.certificate(version)?),
            _ => return Err(INVALID),
        });
    }
    if !input.0.is_empty() {
        return Err(INVALID);
    }
    Ok(entries)
}

/// Recover the PKCS#8 key: salt, key XOR a chained SHA-1 stream, checksum.
pub(super) fn unprotect(protected: &[u8], password: &str) -> Result<Vec<u8>, &'static str> {
    // PKCS#8 EncryptedPrivateKeyInfo.
    let (algorithm, data) = SliceReader::new(protected)
        .and_then(|mut der| {
            der.sequence(|info| {
                let algorithm: AlgorithmIdentifierRef<'_> = info.decode()?;
                Ok((algorithm, info.decode::<OctetStringRef<'_>>()?))
            })
        })
        .map_err(|_| INVALID)?;
    if algorithm.oid.to_string() != KEY_PROTECTOR {
        return Err(INVALID);
    }
    let mut data = Input(data.as_bytes());
    let salt = data.take(DIGEST)?;
    let len = data.0.len().checked_sub(DIGEST).ok_or(INVALID)?;
    let sealed = data.take(len)?;
    let secret = keyed(password);
    let mut plain = Vec::with_capacity(sealed.len());
    let mut previous = salt.to_vec();
    for chunk in sealed.chunks(DIGEST) {
        let mut next = secret.clone();
        next.update(&previous);
        previous = next.finish().as_ref().to_vec();
        plain.extend(chunk.iter().zip(&previous).map(|(a, b)| a ^ b));
    }
    let mut check = secret;
    check.update(&plain);
    if check.finish().as_ref() != data.0 {
        return Err("The JKS private key is damaged or has another password");
    }
    Ok(plain)
}
