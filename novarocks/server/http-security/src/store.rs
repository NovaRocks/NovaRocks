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

//! The password cache belongs to the file generation, never to the process.

use super::config::{GroupCase, GroupFile, PasswordFile};
use crate::compute::ComputePool;
use base64::Engine;
use lru::LruCache;
use novarocks_http_access::AuthenticationError::{self, Unavailable};
use novarocks_secret::SecretValue;
use ring::{hmac, pbkdf2};
use std::{
    collections::{BTreeSet, HashMap},
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex},
};

enum Hash {
    Bcrypt(String),
    Pbkdf2(NonZeroU32, Vec<u8>, Vec<u8>),
}

impl Hash {
    fn parse(encoded: &str) -> Option<Self> {
        if encoded.starts_with('$') {
            let parts = encoded.parse::<bcrypt::HashParts>().ok()?;
            // HashParts accepts non-canonical delimiters and defers Base64
            // decoding to verification. Validate the whole file at load time.
            if !encoded.is_ascii()
                || encoded.len() != 60
                || !matches!(&encoded[..4], "$2a$" | "$2b$" | "$2y$" | "$2x$")
                || !encoded[4..6].bytes().all(|b| b.is_ascii_digit())
                || !(8..=31).contains(&parts.get_cost())
            {
                return None;
            }
            bcrypt::BASE_64.decode(&encoded[7..29]).ok()?;
            bcrypt::BASE_64.decode(&encoded[29..]).ok()?;
            return Some(Self::Bcrypt(encoded.into()));
        }
        let (rounds, data) = encoded.split_once(':')?;
        let (salt, hash) = data.split_once(':')?;
        let rounds = rounds.parse::<i32>().ok()?;
        if rounds < 1000
            || salt.is_empty()
            || hash.is_empty()
            || data.bytes().any(|b| b.is_ascii_uppercase())
        {
            return None;
        }
        Some(Self::Pbkdf2(
            NonZeroU32::new(rounds as u32)?,
            hex::decode(salt).ok()?,
            hex::decode(hash).ok()?,
        ))
    }

    fn matches(&self, password: &str) -> Result<bool, AuthenticationError> {
        match self {
            Self::Bcrypt(encoded) => bcrypt::verify(password, encoded).map_err(|_| Unavailable),
            Self::Pbkdf2(rounds, salt, hash) => Ok(pbkdf2::verify(
                pbkdf2::PBKDF2_HMAC_SHA1,
                *rounds,
                salt,
                password.as_bytes(),
                hash,
            )
            .is_ok()),
        }
    }
}

pub(super) struct PasswordStore {
    users: HashMap<String, Arc<Hash>>,
    cache: Option<Mutex<LruCache<[u8; 32], bool>>>,
}

impl PasswordStore {
    pub(super) fn load(config: &PasswordFile) -> Result<Self, String> {
        let text = std::fs::read_to_string(&config.path)
            .map_err(|e| format!("cannot read file.password-file ({})", e.kind()))?;
        let mut users = HashMap::new();
        for (i, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let invalid = || format!("invalid file.password-file entry at line {}", i + 1);
            let (user, encoded) = line.split_once(':').ok_or_else(invalid)?;
            let hash = Hash::parse(encoded).ok_or_else(invalid)?;
            if user.is_empty() || users.insert(user.to_owned(), Arc::new(hash)).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self {
            users,
            cache: NonZeroUsize::new(config.cache_size)
                .map(|size| Mutex::new(LruCache::sparse(size))),
        })
    }

    pub(super) async fn verify(
        &self,
        user: &str,
        password: &SecretValue,
        key: &hmac::Key,
        pool: &ComputePool,
    ) -> Result<bool, AuthenticationError> {
        let mut mac = hmac::Context::with_key(key);
        mac.update(&user.len().to_be_bytes());
        mac.update(user.as_bytes());
        mac.update(password.expose_secret().as_bytes());
        let tag: [u8; 32] = mac.sign().as_ref().try_into().expect("SHA-256 tag");
        if let Some(cache) = &self.cache
            && let Some(hit) = cache
                .lock()
                .expect("authentication cache")
                .get(&tag)
                .copied()
        {
            return Ok(hit);
        }
        let valid = match self.users.get(user).cloned() {
            None => false,
            Some(hash) => {
                let password = password.clone();
                pool.run(move || hash.matches(password.expose_secret()))
                    .await??
            }
        };
        if let Some(cache) = &self.cache {
            cache.lock().expect("authentication cache").put(tag, valid);
        }
        Ok(valid)
    }
}

pub(super) type Groups = HashMap<String, BTreeSet<String>>;

pub(super) fn load_groups(config: &GroupFile) -> Result<Groups, String> {
    let text = std::fs::read_to_string(&config.path)
        .map_err(|e| format!("cannot read file.group-file ({})", e.kind()))?;
    let mut groups = Groups::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (group, users) = line
            .split_once(':')
            .filter(|(group, _)| !group.trim().is_empty())
            .ok_or_else(|| format!("invalid file.group-file entry at line {}", i + 1))?;
        let group = match config.case {
            GroupCase::Keep => group.trim().to_owned(),
            GroupCase::Upper => group.trim().to_uppercase(),
            GroupCase::Lower => group.trim().to_lowercase(),
        };
        for user in users
            .split(',')
            .map(str::trim)
            .filter(|user| !user.is_empty())
        {
            groups.entry(user.into()).or_default().insert(group.clone());
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests;
