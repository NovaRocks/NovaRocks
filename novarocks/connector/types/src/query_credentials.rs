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

//! Credentials for one original statement. Never part of an operation identity,
//! catalog manifest, session property, or plan.
use std::{collections::BTreeMap, fmt, sync::Arc};

use crate::CatalogHandle;

/// Raw fields are consumed when the coordinator admits the original request.
#[derive(Default)]
pub struct ExtraCredentials(BTreeMap<String, Arc<str>>);

impl ExtraCredentials {
    pub fn insert(&mut self, key: String, value: String) {
        self.0.insert(key, value.into());
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn select(self, mappings: &BTreeMap<CatalogHandle, CredentialNames>) -> QueryCredentials {
        let mut selected = BTreeMap::new();
        if !self.is_empty() {
            let resolve = |key: &Option<String>| key.as_ref().and_then(|k| self.0.get(k)).cloned();
            for (handle, keys) in mappings {
                let fields = LoginOverride {
                    user: resolve(&keys.user),
                    password: resolve(&keys.password),
                };
                if !fields.is_empty() {
                    selected.insert(handle.clone(), fields);
                }
            }
        }
        QueryCredentials::new(selected)
    }
}

#[derive(Clone, Default, Debug)]
pub struct CredentialNames {
    pub user: Option<String>,
    pub password: Option<String>,
}

#[derive(Clone, Default)]
pub struct LoginOverride {
    pub user: Option<Arc<str>>,
    pub password: Option<Arc<str>>,
}

impl LoginOverride {
    pub fn is_empty(&self) -> bool {
        self.user.is_none() && self.password.is_none()
    }
}

/// Only request-supplied fields, indexed by the exact catalog generation.
#[derive(Clone, Default)]
pub struct QueryCredentials(Option<Arc<BTreeMap<CatalogHandle, LoginOverride>>>);

impl QueryCredentials {
    pub fn new(fields: BTreeMap<CatalogHandle, LoginOverride>) -> Self {
        Self((!fields.is_empty()).then(|| Arc::new(fields)))
    }

    pub fn get(&self, handle: &CatalogHandle) -> Option<&LoginOverride> {
        self.0.as_ref()?.get(handle)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&CatalogHandle, &LoginOverride)> {
        self.0.iter().flat_map(|fields| fields.iter())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

impl fmt::Debug for ExtraCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ExtraCredentials(..)")
    }
}

impl fmt::Debug for LoginOverride {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LoginOverride(..)")
    }
}

impl fmt::Debug for QueryCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueryCredentials(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CATALOG_VERSION_BYTES, CatalogName, CatalogVersion};

    #[test]
    fn query_credentials_select_only_matching_catalog_versions_without_displaying_values() {
        let catalog = |name, version| {
            CatalogHandle::new(
                CatalogName::try_from_canonical(name).unwrap(),
                CatalogVersion::from_bytes([version; CATALOG_VERSION_BYTES]),
            )
        };
        let a = catalog("a", 1);
        let b = catalog("b", 1);
        let keys = CredentialNames {
            user: Some("shared".into()),
            password: Some("first".into()),
        };
        let mappings = [
            (a.clone(), keys.clone()),
            (
                b.clone(),
                CredentialNames {
                    password: None,
                    ..keys
                },
            ),
        ]
        .into();
        let mut extra = ExtraCredentials::default();
        extra.insert("shared".into(), "sample-account".into());
        extra.insert("first".into(), "sample-secret".into());
        extra.insert("other".into(), "unused-value".into());
        let debug = format!("{extra:?}");
        let selected = extra.select(&mappings);
        let first = selected.get(&a).unwrap();
        assert!(first.password.as_deref() == Some("sample-secret"));
        assert!(selected.get(&b).unwrap().user.as_deref() == Some("sample-account"));
        assert!(selected.get(&b).unwrap().password.is_none());
        assert!(selected.get(&catalog("a", 2)).is_none());
        assert!(selected.get(&catalog("c", 1)).is_none());
        for text in ["sample-secret", "sample-account", "unused-value"] {
            assert!(!format!("{debug} {selected:?} {first:?}").contains(text));
        }
    }
}
