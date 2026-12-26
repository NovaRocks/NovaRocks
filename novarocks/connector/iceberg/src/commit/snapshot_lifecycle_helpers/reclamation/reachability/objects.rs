// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Object identity in one table's storage binding. A key is for comparison only.
//! The original URI stays with the winning source through authorization.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::path::{Component, Path, PathBuf};

use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_fs::{FsLocation, FsScheme};

use super::{ExpiredFiles, FormatHint};
use crate::opendal::raw::normalize_path;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum ObjectKey {
    Local(PathBuf),
    ObjectStore(String, String),
    Hdfs(String, String),
}

impl ObjectKey {
    pub(super) fn parse(uri: &str) -> Result<Self, ConnectorError> {
        let location = FsLocation::parse(uri).map_err(ConnectorError::from)?;
        let invalid = || {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Cannot determine the physical address of an Iceberg file",
            )
        };
        match location.scheme() {
            FsScheme::ObjectStore => {
                // The binding fixes the endpoint and protocol. FsAccessHandle
                // strips leading slashes, then OpenDAL normalizes the key.
                let bucket = location.authority().ok_or_else(invalid)?;
                let key = location.path().trim_start_matches('/');
                if key.trim().is_empty() {
                    return Err(invalid());
                }
                Ok(Self::ObjectStore(bucket.to_owned(), normalize_path(key)))
            }
            FsScheme::Hdfs => {
                // Match parse_hdfs_selection. The user affects access to a
                // name node, not the identity of a file on it.
                let url = url::Url::parse(location.original()).map_err(|_| invalid())?;
                let host = url.host_str().ok_or_else(invalid)?;
                let key = url.path().trim_start_matches('/');
                if url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || key.is_empty()
                {
                    return Err(invalid());
                }
                let authority = match url.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_owned(),
                };
                Ok(Self::Hdfs(authority, normalize_path(key)))
            }
            FsScheme::Local => {
                // The local operator canonicalizes its root. Folding ".." here
                // would guess where a symlink points, and keeping it verbatim
                // could hide a live alias.
                let path = Path::new(location.path().trim());
                if path.components().any(|part| part == Component::ParentDir) {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Cannot compare a local Iceberg file through a parent directory without resolving symlinks",
                    ));
                }
                let path = std::path::absolute(path).map_err(|_| invalid())?;
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or_else(invalid)?;
                Ok(Self::Local(path.with_file_name(normalize_path(name))))
            }
        }
    }
}

#[derive(Copy, Clone, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Category {
    Content,
    Statistics,
}

pub(super) struct Candidate {
    pub(super) uri: String,
    pub(super) category: Category,
    pub(super) format: FormatHint,
}

pub(super) type Candidates = BTreeMap<ObjectKey, Candidate>;
pub(super) type Paths = BTreeMap<ObjectKey, String>;

impl Candidate {
    pub(super) fn merge(self, pending: &mut Candidates, key: ObjectKey) {
        match pending.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(self);
            }
            Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                // Keep the strongest reason to scan data, even when it came
                // from the source whose URI did not win.
                current.format = current.format.max(self.format);
                if (self.category, &self.uri) < (current.category, &current.uri) {
                    current.category = self.category;
                    current.uri = self.uri;
                }
            }
        }
    }
}

impl ExpiredFiles {
    pub(super) fn collect(pending: Candidates, mut manifests: Paths, mut lists: Paths) -> Self {
        let mut files = Self::default();
        for (key, candidate) in pending {
            match candidate.category {
                Category::Content => {
                    manifests.remove(&key);
                    lists.remove(&key);
                    files.content.push(candidate.uri);
                }
                Category::Statistics => {
                    if !manifests.contains_key(&key) && !lists.contains_key(&key) {
                        files.statistics.push(candidate.uri);
                    }
                }
            }
        }
        for (key, uri) in manifests {
            lists.remove(&key);
            files.manifests.push(uri);
        }
        files.manifest_lists.extend(lists.into_values());
        files
    }
}
