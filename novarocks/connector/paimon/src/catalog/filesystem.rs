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

//! Filesystem catalog layout is used only for discovery. Schema and
//! snapshot semantics belong to paimon-rust.
use super::*;
use crate::file_io::sdk_error;
use paimon::table::SchemaManager;
use std::collections::BTreeSet;

fn child<'a>(root: &str, path: &'a str) -> Result<&'a str> {
    path.strip_prefix(root)
        .and_then(|tail| tail.strip_prefix('/'))
        .and_then(|tail| tail.strip_suffix('/'))
        .filter(|tail| !tail.is_empty() && !tail.contains('/'))
        .ok_or_else(|| Error::new(Kind::PermissionDenied, "invalid Paimon directory listing"))
}

impl Session {
    async fn directories(&self, root: &str, suffix: &str) -> Result<BTreeSet<String>> {
        let entries = self.io.sdk().list_status(root).await.map_err(sdk_error)?;
        let mut names = BTreeSet::new();
        for entry in entries.into_iter().filter(|entry| entry.is_dir) {
            let name = child(root, &entry.path)?;
            if let Some(name) = name.strip_suffix(suffix).filter(|name| ordinary(name)) {
                names.insert(name.to_string());
            }
        }
        Ok(names)
    }

    pub(super) async fn databases(&self) -> Result<BTreeSet<String>> {
        if let Some(hms) = &self.registration {
            return hms.databases().await;
        }
        self.directories(&self.root, ".db").await
    }

    pub(super) async fn tables(&self, name: &str) -> Result<Vec<String>> {
        if let Some(hms) = &self.registration {
            return hms.tables(name).await;
        }
        let db = self.database(name)?;
        if !self.databases().await?.contains(name) {
            return Err(Error::new(Kind::NotFound, "Paimon database does not exist"));
        }
        let mut result = Vec::new();
        for table in self.directories(&db, "").await? {
            if self.exists(&format!("{db}/{table}")).await? {
                result.push(table);
            }
        }
        Ok(result)
    }

    pub(super) async fn exists(&self, location: &str) -> Result<bool> {
        let manager = SchemaManager::new(self.io.sdk().clone(), location.to_owned());
        Ok(!manager.list_all_ids().await.map_err(sdk_error)?.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listings_are_exactly_one_level_below_the_requested_parent() {
        let root = "s3://bucket/root";
        assert_eq!(child(root, "s3://bucket/root/db.db/").unwrap(), "db.db");
        for path in [
            "s3://bucket/root2/db.db/",
            "s3://bucket/root//",
            "s3://bucket/root/db.db/t/",
            "s3://bucket/root/db.db",
        ] {
            assert_eq!(
                child(root, path).unwrap_err().kind(),
                Kind::PermissionDenied
            );
        }
    }
}
