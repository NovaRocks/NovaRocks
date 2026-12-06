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

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Binds the relative names, types and contents of a role template directory.
pub fn role_template_digest(root: &Path) -> Result<String> {
    ensure!(
        fs::symlink_metadata(root)?.file_type().is_dir(),
        "role template must be a directory: {}",
        root.display()
    );
    let mut entries = Vec::new();
    collect_entries(root, "", &mut entries)?;
    entries.sort_unstable_by(|a, b| a.relative.cmp(&b.relative));
    let mut digest = Sha256::new();
    digest.update(b"novarocks-role-template-v1\0");
    for entry in entries {
        digest.update(if entry.directory { b"d" } else { b"f" });
        digest.update((entry.relative.len() as u64).to_be_bytes());
        digest.update(entry.relative.as_bytes());
        if !entry.directory {
            let mut file = fs::File::open(&entry.path)?;
            let mut contents = Sha256::new();
            io::copy(&mut file, &mut contents)?;
            digest.update(contents.finalize());
        }
    }
    Ok(format!("{:x}", digest.finalize()))
}

struct Entry {
    relative: String,
    path: PathBuf,
    directory: bool,
}

fn collect_entries(directory: &Path, prefix: &str, entries: &mut Vec<Entry>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        ensure!(
            kind.is_dir() || kind.is_file(),
            "unexpected role template entry type: {}",
            path.display()
        );
        let name = entry.file_name();
        let name = name.to_str().context("role template entry must be UTF-8")?;
        let relative = format!("{prefix}{name}");
        if kind.is_dir() {
            collect_entries(&path, &format!("{relative}/"), entries)?;
        }
        entries.push(Entry {
            relative,
            path,
            directory: kind.is_dir(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_template_digest_includes_empty_directories_and_file_contents() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("fe")).unwrap();
        fs::write(
            root.path().join("fe/config.properties"),
            b"coordinator=true\n",
        )
        .unwrap();
        fs::create_dir_all(root.path().join("be/catalog")).unwrap();
        assert_eq!(
            role_template_digest(root.path()).unwrap(),
            "4844f6e95f2cbdb42275fea67ed5b9d615982525c753f7d4933fbbb972fce3bd"
        );
    }
}
