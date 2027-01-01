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

//! The installed static package, read once before the listeners start. Requests
//! look up public paths in memory and never reach the file system.

use crate::compression;
use axum::http::HeaderValue;
use bytes::Bytes;
use std::{
    collections::HashMap,
    fmt, fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};
use walkdir::WalkDir;

const ENTRY: &str = "index.html";
/// Only these trees are public. Other top-level files stay unregistered.
const PUBLIC_TREES: [&str; 2] = ["assets", "static"];

/// What the installation directory holds, decided without reading the package.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Installation {
    Missing,
    Empty,
    Present,
}

/// A fault at one logical path of the installation tree.
#[derive(Debug)]
pub struct InstallationError {
    path: PathBuf,
    error: io::Error,
}

impl InstallationError {
    fn new(path: impl Into<PathBuf>, error: io::Error) -> Self {
        Self {
            path: path.into(),
            error,
        }
    }

    fn layout(path: impl Into<PathBuf>, kind: ErrorKind, reason: &'static str) -> Self {
        Self::new(path, io::Error::new(kind, reason))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn kind(&self) -> ErrorKind {
        self.error.kind()
    }

    pub fn reason(&self) -> String {
        self.error.to_string()
    }
}

impl fmt::Display for InstallationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.error)
    }
}

impl std::error::Error for InstallationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl Installation {
    pub fn inspect(root: &Path) -> Result<Self, InstallationError> {
        // A dangling link is an installation fault, not an absent installation.
        match fs::symlink_metadata(root) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Self::Missing),
            Err(e) => return Err(InstallationError::new(root, e)),
            Ok(_) => directory(root)?,
        }
        match fs::read_dir(root).and_then(|mut entries| entries.next().transpose()) {
            Ok(None) => Ok(Self::Empty),
            Ok(Some(_)) => Ok(Self::Present),
            Err(e) => Err(InstallationError::new(root, e)),
        }
    }
}

fn target(path: &Path) -> Result<fs::Metadata, InstallationError> {
    fs::metadata(path).map_err(|e| InstallationError::new(path, e))
}

fn directory(path: &Path) -> Result<(), InstallationError> {
    if target(path)?.is_dir() {
        Ok(())
    } else {
        Err(InstallationError::layout(
            path,
            ErrorKind::NotADirectory,
            "expected a directory",
        ))
    }
}

#[derive(Clone, Debug)]
pub struct Asset {
    pub body: Bytes,
    /// Present when it is smaller than the body.
    pub gzip: Option<Bytes>,
    pub media_type: HeaderValue,
}

/// Public request path to the bytes read at startup.
pub struct AssetTable(HashMap<String, Asset>);

impl AssetTable {
    pub const ENTRY_PATH: &'static str = "/ui/";

    /// Links are followed and every entry keeps its logical path in the tree.
    /// Any fault below the public trees rejects the whole package.
    pub fn load(root: &Path) -> Result<Self, InstallationError> {
        directory(root)?;
        let entry = root.join(ENTRY);
        if !target(&entry)?.is_file() {
            return Err(InstallationError::layout(
                entry,
                ErrorKind::InvalidInput,
                "expected a regular file",
            ));
        }
        let mut table = HashMap::from([(Self::ENTRY_PATH.to_owned(), read(&entry)?)]);
        for tree in PUBLIC_TREES {
            let tree = root.join(tree);
            directory(&tree)?;
            for item in WalkDir::new(&tree).follow_links(true) {
                let item = item.map_err(|e| {
                    let path = e.path().unwrap_or(&tree).to_owned();
                    InstallationError::new(path, e.into())
                })?;
                if item.file_type().is_file() {
                    table.insert(public_path(root, item.path())?, read(item.path())?);
                }
            }
        }
        Ok(Self(table))
    }

    pub fn get(&self, public_path: &str) -> Option<&Asset> {
        self.0.get(public_path)
    }
}

fn public_path(root: &Path, file: &Path) -> Result<String, InstallationError> {
    let logical = file.strip_prefix(root).unwrap_or(file);
    let mut public = String::from("/ui");
    for part in logical {
        let part = part.to_str().ok_or_else(|| {
            InstallationError::layout(file, ErrorKind::InvalidFilename, "expected a UTF-8 name")
        })?;
        public.push('/');
        public.push_str(part);
    }
    Ok(public)
}

fn read(path: &Path) -> Result<Asset, InstallationError> {
    let failed = |e: io::Error| InstallationError::new(path, e);
    let media_type = mime_guess::from_path(path).first_or_octet_stream();
    let body = fs::read(path).map_err(failed)?;
    Ok(Asset {
        gzip: compression::smaller(&body).map_err(failed)?,
        body: body.into(),
        media_type: HeaderValue::from_str(media_type.as_ref())
            .map_err(|e| failed(io::Error::other(e)))?,
    })
}
