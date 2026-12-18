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

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use novarocks_catalog_types::naming;
use novarocks_connector_types::ConnectorInstanceId;

/// One enabled definition, using the original directory entry paths.
#[derive(Debug, Eq, PartialEq)]
pub enum CatalogFiles {
    Trino {
        properties: PathBuf,
        extension: Option<PathBuf>,
    },
    NovaRocks {
        properties: PathBuf,
    },
}

impl CatalogFiles {
    pub(super) fn properties(&self) -> &Path {
        match self {
            Self::Trino { properties, .. } | Self::NovaRocks { properties } => properties,
        }
    }
}

#[cfg(test)]
fn discover(
    root: &Path,
    config_dir: Option<&Path>,
    disabled_catalogs: &[String],
    skip_catalogs: &[String],
) -> Result<BTreeMap<ConnectorInstanceId, CatalogFiles>> {
    let public_dir = root.join(config_dir.unwrap_or_else(|| Path::new("catalog")));
    discover_static(
        root,
        &public_dir,
        config_dir.is_some(),
        disabled_catalogs,
        skip_catalogs,
    )
}

pub(super) fn discover_static(
    root: &Path,
    public_dir: &Path,
    public_explicit: bool,
    disabled_catalogs: &[String],
    skip_catalogs: &[String],
) -> Result<BTreeMap<ConnectorInstanceId, CatalogFiles>> {
    let private_root = root.join("novarocks");
    let public = property_files(public_dir, !public_explicit)?;
    let mut extensions = property_files(&private_root.join("catalog-extensions"), true)?;
    let private = property_files(&private_root.join("catalog"), true)?;

    let reserved_filename = format!("{}.properties", naming::SYSTEM_CATALOG);
    for files in [&public, &extensions, &private] {
        if let Some(path) = files.get(OsStr::new(&reserved_filename)) {
            bail!("reserved catalog name in {}", path.display());
        }
    }

    let skipped = |filename: &OsStr| {
        property_name(filename).is_some_and(|name| {
            disabled_catalogs
                .iter()
                .chain(skip_catalogs)
                .any(|candidate| name == candidate)
        })
    };

    let mut definitions = BTreeMap::new();
    for (basename, properties) in public {
        let extension = extensions.remove(&basename);
        if !skipped(&basename) {
            let name = catalog_name(&basename, &properties)?;
            definitions.insert(
                name,
                CatalogFiles::Trino {
                    properties,
                    extension,
                },
            );
        }
    }
    for (basename, properties) in private {
        if skipped(&basename) {
            continue;
        }
        let name = catalog_name(&basename, &properties)?;
        match definitions.entry(name) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(CatalogFiles::NovaRocks { properties });
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                bail!(
                    "duplicate catalog definition in {} and {}",
                    entry.get().properties().display(),
                    properties.display(),
                );
            }
        }
    }
    for (basename, extension) in extensions {
        if !skipped(&basename) {
            catalog_name(&basename, &extension)?;
            bail!(
                "catalog extension has no enabled Trino definition: {}",
                extension.display(),
            );
        }
    }
    Ok(definitions)
}

fn catalog_name(filename: &OsStr, path: &Path) -> Result<ConnectorInstanceId> {
    let name = property_name(filename)
        .ok_or_else(|| anyhow!("catalog filename is not UTF-8: {}", path.display()))?;
    if name == naming::DEFAULT_CATALOG {
        bail!(
            "catalog definition conflicts with the built-in catalog: {}",
            path.display()
        );
    }
    ConnectorInstanceId::try_from_canonical(name)
        .with_context(|| format!("invalid catalog filename: {}", path.display()))
}

fn property_name(filename: &OsStr) -> Option<&str> {
    // Strip only the exact suffix. Path::file_stem would treat '.properties'
    // as the stem and hide an invalid empty name.
    filename.to_str()?.strip_suffix(".properties")
}

fn property_files(directory: &Path, optional: bool) -> Result<BTreeMap<OsString, PathBuf>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if optional && error.kind() == ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read catalog directory {}", directory.display()));
        }
    };
    let mut files = BTreeMap::new();
    for entry in entries {
        let entry = entry
            .with_context(|| format!("enumerate catalog directory {}", directory.display()))?;
        let filename = entry.file_name();
        if !filename.as_encoded_bytes().ends_with(b".properties") {
            continue;
        }
        let path = entry.path();
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("inspect catalog file {}", path.display()));
            }
        };
        if metadata.is_file() {
            files.insert(filename, path);
        }
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(root: &Path, relative: &str) -> PathBuf {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, "").unwrap();
        path
    }

    #[test]
    fn role_root_controls_the_public_and_nova_directories() {
        let root = tempfile::tempdir().unwrap();
        let public = file(root.path(), "custom/ lake.ä-one .properties");
        let extension = file(
            root.path(),
            "novarocks/catalog-extensions/ lake.ä-one .properties",
        );
        let private = file(root.path(), "novarocks/catalog/scratch.properties");
        file(root.path(), "custom/nested/ignore.properties");
        file(root.path(), "custom/ignore.toml");

        let files = discover(root.path(), Some(Path::new("custom")), &[], &[]).unwrap();
        assert_eq!(
            files,
            BTreeMap::from([
                (
                    ConnectorInstanceId::try_from_canonical(" lake.ä-one ").unwrap(),
                    CatalogFiles::Trino {
                        properties: public,
                        extension: Some(extension)
                    },
                ),
                (
                    ConnectorInstanceId::try_from_canonical("scratch").unwrap(),
                    CatalogFiles::NovaRocks {
                        properties: private
                    },
                ),
            ])
        );
    }

    #[test]
    fn disabled_entries_are_skipped_before_validation_except_for_system() {
        let root = tempfile::tempdir().unwrap();
        file(root.path(), "catalog/default_catalog.properties");
        file(root.path(), "catalog/Skip-Me.properties");
        file(
            root.path(),
            "novarocks/catalog-extensions/Skip-Me.properties",
        );
        let read = || {
            discover(
                root.path(),
                None,
                &["default_catalog".into(), "system".into()],
                &["Skip-Me".into()],
            )
        };
        assert!(read().unwrap().is_empty());

        let path = file(root.path(), "catalog/system.properties");
        let error = read().unwrap_err().to_string();
        assert!(error.contains("reserved catalog name") && error.contains(path.to_str().unwrap()));
    }

    #[test]
    fn enabled_collisions_or_orphan_extensions_are_located() {
        let root = tempfile::tempdir().unwrap();
        assert!(discover(root.path(), None, &[], &[]).unwrap().is_empty());
        assert!(discover(root.path(), Some(Path::new("missing")), &[], &[]).is_err());

        let extension = file(root.path(), "novarocks/catalog-extensions/lake.properties");
        let error = discover(root.path(), None, &[], &[])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("no enabled Trino definition")
                && error.contains(extension.to_str().unwrap())
        );

        let public = file(root.path(), "catalog/lake.properties");
        let private = file(root.path(), "novarocks/catalog/lake.properties");
        let error = discover(root.path(), None, &[], &[])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(public.to_str().unwrap()) && error.contains(private.to_str().unwrap())
        );

        fs::remove_file(private).unwrap();
        let conflict = file(root.path(), "catalog/default_catalog.properties");
        let error = discover(root.path(), None, &[], &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains("built-in catalog") && error.contains(conflict.to_str().unwrap()));
    }

    #[cfg(unix)]
    #[test]
    fn configmap_symlinks_use_entry_names_and_require_regular_targets() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        file(root.path(), "catalog/..current/snapshot");
        symlink(
            "..current/snapshot",
            root.path().join("catalog/lake.properties"),
        )
        .unwrap();
        symlink("..missing", root.path().join("catalog/dangling.properties")).unwrap();
        symlink(
            "..current",
            root.path().join("catalog/directory.properties"),
        )
        .unwrap();

        let files = discover(root.path(), None, &[], &[]).unwrap();
        assert_eq!(
            files,
            BTreeMap::from([(
                ConnectorInstanceId::try_from_canonical("lake").unwrap(),
                CatalogFiles::Trino {
                    properties: root.path().join("catalog/lake.properties"),
                    extension: None,
                },
            )])
        );
    }
}
