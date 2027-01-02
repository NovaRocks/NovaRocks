// SPDX-License-Identifier: Apache-2.0

//! Interpret a listing relative to one location. A zero-length target must
//! remain visible until the manifest has checked its existence.
use super::cache::Lookup;
use super::*;
use crate::properties::GlacierFilter;
use novarocks_fs::S3Archive;

pub(super) fn prefix(directory: &str) -> String {
    if directory.ends_with('/') {
        directory.to_owned()
    } else {
        format!("{directory}/")
    }
}
pub(super) fn visible(root: &str, path: &str, recursive: bool) -> bool {
    path.strip_prefix(root).is_some_and(|name| {
        !name.is_empty()
            && !name.ends_with('/')
            && (recursive || !name.contains('/'))
            && name.split('/').all(|part| !part.starts_with(['.', '_']))
    })
}

impl GlacierFilter {
    pub(super) fn allows(self, archive: Option<S3Archive>) -> bool {
        match (self, archive) {
            (Self::All, _) | (_, None) => true,
            (Self::NonGlacier, Some(_)) => false,
            (
                Self::NonGlacierAndRestored,
                Some(S3Archive::Glacier { restored } | S3Archive::DeepArchive { restored }),
            ) => restored,
        }
    }
}

#[derive(Clone)]
pub(super) struct Status {
    pub(super) path: String,
    pub(super) size: u64,
    pub(super) modified_ms: i64,
}

pub(super) struct Files<'a> {
    pub(super) cached: bool,
    pub(super) entries: BoxStream<'a, Result<Status, Error>>,
}

pub(super) async fn files<'a>(
    listing: &'a Listing,
    request: &'a ConnectorRequestContext,
    table: &'a SchemaTableName,
    directory: &'a str,
    recursive: bool,
    ignore_absent: bool,
    mut scan: DirectoryScan<'a>,
) -> Result<Files<'a>, Error> {
    let stop = scan.stop;
    // RoleStorage resolves the exact prefix for this request. Its object
    // stream sends the first LIST only when polled, which a hit never does.
    let mut remote = listing
        .storage
        .list(request, directory, recursive, stop)
        .await?;
    stop.check()?;
    let root = prefix(directory);
    let mut lookup = listing.file_cache.lookup(request, table, &root, recursive);
    let cached = matches!(lookup, Lookup::Hit(_));
    let entries = Box::pin(async_stream::try_stream! {
        let mut cursor = 0;
        let mut found = false;
        loop {
            // Dropping a partially enumerated directory must not publish
            // its prefix to the shared cache, even on an all-hidden page.
            if !scan.allows()? {
                return;
            }
            let entry = match &mut lookup {
                Lookup::Hit(data) => {
                    let Some(entry) = data.files.get(cursor) else { break };
                    cursor += 1;
                    entry.clone()
                }
                Lookup::Miss(load) => {
                    let Some(entry) = remote.next().await else { break };
                    let entry = entry?;
                    if entry.is_dir() || !listing.settings.glacier.allows(entry.archive()) {
                        continue;
                    }
                    load.push(&entry);
                    entry
                }
            };
            let (path, size, _, modified, _) = entry.into_parts();
            if !visible(&root, &path, recursive) {
                continue;
            }
            found = true;
            let modified_ms = modified.ok_or_else(|| {
                Error::new(Kind::CorruptData, "Missing object modification time")
            })?;
            yield Status { path, size, modified_ms };
        }
        if !scan.allows()? {
            return;
        }
        if !found && !ignore_absent
            && !matches!(&lookup, Lookup::Hit(data) if data.checked_absence)
            && listing.storage.directory_exists(request, directory, stop).await? == Some(false)
        {
            Err(Error::new(Kind::NotFound, "HIVE_FILE_NOT_FOUND: Partition location does not exist")
                .with_public_failure_detail())?;
        }
        stop.check()?;
        if let Lookup::Miss(load) = lookup {
            load.finish(!ignore_absent);
        }
    });
    Ok(Files { cached, entries })
}

#[cfg(test)]
mod tests;
