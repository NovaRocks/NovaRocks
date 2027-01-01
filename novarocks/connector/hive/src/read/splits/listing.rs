// SPDX-License-Identifier: Apache-2.0

//! Interpret a listing relative to one location. A zero-length target must
//! remain visible until the manifest has checked its existence.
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

pub(super) fn files<'a>(
    listing: &'a Listing,
    request: &'a ConnectorRequestContext,
    directory: &'a str,
    recursive: bool,
    ignore_absent: bool,
    stop: &'a FileCancellation,
) -> BoxStream<'a, Result<Status, Error>> {
    Box::pin(async_stream::try_stream! {
        let root = prefix(directory);
        let mut entries = listing.storage.list(request, directory, recursive, stop).await?;
        let mut found = false;
        while let Some(entry) = entries.next().await {
            stop.check()?;
            let (path, size, is_dir, modified, archive) = entry?.into_parts();
            if is_dir || !listing.settings.glacier.allows(archive) || !visible(&root, &path, recursive) {
                continue;
            }
            found = true;
            let modified_ms = modified.ok_or_else(|| {
                Error::new(Kind::CorruptData, "Missing object modification time")
            })?;
            yield Status { path, size, modified_ms };
        }
        if !found && !ignore_absent
            && listing.storage.directory_exists(request, directory, stop).await? == Some(false)
        {
            Err(Error::new(Kind::NotFound, "HIVE_FILE_NOT_FOUND: Partition location does not exist")
                .with_public_failure_detail())?;
        }
    })
}
