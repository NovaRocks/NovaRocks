// SPDX-License-Identifier: Apache-2.0

//! A manifest enumerates references, not a set of data files. Keep one
//! status slot per distinct target and one slot index per input line.
use super::{
    listing::{self, Status},
    *,
};
use novarocks_fs::{FileIdentity, FileReadRange, FsLocation, FsScheme};
use std::collections::BTreeMap;

fn malformed() -> Error {
    Error::new(
        Kind::CorruptData,
        "HIVE_BAD_DATA: Invalid Hive symlink location",
    )
    .with_public_failure_detail()
}

pub(super) fn target_parent(line: &str) -> Result<&str, Error> {
    let location = FsLocation::parse(line).map_err(|_| malformed())?;
    if location.scheme() != FsScheme::ObjectStore
        || location.original() != line
        || location.path().is_empty()
        || line.ends_with('/')
    {
        return Err(malformed());
    }
    // Include the separator. For example, p//f must list p//, not p/.
    let slash = line.rfind('/').ok_or_else(malformed)?;
    Ok(&line[..=slash])
}

#[derive(Default)]
struct Manifest {
    parents: BTreeMap<String, BTreeMap<String, usize>>,
    order: Vec<usize>,
    statuses: Vec<Option<Status>>,
}
impl Manifest {
    fn append(&mut self, bytes: &[u8], stop: &FileCancellation) -> Result<(), Error> {
        let mut body = std::str::from_utf8(bytes).map_err(|_| malformed())?;
        // Java readAllLines accepts CR, LF and CRLF. Whitespace inside
        // an object key is data. A blank line is not an object location.
        while !body.is_empty() {
            stop.check()?;
            let end = body.find(['\r', '\n']).unwrap_or(body.len());
            let (line, rest) = body.split_at(end);
            body = rest
                .strip_prefix("\r\n")
                .or_else(|| rest.strip_prefix(['\r', '\n']))
                .unwrap_or(rest);
            let parent = target_parent(line)?;
            let targets = self.parents.entry(parent.to_owned()).or_default();
            let slot = targets.entry(line.to_owned()).or_insert_with(|| {
                self.statuses.push(None);
                self.statuses.len() - 1
            });
            self.order.push(*slot);
        }
        Ok(())
    }
    fn references(self) -> impl Iterator<Item = Result<Status, Error>> {
        self.order.into_iter().map(move |index| {
            self.statuses[index].clone().ok_or_else(|| {
                Error::new(
                    Kind::NotFound,
                    "HIVE_FILE_NOT_FOUND: Hive symlink target is missing",
                )
                .with_public_failure_detail()
            })
        })
    }
}

pub(super) fn files<'a>(
    listing: &'a Listing,
    request: &'a ConnectorRequestContext,
    table: &'a SchemaTableName,
    directory: &'a str,
    mut scan: DirectoryScan<'a>,
) -> BoxStream<'a, Result<Status, Error>> {
    Box::pin(async_stream::try_stream! {
        let stop = scan.stop;
        let mut manifest = Manifest::default();
        // Only the final name is hidden for the direct manifest listing,
        // irrespective of the table's recursive and archive settings.
        let mut entries = listing.storage.list(request, directory, true, stop).await?;
        loop {
            if !scan.allows()? {
                return;
            }
            let Some(entry) = entries.next().await else { break };
            let (path, size, dir, modified, _) = entry?.into_parts();
            if !scan.allows()? {
                return;
            }
            if dir || path.rsplit('/').next().is_some_and(|name| name.starts_with(['.', '_'])) {
                continue;
            }
            let identity = FileIdentity::new(path, size, modified);
            let file = listing.storage.open(request, identity, stop).await?;
            if !scan.allows()? {
                return;
            }
            let bytes = file.read(FileReadRange::WholeFile, stop).await?;
            manifest.append(&bytes, stop)?;
        }
        for (parent, targets) in &manifest.parents {
            let mut retry = false;
            loop {
                if !scan.allows()? {
                    return;
                }
                let mut listed = listing::files(listing, request, table, parent, true, false, scan.clone()).await?;
                while let Some(status) = listed.entries.next().await {
                    let status = status?;
                    if !scan.allows()? {
                        return;
                    }
                    if let Some(slot) = targets.get(&status.path) {
                        manifest.statuses[*slot] = Some(status);
                    }
                }
                if !scan.allows()? {
                    return;
                }
                if retry || !listed.cached || targets.values().all(|&slot| manifest.statuses[slot].is_some()) {
                    break;
                }
                // One fresh observation must account for every target in
                // this parent. Never combine stale lengths with fresh ones.
                for &slot in targets.values() {
                    manifest.statuses[slot] = None;
                }
                listing.file_cache.invalidate_target(request, table, parent);
                retry = true;
            }
        }
        for target in manifest.references() {
            stop.check()?;
            yield target?;
        }
    })
}

#[cfg(test)]
mod tests;
