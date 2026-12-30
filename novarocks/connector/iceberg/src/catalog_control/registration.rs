// SPDX-License-Identifier: Apache-2.0

//! Read the existing table document under the caller's file authorization.
//! Discovery orders candidate names only. A higher version need not have been
//! published by the previous catalog.

use crate::access_binding::IcebergReadBinding;
use crate::catalog::listing_admission::ListingAdmission;
use crate::fs_io::{
    build_file_io_for_location, format_resolved_location, resolve_request_access_for_location,
};
use crate::iceberg::spec::TableMetadata;
use crate::metadata_json::{self, Document};
use futures::StreamExt;
use novarocks_connector_api::connector::{
    ConnectorListingPageSize, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{FailureClass, connector_reason};

use super::add_files::procedure_error;
use super::maintenance_error::{filesystem_failure, invalid_metadata};

pub(crate) struct Registration {
    pub(crate) pointer: String,
    pub(crate) metadata: TableMetadata,
}

pub(crate) async fn load(
    table_location: &str,
    metadata_file_name: Option<&str>,
    metadata_location: Option<&str>,
    binding: &IcebergReadBinding,
    context: &ConnectorRequestContext,
    listing: &ListingAdmission,
) -> Result<Registration, ConnectorError> {
    context.check_active()?;
    let directory = match metadata_location {
        Some(directory) => directory.trim_end_matches('/').to_owned(),
        None => format!("{}/metadata", table_location.trim_end_matches('/')),
    };
    let pointer = match metadata_file_name {
        Some(name) => {
            if name.trim().is_empty() || name.contains('/') {
                return Err(argument_error(
                    "metadata_file_name must be a non-empty file name",
                ));
            }
            format!("{directory}/{name}")
        }
        None => {
            listing
                .run(context, discover(&directory, binding, context))
                .await?
        }
    };
    let io = build_file_io_for_location(&pointer, binding.clone());
    let bytes = io
        .new_input(&pointer)
        .map_err(read_failure)?
        .read()
        .await
        .map_err(read_failure)?;
    context.check_active()?;
    let metadata = decode(&bytes, table_location)?;
    Ok(Registration { pointer, metadata })
}

fn argument_error(message: &'static str) -> ConnectorError {
    procedure_error(
        ConnectorErrorKind::InvalidRequest,
        FailureClass::Data,
        connector_reason::PROCEDURE_ARGUMENT_INVALID,
        message,
    )
}

fn read_failure(error: crate::iceberg::Error) -> ConnectorError {
    let failure = crate::commit::attempt::before_send_failure(&error);
    match failure.connector_source() {
        Some(error) if error.kind() == ConnectorErrorKind::NotFound => {
            argument_error("Metadata file does not exist")
        }
        Some(error) => error.clone(),
        None => filesystem_failure("Failed to read Iceberg metadata file"),
    }
}

fn decode(bytes: &[u8], table_location: &str) -> Result<TableMetadata, ConnectorError> {
    let bytes = metadata_json::metadata_bytes(bytes)
        .map_err(|_| invalid_metadata("Invalid compressed Iceberg metadata file"))?;
    let metadata: TableMetadata =
        metadata_json::from_slice_document(&bytes, Document::TableMetadata).map_err(|error| {
            if error.is_unsupported() {
                ConnectorError::new(ConnectorErrorKind::Unsupported, error.to_string())
            } else {
                invalid_metadata("Invalid Iceberg metadata file")
            }
        })?;
    if comparable(table_location) != comparable(metadata.location()) {
        return Err(invalid_metadata(
            "Metadata declares a different table location",
        ));
    }
    Ok(metadata)
}

// Normalize aliases only for comparison. Keep the table document and pointer intact.
fn comparable(location: &str) -> (&str, bool) {
    let path = location.trim_end_matches('/');
    for scheme in ["s3://", "s3a://", "s3n://"] {
        if let Some(rest) = path.strip_prefix(scheme) {
            return (rest, true);
        }
    }
    (path, false)
}

async fn discover(
    directory: &str,
    binding: &IcebergReadBinding,
    context: &ConnectorRequestContext,
) -> Result<String, ConnectorError> {
    let access = resolve_request_access_for_location(directory, binding).await?;
    let relative = access
        .single_relative_path()
        .map_err(|_| filesystem_failure("Cannot resolve metadata directory"))?;
    let mut prefix = relative.to_owned();
    if !prefix.is_empty() && !prefix.ends_with('/') {
        prefix.push('/');
    }
    let _io = binding.admit_non_http_io(directory).await?;
    #[cfg(test)]
    crate::fs_io::note_test_storage_request("registration_list", directory);
    let mut entries = access
        .operator()
        .lister_with(&prefix)
        .recursive(true)
        .limit(ConnectorListingPageSize::DEFAULT.get())
        .await
        .map_err(list_failure)?;
    let mut latest = Latest::default();
    while let Some(entry) = entries.next().await {
        context.check_active()?;
        let (path, metadata) = entry.map_err(list_failure)?.into_parts();
        if metadata.is_file() {
            latest.consider(path)?;
        }
    }
    let path = latest.finish()?;
    format_resolved_location(access.handle(), &path)
        .map_err(|_| filesystem_failure("Cannot resolve Iceberg metadata file"))
}

fn list_failure(error: crate::opendal::Error) -> ConnectorError {
    let error = ConnectorError::from(novarocks_fs::map_object_store_listing_error(error));
    if error.kind() == ConnectorErrorKind::NotFound {
        invalid_metadata("No versioned Iceberg metadata file exists")
    } else {
        error
    }
}

#[derive(Default)]
struct Latest {
    highest: Option<(i32, String)>,
    tied: bool,
}

impl Latest {
    fn consider(&mut self, path: String) -> Result<(), ConnectorError> {
        if !path.ends_with(".metadata.json") {
            return Ok(());
        }
        let file = path
            .rsplit('/')
            .next()
            .expect("split includes the final segment");
        let current =
            version(file).ok_or_else(|| invalid_metadata("Invalid Iceberg metadata file name"))?;
        match &self.highest {
            Some((highest, _)) if current < *highest => {}
            Some((highest, _)) if current == *highest => self.tied = true,
            _ => {
                self.highest = Some((current, path));
                self.tied = false;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<String, ConnectorError> {
        if self.tied {
            return Err(invalid_metadata(
                "Multiple Iceberg metadata files share the latest version",
            ));
        }
        self.highest
            .map(|(_, path)| path)
            .ok_or_else(|| invalid_metadata("No versioned Iceberg metadata file exists"))
    }
}

/// Trino 484 IcebergUtil.parseVersion accepts both Hadoop and regular names,
/// including a compression extension on either side of ".metadata.json".
pub(crate) fn version(file: &str) -> Option<i32> {
    fn extension(value: &str) -> bool {
        !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
    }
    let (prefix, suffix) = file.split_once(".metadata.json")?;
    if !suffix.is_empty() && !suffix.strip_prefix('.').is_some_and(extension) {
        return None;
    }
    let stem = match prefix.split_once('.') {
        Some((stem, codec)) if extension(codec) => stem,
        Some(_) => return None,
        None => prefix,
    };
    let digits = if let Some(digits) = stem.strip_prefix('v') {
        digits
    } else {
        let (digits, id) = stem.split_once('-')?;
        if !id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        {
            return None;
        }
        digits
    };
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

#[cfg(test)]
mod tests;
