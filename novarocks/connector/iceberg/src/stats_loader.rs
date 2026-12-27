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

//! Reads Theta sketches out of Iceberg Puffin statistics files.
//!
//! Only INSERT and ANALYZE read sketch bodies, to merge or carry an earlier one
//! into a new file. Queries and `SHOW STATS` use the `ndv` registered in table
//! metadata (see `statistics_ancestry`) and never open a file.

use std::collections::{BTreeMap, BTreeSet};

use crate::iceberg::io::FileIO;
use crate::iceberg::puffin::{APACHE_DATASKETCHES_THETA_V1, Blob, PuffinReader};
use crate::statistics_ancestry::RegisteredSketch;
use novarocks_iceberg_functions::validate_compact_theta;

/// Standard Puffin property carrying the estimate represented by a Theta body.
pub const NDV_PROPERTY: &str = "ndv";

/// Puffin's NDV property is a decimal non-negative Java long. Do not accept
/// floating text, whitespace, or an alternate spelling of the numeric domain.
pub(crate) fn parse_ndv_property(rendered: &str) -> Result<u64, String> {
    if rendered.is_empty() || !rendered.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("Theta ndv must be a decimal non-negative integer".to_string());
    }
    rendered
        .parse::<i64>()
        .map(|value| value as u64)
        .map_err(|error| format!("Theta ndv exceeds its integer representation: {error}"))
}

/// Match Trino's `(long) sketch.getEstimate()`: truncate a non-negative finite
/// estimate, saturating at the Java long representation boundary.
pub(crate) fn integer_ndv_estimate(estimate: f64) -> Result<u64, String> {
    if !estimate.is_finite() || estimate < 0.0 {
        return Err("Theta estimate must be finite and non-negative".to_string());
    }
    Ok((estimate as i64) as u64)
}

/// Reader for registered Iceberg Puffin statistics files.
pub(crate) struct StatsLoader;

impl StatsLoader {
    /// Reads the sketches found by a lookup, opening each file once.
    pub(crate) async fn load_registered_blobs(
        sketches: &BTreeMap<i32, RegisteredSketch<'_>>,
        file_io: &FileIO,
    ) -> Result<BTreeMap<i32, Blob>, String> {
        let mut blobs = BTreeMap::new();
        for (path, fields) in fields_by_file(sketches) {
            blobs.extend(Self::load_theta_blobs(path, &fields, file_io).await?);
        }
        Ok(blobs)
    }

    /// Reads the sketches of `fields` from one statistics file, each as the
    /// complete stored blob.
    ///
    /// Every requested field must be registered for this file, so one the file
    /// lacks is a mismatch between the two and an error. Blobs of other fields,
    /// or over several fields, are not read. Every error names the file.
    pub(crate) async fn load_theta_blobs(
        puffin_path: &str,
        fields: &BTreeSet<i32>,
        file_io: &FileIO,
    ) -> Result<BTreeMap<i32, Blob>, String> {
        read_theta_blobs(puffin_path, fields, file_io)
            .await
            .map_err(|error| format!("Iceberg statistics file {puffin_path}: {error}"))
    }
}

fn fields_by_file<'a>(
    sketches: &BTreeMap<i32, RegisteredSketch<'a>>,
) -> BTreeMap<&'a str, BTreeSet<i32>> {
    let mut files = BTreeMap::<_, BTreeSet<_>>::new();
    for (field, sketch) in sketches {
        files
            .entry(sketch.file.statistics_path.as_str())
            .or_default()
            .insert(*field);
    }
    files
}

async fn read_theta_blobs(
    puffin_path: &str,
    fields: &BTreeSet<i32>,
    file_io: &FileIO,
) -> Result<BTreeMap<i32, Blob>, String> {
    let input_file = file_io
        .new_input(puffin_path)
        .map_err(|error| format!("open Puffin: {error}"))?;
    let reader = PuffinReader::new(input_file)
        .await
        .map_err(|error| format!("open Puffin reader: {error}"))?;
    let metadata = reader
        .file_metadata()
        .await
        .map_err(|error| format!("read Puffin metadata: {error}"))?;
    let mut blobs = BTreeMap::new();
    for blob_metadata in metadata.blobs() {
        if blob_metadata.blob_type() != APACHE_DATASKETCHES_THETA_V1 {
            continue;
        }
        let [field_id] = blob_metadata.fields() else {
            continue;
        };
        if !fields.contains(field_id) {
            continue;
        }
        if blobs.contains_key(field_id) {
            return Err(format!(
                "contains duplicate Theta blobs for field {field_id}"
            ));
        }
        let blob = reader
            .blob(blob_metadata)
            .await
            .map_err(|error| format!("read Theta blob for field {field_id}: {error}"))?;
        validate_compact_theta(blob.data())
            .map_err(|error| format!("validate Theta blob for field {field_id}: {error}"))?;
        blobs.insert(*field_id, blob);
    }
    if let Some(field_id) = fields.iter().find(|field| !blobs.contains_key(field)) {
        return Err(format!(
            "has no Theta blob for field {field_id}, which its registration lists"
        ));
    }
    Ok(blobs)
}

#[cfg(test)]
mod tests;
