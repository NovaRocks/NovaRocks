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

//! File facts use ORC type IDs. The connector decides what the attributes mean.

mod cursor;
mod decode;
mod footer;
mod input;
mod present;
mod projection;
mod reader;
mod scalar;
mod sizing;
mod statistics;
mod streams;

pub(super) use reader::Reader;

use std::sync::Arc;

use orc_rust::reader::metadata::{FileMetadata, read_metadata_async};

use super::chunk_reader::{BoundChunkReader, ReaderMetrics};
use crate::{
    FileError, FileErrorKind, FileFormat, FileIdentity, FileMetricsSnapshot, FileReadRequest,
    FileResult, OrcRootPredicate,
};

/// Metadata and the original, authorized reader stay together through binding.
pub struct OrcFooterRead {
    request: FileReadRequest,
    reader: BoundChunkReader,
    metrics: Arc<ReaderMetrics>,
    metadata: FileMetadata,
    facts: OrcFileFacts,
    statistics: Option<statistics::Retained>,
}

impl OrcFooterRead {
    pub fn identity(&self) -> &FileIdentity {
        self.request.file.identity()
    }

    pub fn file_size(&self) -> u64 {
        self.reader.file_size()
    }

    pub fn row_count(&self) -> u64 {
        self.metadata.number_of_rows()
    }

    pub fn facts(&self) -> &OrcFileFacts {
        &self.facts
    }

    fn take_pruning(&mut self, predicates: &[OrcRootPredicate]) -> FileResult<statistics::Pruning> {
        statistics::Pruning::bind(
            self.statistics.take(),
            &self.facts.types,
            predicates,
            &self.request.context,
        )
    }

    pub fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.metrics.snapshot()
    }
}

#[derive(Debug)]
pub struct OrcFileFacts {
    pub version: Vec<u32>,
    pub writer: Option<u32>,
    pub writer_version: Option<u32>,
    pub software_version: Option<String>,
    pub calendar: Option<i32>,
    /// Raw PostScript enum. Absence denotes NONE.
    pub compression: Option<i32>,
    pub compression_block_size: Option<u64>,
    /// File type IDs index this slice, including the root at zero.
    pub types: Vec<OrcType>,
    /// Physical order, with the original directory ordinal for statistics.
    pub stripes: Vec<OrcStripe>,
}

#[derive(Debug)]
pub struct OrcType {
    /// Preserve the wire number even for an unknown leaf.
    pub kind: i32,
    pub subtypes: Vec<u32>,
    pub field_names: Vec<String>,
    pub maximum_length: Option<u32>,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
    pub attributes: Vec<(Option<String>, Option<String>)>,
}

#[derive(Debug)]
pub struct OrcStripe {
    pub ordinal: usize,
    pub offset: u64,
    pub index_length: u64,
    pub data_length: u64,
    pub footer_length: u64,
    pub first_row: u64,
    pub row_count: u64,
}

fn corrupt(message: &'static str) -> FileError {
    FileError::new(FileErrorKind::Corrupt, message)
}

/// Inspect a file before choosing its physical projection. No stripe is opened.
/// Retain stripe statistics only if binding might produce root predicates.
pub async fn read_orc_footer_async(
    request: FileReadRequest,
    retain_statistics: bool,
) -> FileResult<OrcFooterRead> {
    if !matches!(request.format, FileFormat::Orc) {
        return Err(FileError::invalid(
            "reading an ORC footer requires ORC format",
        ));
    }
    if request.row_groups.is_some() || !request.predicates.is_empty() {
        return Err(FileError::invalid(
            "ORC does not accept Parquet row groups or predicates",
        ));
    }
    request.context.check_active()?;
    let metrics = Arc::new(ReaderMetrics::default());
    let reader = BoundChunkReader::new(
        request.file.clone(),
        request.context.clone(),
        Arc::clone(&metrics),
    )
    .with_prepared_input(request.prepared_input.clone())?;
    let mut input = input::TailReader::new(reader.clone(), &request.context, retain_statistics);
    let metadata = read_metadata_async(&mut input)
        .await
        .map_err(input::file_error)?;
    request.context.check_active()?;
    let (facts, statistics) = input.finish(metadata.compression())?;
    request.context.check_active()?;
    Ok(OrcFooterRead {
        request,
        reader,
        metrics,
        metadata,
        facts,
        statistics,
    })
}
