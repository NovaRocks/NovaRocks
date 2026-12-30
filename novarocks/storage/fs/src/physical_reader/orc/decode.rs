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

use std::sync::Arc;

use arrow::array::{Array, ArrayRef};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use orc_rust::{
    array_decoder::{ArrayBatchDecoder, array_decoder_factory},
    error::OrcError,
    stripe::Stripe,
};

use super::{corrupt, present::Present, scalar, sizing::BatchSizing};
use crate::{FileError, FileErrorKind, FileResult, ReaderSizing};

/// Own the current stripe's projected streams until the last batch or
/// the first error. No decoder may retry a partially consumed request.
pub(super) struct Decoder {
    roots: Vec<Box<dyn ArrayBatchDecoder>>,
    schema: SchemaRef,
    present: Present,
    sizing: BatchSizing,
    calendar: Option<i32>,
}

impl Decoder {
    pub(super) fn new(
        stripe: &Stripe,
        schema: &SchemaRef,
        sizing: ReaderSizing,
        calendar: Option<i32>,
    ) -> FileResult<Self> {
        let roots = stripe
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(column, field)| {
                array_decoder_factory(column, field.data_type(), stripe)
                    .map_err(|error| decoder_error(error, "ORC dictionary"))
            })
            .collect::<FileResult<_>>()?;
        Ok(Self {
            roots,
            schema: Arc::clone(schema),
            present: Present::new(stripe),
            sizing: BatchSizing::new(schema, sizing),
            calendar,
        })
    }

    pub(super) fn batch_rows(&self) -> usize {
        self.sizing.rows()
    }

    pub(super) fn next(&mut self, rows: usize) -> FileResult<Vec<ArrayRef>> {
        let mut arrays = Vec::with_capacity(self.roots.len());
        for (decoder, field) in self.roots.iter_mut().zip(self.schema.fields()) {
            let values = decoder
                .next_batch(rows, None)
                .map_err(|error| decoder_error(error, "ORC batch"))?;
            if values.len() != rows || values.data_type() != field.data_type() {
                return Err(corrupt("unexpected ORC array length or type"));
            }
            arrays.push(scalar::finish(values, self.calendar)?);
        }
        self.present.check(&arrays)?;
        self.sizing.observe(&arrays, rows);
        Ok(arrays)
    }
}

fn decoder_error(error: OrcError, context: &'static str) -> FileError {
    let kind = match &error {
        OrcError::Arrow {
            source: ArrowError::MemoryError(_),
            ..
        } => FileErrorKind::ResourceExhausted,
        OrcError::IoError { source, .. } if source.kind() == std::io::ErrorKind::OutOfMemory => {
            FileErrorKind::ResourceExhausted
        }
        OrcError::OffsetOverflow { .. }
        | OrcError::Arrow {
            source: ArrowError::OffsetOverflowError(_),
            ..
        } => {
            return FileError::with_source(
                FileErrorKind::Unsupported,
                format!("{context} exceeds the Arrow offset range"),
                error,
            );
        }
        OrcError::UnsupportedTypeVariant { .. } => FileErrorKind::Unsupported,
        OrcError::MismatchedSchema { .. } => FileErrorKind::Internal,
        _ => FileErrorKind::Corrupt,
    };
    FileError::with_source(kind, format!("failed to decode {context}"), error)
}

#[cfg(test)]
mod tests;
