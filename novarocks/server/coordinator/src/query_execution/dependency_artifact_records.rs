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

//! Original binding DTO -> original Prost writer under the actual artifact pair.
//! This component does not certify complete statement dependency coverage.
use super::dependency_artifact_storage::{
    CaptureArtifact, CaptureRecordError, CaptureStorageError,
};
use novarocks_plan_codec::physical_binding_v2::{
    BindingCodecError, BindingProjectionFacts, EncodedFunctionBindings,
};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use prost::Message;
pub(crate) struct BindingProjectionStock {
    scope: StatementContext,
    limit: usize,
}
impl BindingProjectionStock {
    pub(crate) fn admit(&mut self, facts: &BindingProjectionFacts) -> Result<(), StatementError> {
        self.scope.check()?;
        self.limit = self.limit.max(facts.request_bytes_upper_bound);
        Ok(())
    }
}
#[derive(Debug)]
pub(crate) enum BindingRecordError {
    Codec(BindingCodecError),
    Work(StatementError),
    Storage(CaptureRecordError<prost::EncodeError>),
    BackingExceedsGrant { actual: u64, granted: u64 },
    ForeignStock,
    Closed,
}
impl From<CompileControlError> for BindingRecordError {
    fn from(cause: CompileControlError) -> Self {
        Self::Codec(cause.into())
    }
}
/// The one private storage instance is retained; no statement registry or queue.
pub(crate) struct OriginalBindingRecordWriter {
    artifact: CaptureArtifact,
    failed: bool,
}
impl OriginalBindingRecordWriter {
    pub(crate) fn new(artifact: CaptureArtifact) -> Self {
        Self {
            artifact,
            failed: false,
        }
    }
    pub(crate) fn projection_stock(&self) -> BindingProjectionStock {
        BindingProjectionStock {
            scope: self.artifact.statement().clone(),
            limit: 0,
        }
    }
    pub(crate) fn write_bindings(
        &mut self,
        bindings: EncodedFunctionBindings<'_, '_>,
        stock: &mut BindingProjectionStock,
        tag: u8,
        occurrence: u64,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), BindingRecordError> {
        if self.failed {
            return Err(BindingRecordError::Closed);
        }
        let result = self.write_bindings_core(bindings, stock, tag, occurrence, work);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn write_bindings_core(
        &mut self,
        bindings: EncodedFunctionBindings<'_, '_>,
        stock: &mut BindingProjectionStock,
        tag: u8,
        occurrence: u64,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), BindingRecordError> {
        if !self.artifact.statement().same_statement(&stock.scope) {
            return Err(BindingRecordError::ForeignStock);
        }
        let bytes = bindings
            .owned_backing_bytes_observed(work)
            .map_err(BindingRecordError::Codec)?;
        if bytes > stock.limit {
            return Err(BindingRecordError::BackingExceedsGrant {
                actual: bytes as u64,
                granted: stock.limit as u64,
            });
        }
        let receipt = stock
            .scope
            .results()
            .preparation()
            .track_payload_bytes(bytes as u64)
            .map_err(|e| BindingRecordError::Work(e.into()))?;
        let owned = (bindings, receipt);
        for row in owned.0.as_wire() {
            work.flush()?;
            let length = row.encoded_len();
            work.flush()?;
            // Existing storage retains the exact output backing before
            // this ONE original Prost encoder runs. No intermediate Vec/serializer.
            self.artifact
                .write_record(tag, occurrence, length, |mut bytes: &mut [u8]| {
                    row.encode(&mut bytes)
                })
                .map_err(BindingRecordError::Storage)?;
            work.step()?;
            work.flush()?;
        }
        drop(owned);
        Ok(())
    }
    pub(crate) fn finish_storage(&mut self) -> Result<(), CaptureStorageError> {
        if self.failed {
            return Err(CaptureStorageError::Closed);
        }
        self.artifact.finish_storage()
    }
    pub(crate) fn bytes_written(&self) -> u64 {
        self.artifact.bytes_written()
    }
}

#[cfg(test)]
mod tests;
