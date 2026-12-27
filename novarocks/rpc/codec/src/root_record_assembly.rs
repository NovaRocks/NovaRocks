// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Assembly of framed Root records across segment boundaries.
//!
//! A complete record in a single segment is borrowed directly. For a split
//! record, the caller supplies a receipt for each allocation. The codec
//! validates the fixed header before allocating the full record buffer.
//! The decoder sees only complete records.

use crate::root_statistics_codec::{STATISTICS_HEADER_BYTES, StatisticsArtifactHeader};
use crate::root_write_commit_codec::{WRITE_COMMIT_HEADER_BYTES, WriteCommitRecordHeader};

/// The two wire formats have different fixed headers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordFormat {
    WriteCommit,
    Statistics,
}

impl RecordFormat {
    const fn header_bytes(self) -> usize {
        match self {
            Self::WriteCommit => WRITE_COMMIT_HEADER_BYTES,
            Self::Statistics => STATISTICS_HEADER_BYTES,
        }
    }

    /// The complete record length its validated header declares.
    fn record_bytes(self, prefix: &[u8]) -> Result<usize, RootRecordFramingError> {
        match self {
            Self::WriteCommit => WriteCommitRecordHeader::parse(prefix)
                .map(WriteCommitRecordHeader::record_bytes)
                .map_err(RootRecordFramingError::Write),
            Self::Statistics => StatisticsArtifactHeader::parse(prefix)
                .map(StatisticsArtifactHeader::record_bytes)
                .map_err(RootRecordFramingError::Statistics),
        }
    }
}

/// Technical framing facts retain their original codec producer. The
/// caller's domain error stays distinct from a framing error.
#[derive(Debug)]
pub enum RootRecordFramingError {
    Write(crate::root_write_commit_codec::WriteCommitCodecError),
    Statistics(crate::root_statistics_codec::StatisticsCodecError),
    Allocation {
        requested: usize,
        source: std::collections::TryReserveError,
    },
    Incomplete,
}
impl std::fmt::Display for RootRecordFramingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Write(e) => e.fmt(f),
            Self::Statistics(e) => e.fmt(f),
            Self::Allocation { requested, source } => {
                write!(
                    f,
                    "cannot reserve {requested} record assembly bytes: {source}"
                )
            }
            Self::Incomplete => f.write_str("root stream ended inside an unfinished domain record"),
        }
    }
}
impl std::error::Error for RootRecordFramingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Write(error) => Some(error),
            Self::Statistics(error) => Some(error),
            Self::Allocation { source, .. } => Some(source),
            Self::Incomplete => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootRecordFramingError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        match self {
            Self::Write(e) => e.failure_fact(),
            Self::Statistics(e) => e.failure_fact(),
            Self::Allocation { requested, .. } => FailureFact::new(
                FailureClass::Resource,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(221).unwrap()),
            )
            .with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Process),
                dimension: ResourceDimension::Bytes,
                requested: u64::try_from(*requested).ok(),
                required_growth: u64::try_from(*requested).ok(),
                limit: None,
                live: None,
                committed: None,
            }),
            Self::Incomplete => FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(222).unwrap()),
            ),
        }
    }
}
#[derive(Debug)]
pub enum RootRecordAssemblyError<E> {
    Framing(RootRecordFramingError),
    Sink(E),
}
impl<E: std::fmt::Display> std::fmt::Display for RootRecordAssemblyError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Framing(e) => e.fmt(f),
            Self::Sink(e) => e.fmt(f),
        }
    }
}
impl<E: std::error::Error + 'static> std::error::Error for RootRecordAssemblyError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Framing(error) => Some(error),
            Self::Sink(error) => Some(error),
        }
    }
}

/// One root stream's record frontier across relayed bodies.
#[derive(Debug)]
pub struct RootRecordAssembly<R> {
    format: RecordFormat,
    partial: Vec<u8>,
    // Field order destroys actual partial backing before its receipt.
    partial_receipt: Option<R>,
    needed: Option<usize>,
}

impl<R> RootRecordAssembly<R> {
    pub fn write_commit() -> Self {
        Self::new(RecordFormat::WriteCommit)
    }

    pub fn statistics() -> Self {
        Self::new(RecordFormat::Statistics)
    }

    fn new(format: RecordFormat) -> Self {
        Self {
            format,
            partial: Vec::new(),
            partial_receipt: None,
            needed: None,
        }
    }

    /// Capacity of the currently retained partial record.
    pub fn retained_bytes(&self) -> usize {
        self.partial.capacity()
    }

    fn replace_partial<E>(
        &mut self,
        capacity: usize,
        reserve: &mut impl FnMut(usize) -> Result<R, E>,
    ) -> Result<(), RootRecordAssemblyError<E>> {
        let receipt = reserve(capacity).map_err(RootRecordAssemblyError::Sink)?;
        let mut next = Vec::new();
        next.try_reserve_exact(capacity).map_err(|source| {
            RootRecordAssemblyError::Framing(RootRecordFramingError::Allocation {
                requested: capacity,
                source,
            })
        })?;
        next.extend_from_slice(&self.partial);
        let old = std::mem::replace(&mut self.partial, next);
        drop(old);
        // Releasing the old receipt cannot precede destroying its backing.
        drop(self.partial_receipt.replace(receipt));
        Ok(())
    }

    /// Reserve each partial buffer before allocating it. Both receipts
    /// coexist until the old backing has been released. A borrowed record
    /// passes directly to the sink without calling `reserve`.
    pub fn push<E>(
        &mut self,
        mut body: &[u8],
        mut reserve: impl FnMut(usize) -> Result<R, E>,
        mut sink: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), RootRecordAssemblyError<E>> {
        let header = self.format.header_bytes();
        while !body.is_empty() {
            if self.partial.is_empty() && body.len() >= header {
                // A whole record inside this body needs no copy.
                let length = self
                    .format
                    .record_bytes(&body[..header])
                    .map_err(RootRecordAssemblyError::Framing)?;
                if body.len() >= length {
                    sink(&body[..length]).map_err(RootRecordAssemblyError::Sink)?;
                    body = &body[length..];
                    continue;
                }
                // The header is already borrowed in full. Fund only the
                // backing that will assemble the cross-body record.
                self.replace_partial(length, &mut reserve)?;
                self.partial.extend_from_slice(body);
                self.needed = Some(length);
                break;
            }
            if self.partial.len() < header {
                let take = (header - self.partial.len()).min(body.len());
                if self.partial.capacity() == 0 {
                    self.replace_partial(header, &mut reserve)?;
                }
                self.partial.extend_from_slice(&body[..take]);
                body = &body[take..];
                if self.partial.len() < header {
                    continue;
                }
            }
            // A refused growth keeps the already-owned header and its receipt.
            // A later observation never implicitly grows this original Vec.
            let needed = match self.needed {
                Some(needed) => needed,
                None => {
                    let length = self
                        .format
                        .record_bytes(&self.partial[..header])
                        .map_err(RootRecordAssemblyError::Framing)?;
                    self.needed = Some(length);
                    length
                }
            };
            if self.partial.capacity() < needed {
                self.replace_partial(needed, &mut reserve)?;
            }
            let take = (needed - self.partial.len()).min(body.len());
            self.partial.extend_from_slice(&body[..take]);
            body = &body[take..];
            if self.partial.len() == needed {
                sink(&self.partial).map_err(RootRecordAssemblyError::Sink)?;
                drop(std::mem::take(&mut self.partial));
                drop(self.partial_receipt.take());
                self.needed = None;
            }
        }
        Ok(())
    }

    /// The stream's End: no record may remain unfinished.
    pub fn finish(&self) -> Result<(), RootRecordFramingError> {
        if self.partial.is_empty() {
            Ok(())
        } else {
            Err(RootRecordFramingError::Incomplete)
        }
    }
}

#[cfg(test)]
mod tests;
