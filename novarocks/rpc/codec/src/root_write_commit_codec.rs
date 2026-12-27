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

//! Private PreparedWriteCommitV1 record codec, independent of root transport.
//!
//! A 36-byte little-endian header carries the magic, complete record length,
//! kind, three zero bytes, target, row count, fragment length, manifest
//! ordinal and body length. A record contains at most one payload. Delete
//! verification carries three i64 counts and a 16-byte fingerprint.
//! The coordinator owns the manifest and decides when a target is complete.

use novarocks_connector_api::connector::write_stack::RootRowKind;
use novarocks_connector_types::WriteTargetOrdinal;

pub const WRITE_COMMIT_HEADER_BYTES: usize = 36;
pub const DELETE_VERIFICATION_PAYLOAD_BYTES: usize = 40;
use novarocks_result_types::DeleteVerificationCounts;
// The spi checks below would allocate a ConnectorError on refusal; the cursor
// applies the same rules directly so that no step ever allocates.
pub fn kind_from_wire(kind: i8) -> Result<RootRowKind, WriteCommitCodecError> {
    match kind {
        RootRowKind::ROW_COUNT => Ok(RootRowKind::RowCount),
        RootRowKind::PREPARED_FRAGMENT => Ok(RootRowKind::PreparedFragment),
        RootRowKind::ARTIFACT_DRAFT => Ok(RootRowKind::ArtifactDraft),
        RootRowKind::DELETE_VERIFICATION => Ok(RootRowKind::DeleteVerification),
        _ => Err(WriteCommitCodecError::Kind),
    }
}
/// Share the signed relation range without allocating on a malformed record.
fn valid_target(target: i32) -> Result<(), WriteCommitCodecError> {
    let value = u32::try_from(target).map_err(|_| WriteCommitCodecError::Target)?;
    WriteTargetOrdinal::try_new(value)
        .map(|_| ())
        .map_err(|_| WriteCommitCodecError::Target)
}
const MAGIC: [u8; 4] = *b"PWC1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteCommitCodecError {
    Schema,
    Kind,
    Shape,
    Target,
    RowCount,
    DuplicateRowCount,
    DuplicateDeleteVerification,
    DeleteVerificationCount,
    MissingRowCount,
    ArtifactOrdinal,
    BodyLimit,
    TruncatedHeader,
    HeaderVersion,
    RecordLength,
    FragmentLength,
    TruncatedRecord,
    TrailingRecordBytes,
    Failed,
}
impl std::fmt::Display for WriteCommitCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Schema => "write commit root schema differs from its layout",
            Self::Kind => "write commit row kind is unknown",
            Self::Shape => "write commit row payload does not match its kind",
            Self::Target => "write commit target ordinal is invalid",
            Self::RowCount => "write commit row count is negative",
            Self::DuplicateRowCount => "write commit stream contains more than one ROW_COUNT",
            Self::MissingRowCount => "write commit stream ended without its ROW_COUNT",
            Self::DeleteVerificationCount => "delete verification count must be nonnegative",
            Self::DuplicateDeleteVerification => {
                "write commit stream contains more than one DELETE_VERIFICATION"
            }
            Self::ArtifactOrdinal => "write commit artifact ordinal exceeds u32",
            Self::BodyLimit => "write commit artifact body length exceeds u32",
            Self::TruncatedHeader => "write commit record header is truncated",
            Self::HeaderVersion => "unsupported write commit record header",
            Self::RecordLength => "write commit record length disagrees with its declarations",
            Self::FragmentLength => "write commit fragment exceeds its 32-bit wire length",
            Self::TruncatedRecord => "write commit record is truncated",
            Self::TrailingRecordBytes => "write commit record has trailing bytes",
            Self::Failed => "write commit cursor has failed",
        })
    }
}
impl std::error::Error for WriteCommitCodecError {}

/// One validated record declaration. Construction and [`Self::parse`] apply
/// the same single-value limits, so an encoder cannot declare what a decoder
/// would refuse.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteCommitRecordHeader {
    kind: RootRowKind,
    target: i32,
    row_count: u64,
    fragment_bytes: u32,
    artifact_ordinal: u32,
    body_bytes: u32,
    record_bytes: u32,
}
impl WriteCommitRecordHeader {
    pub fn row_count_record(row_count: i64) -> Result<Self, WriteCommitCodecError> {
        let row_count = u64::try_from(row_count).map_err(|_| WriteCommitCodecError::RowCount)?;
        Self::try_new(RootRowKind::RowCount, 0, row_count, 0, 0, 0)
    }
    pub fn fragment(target: i32, bytes: usize) -> Result<Self, WriteCommitCodecError> {
        let bytes = u32::try_from(bytes).map_err(|_| WriteCommitCodecError::FragmentLength)?;
        Self::try_new(RootRowKind::PreparedFragment, target, 0, bytes, 0, 0)
    }
    pub fn artifact(
        target: i32,
        ordinal: usize,
        body: usize,
    ) -> Result<Self, WriteCommitCodecError> {
        Self::try_new(
            RootRowKind::ArtifactDraft,
            target,
            0,
            0,
            u32::try_from(ordinal).map_err(|_| WriteCommitCodecError::ArtifactOrdinal)?,
            u32::try_from(body).map_err(|_| WriteCommitCodecError::BodyLimit)?,
        )
    }
    pub fn delete_verification() -> Result<Self, WriteCommitCodecError> {
        Self::try_new(RootRowKind::DeleteVerification, 0, 0, 0, 0, 0)
    }

    fn try_new(
        kind: RootRowKind,
        target: i32,
        row_count: u64,
        fragment_bytes: u32,
        artifact_ordinal: u32,
        body_bytes: u32,
    ) -> Result<Self, WriteCommitCodecError> {
        let artifact_empty = artifact_ordinal == 0 && body_bytes == 0;
        match kind {
            RootRowKind::DeleteVerification => {
                if target != 0 || row_count != 0 || fragment_bytes != 0 || !artifact_empty {
                    return Err(WriteCommitCodecError::Shape);
                }
            }
            RootRowKind::RowCount => {
                if target != 0 || fragment_bytes != 0 || !artifact_empty {
                    return Err(WriteCommitCodecError::Shape);
                }
                if i64::try_from(row_count).is_err() {
                    return Err(WriteCommitCodecError::RowCount);
                }
            }
            RootRowKind::PreparedFragment => {
                valid_target(target)?;
                if row_count != 0 || !artifact_empty {
                    return Err(WriteCommitCodecError::Shape);
                }
            }
            RootRowKind::ArtifactDraft => {
                valid_target(target)?;
                if row_count != 0 || fragment_bytes != 0 {
                    return Err(WriteCommitCodecError::Shape);
                }
            }
        }
        let payload = match kind {
            RootRowKind::DeleteVerification => DELETE_VERIFICATION_PAYLOAD_BYTES as u32,
            RootRowKind::RowCount => 0,
            RootRowKind::PreparedFragment => fragment_bytes,
            RootRowKind::ArtifactDraft => body_bytes,
        };
        let record_bytes = (WRITE_COMMIT_HEADER_BYTES as u32)
            .checked_add(payload)
            .ok_or(WriteCommitCodecError::RecordLength)?;
        Ok(Self {
            kind,
            target,
            row_count,
            fragment_bytes,
            artifact_ordinal,
            body_bytes,
            record_bytes,
        })
    }
    /// Reads only the fixed prefix. Declarations are bounded and checked
    /// without copying, allocating or touching any payload byte.
    pub fn parse(prefix: &[u8]) -> Result<Self, WriteCommitCodecError> {
        if prefix.len() < WRITE_COMMIT_HEADER_BYTES {
            return Err(WriteCommitCodecError::TruncatedHeader);
        }
        if prefix[..4] != MAGIC || prefix[9..12] != [0; 3] {
            return Err(WriteCommitCodecError::HeaderVersion);
        }
        let word = |at: usize| u32::from_le_bytes(prefix[at..at + 4].try_into().unwrap());
        let kind = kind_from_wire(prefix[8] as i8)?;
        let header = Self::try_new(
            kind,
            i32::from_le_bytes(prefix[12..16].try_into().unwrap()),
            u64::from_le_bytes(prefix[16..24].try_into().unwrap()),
            word(24),
            word(28),
            word(32),
        )?;
        if header.record_bytes != word(4) {
            return Err(WriteCommitCodecError::RecordLength);
        }
        Ok(header)
    }
    pub fn bytes(self) -> [u8; WRITE_COMMIT_HEADER_BYTES] {
        let mut bytes = [0; WRITE_COMMIT_HEADER_BYTES];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4..8].copy_from_slice(&self.record_bytes.to_le_bytes());
        bytes[8] = self.kind.to_wire() as u8;
        bytes[12..16].copy_from_slice(&self.target.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.row_count.to_le_bytes());
        for (at, value) in [
            (24, self.fragment_bytes),
            (28, self.artifact_ordinal),
            (32, self.body_bytes),
        ] {
            bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        bytes
    }
    pub const fn kind(self) -> RootRowKind {
        self.kind
    }
    pub const fn target(self) -> i32 {
        self.target
    }
    pub const fn row_count(self) -> u64 {
        self.row_count
    }
    pub const fn fragment_bytes(self) -> usize {
        self.fragment_bytes as usize
    }
    pub const fn artifact_ordinal(self) -> u32 {
        self.artifact_ordinal
    }
    pub const fn body_bytes(self) -> usize {
        self.body_bytes as usize
    }
    pub const fn record_bytes(self) -> usize {
        self.record_bytes as usize
    }
    /// An assembled record must have precisely its declared length.
    pub fn validate_record_bytes(self, available: usize) -> Result<(), WriteCommitCodecError> {
        match available.cmp(&self.record_bytes()) {
            std::cmp::Ordering::Less => Err(WriteCommitCodecError::TruncatedRecord),
            std::cmp::Ordering::Greater => Err(WriteCommitCodecError::TrailingRecordBytes),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }
}

/// One complete, validated write-commit record, borrowed without copies.
#[derive(Clone, Copy, Debug)]
pub struct WriteCommitRecordView<'a> {
    header: WriteCommitRecordHeader,
    payload: &'a [u8],
}

impl<'a> WriteCommitRecordView<'a> {
    /// Validate the frame and any typed verification payload without copying.
    pub fn parse(record: &'a [u8]) -> Result<Self, WriteCommitCodecError> {
        let header = WriteCommitRecordHeader::parse(record)?;
        header.validate_record_bytes(record.len())?;
        let view = Self {
            header,
            payload: &record[WRITE_COMMIT_HEADER_BYTES..],
        };
        if header.kind() == RootRowKind::DeleteVerification {
            view.read_delete_verification()?;
        }
        Ok(view)
    }

    fn read_delete_verification(&self) -> Result<DeleteVerificationCounts, WriteCommitCodecError> {
        let count = |at| {
            i64::from_le_bytes(
                self.payload[at..at + 8]
                    .try_into()
                    .expect("fixed record payload"),
            )
        };
        DeleteVerificationCounts::try_from_wire(
            count(0),
            count(8),
            count(16),
            self.payload[24..40]
                .try_into()
                .expect("fixed fingerprint width"),
        )
        .map_err(|_| WriteCommitCodecError::DeleteVerificationCount)
    }
    pub fn delete_verification(&self) -> Option<DeleteVerificationCounts> {
        (self.header.kind() == RootRowKind::DeleteVerification).then(|| {
            self.read_delete_verification()
                .expect("record payload validated at parse")
        })
    }

    pub const fn header(&self) -> WriteCommitRecordHeader {
        self.header
    }
    /// A prepared fragment's canonical bytes; empty for other kinds.
    pub fn fragment(&self) -> &'a [u8] {
        &self.payload[..self.header.fragment_bytes()]
    }
    pub fn body(&self) -> &'a [u8] {
        &self.payload[..self.header.body_bytes()]
    }
}

/// Cumulative facts of every record whose encoding has completed. Callers
/// carry them across input batches; they are not commit evidence.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriteCommitTotals {
    row_count_seen: bool,
    delete_verification_seen: bool,
}
impl WriteCommitTotals {
    /// Pure cumulative preflight; publishes nothing.
    pub fn checked_add(
        self,
        header: WriteCommitRecordHeader,
    ) -> Result<Self, WriteCommitCodecError> {
        let mut next = self;
        match header.kind {
            RootRowKind::DeleteVerification => {
                if next.delete_verification_seen {
                    return Err(WriteCommitCodecError::DuplicateDeleteVerification);
                }
                next.delete_verification_seen = true;
            }
            RootRowKind::RowCount => {
                if next.row_count_seen {
                    return Err(WriteCommitCodecError::DuplicateRowCount);
                }
                next.row_count_seen = true;
            }
            RootRowKind::PreparedFragment | RootRowKind::ArtifactDraft => {}
        }
        Ok(next)
    }
    /// The sealed normal End of one write root: its ROW_COUNT must exist.
    pub fn finish(self) -> Result<(), WriteCommitCodecError> {
        if self.row_count_seen {
            Ok(())
        } else {
            Err(WriteCommitCodecError::MissingRowCount)
        }
    }
    pub const fn row_count_seen(&self) -> bool {
        self.row_count_seen
    }
}

impl novarocks_execution_types::failure::FailureProjection for WriteCommitCodecError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Schema => (FailureClass::Invariant, 200),
            Self::Kind => (FailureClass::Data, 201),
            Self::Shape => (FailureClass::Data, 202),
            Self::Target => (FailureClass::Data, 203),
            Self::RowCount => (FailureClass::Data, 204),
            Self::DuplicateRowCount => (FailureClass::Invariant, 205),
            Self::MissingRowCount => (FailureClass::Invariant, 206),
            Self::FragmentLength => (FailureClass::Resource, 207),
            Self::ArtifactOrdinal => (FailureClass::Resource, 226),
            Self::BodyLimit => (FailureClass::Resource, 211),
            Self::TruncatedHeader => (FailureClass::Data, 215),
            Self::HeaderVersion => (FailureClass::Data, 216),
            Self::RecordLength => (FailureClass::Data, 217),
            Self::TruncatedRecord => (FailureClass::Data, 218),
            Self::TrailingRecordBytes => (FailureClass::Data, 219),
            Self::Failed => (FailureClass::Invariant, 220),
            Self::DuplicateDeleteVerification => (FailureClass::Invariant, 224),
            Self::DeleteVerificationCount => (FailureClass::Data, 225),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
