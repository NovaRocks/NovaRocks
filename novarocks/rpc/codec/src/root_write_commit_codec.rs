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
//! One record per fixed Root write result row. Each record starts with a
//! 48-byte header: ASCII `PWC1`, then u32LE complete record bytes (INCLUDING
//! this header), u8 kind (1 ROW_COUNT, 2 PREPARED_FRAGMENT, 3 ARTIFACT_DRAFT, 4 DELETE_VERIFICATION),
//! three zero bytes, i32LE target ordinal (0 for ROW_COUNT), u64LE row count
//! (ROW_COUNT only), then u32LE fragment bytes, field count, blob-type bytes,
//! body bytes, property count and property key+value bytes. The payload is
//! the fragment bytes, or for an artifact draft: i32LE field IDs, UTF-8 blob
//! type, opaque body, then each property as u32LE key length, key, u32LE value
//! length, value. Records may cross segments; there is no padding.
//!
//! DELETE_VERIFICATION has zero header payload declarations and exactly 40 payload
//! bytes: three i64LE counts and a 16-byte little-endian fingerprint.
//!
//! Record shape, artifact framing, and cumulative property bytes are checked
//! before writing a row's header. Exactly one ROW_COUNT is required: a second one is refused
//! before emission, and its absence is refused by [`WriteCommitTotals::finish`]
//! at the sealed End. Field-ID/property-key uniqueness, the frozen target and
//! artifact sets, and commit authority stay with the coordinator decoder, which
//! owns those frozen facts.

use novarocks_connector_api::connector::write_stack::RootRowKind;
use novarocks_connector_types::MAX_CONNECTOR_WRITE_TARGETS;
use novarocks_connector_types::{
    MAX_CONNECTOR_STATISTICS_COLUMNS, MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES,
};

pub const WRITE_COMMIT_HEADER_BYTES: usize = 48;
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
/// `target_ordinal_from_wire`: non-negative and below the frozen target count.
fn valid_target(target: i32) -> Result<(), WriteCommitCodecError> {
    if usize::try_from(target).is_ok_and(|target| target < MAX_CONNECTOR_WRITE_TARGETS) {
        Ok(())
    } else {
        Err(WriteCommitCodecError::Target)
    }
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
    FieldIds,
    BlobType,
    BodyLimit,
    PropertyLimit,
    PropertyKey,
    NullValue,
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
            Self::Schema => "write commit root schema differs from its fixed contract",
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
            Self::FieldIds => "write commit artifact field IDs must be positive and bounded",
            Self::BlobType => "write commit artifact blob type is empty or too large",
            Self::BodyLimit => "write commit artifact body length exceeds u32",
            Self::PropertyLimit => "write commit artifact properties exceed their bounded profile",
            Self::PropertyKey => "write commit artifact property key is empty",
            Self::NullValue => "write commit artifact contains a null nested value",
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
    field_count: u32,
    blob_type_bytes: u32,
    body_bytes: u32,
    property_count: u32,
    property_bytes: u32,
    record_bytes: u32,
}
impl WriteCommitRecordHeader {
    pub fn row_count_record(row_count: i64) -> Result<Self, WriteCommitCodecError> {
        let row_count = u64::try_from(row_count).map_err(|_| WriteCommitCodecError::RowCount)?;
        Self::try_new(RootRowKind::RowCount, 0, row_count, 0, [0; 5])
    }
    pub fn fragment(target: i32, bytes: usize) -> Result<Self, WriteCommitCodecError> {
        let bytes = u32::try_from(bytes).map_err(|_| WriteCommitCodecError::FragmentLength)?;
        Self::try_new(RootRowKind::PreparedFragment, target, 0, bytes, [0; 5])
    }
    pub fn artifact(
        target: i32,
        fields: usize,
        blob: usize,
        body: usize,
        properties: usize,
        property_bytes: usize,
    ) -> Result<Self, WriteCommitCodecError> {
        let narrow = |value: usize, error| u32::try_from(value).map_err(|_| error);
        Self::try_new(
            RootRowKind::ArtifactDraft,
            target,
            0,
            0,
            [
                narrow(fields, WriteCommitCodecError::FieldIds)?,
                narrow(blob, WriteCommitCodecError::BlobType)?,
                narrow(body, WriteCommitCodecError::BodyLimit)?,
                narrow(properties, WriteCommitCodecError::PropertyLimit)?,
                narrow(property_bytes, WriteCommitCodecError::PropertyLimit)?,
            ],
        )
    }
    pub fn delete_verification() -> Result<Self, WriteCommitCodecError> {
        Self::try_new(RootRowKind::DeleteVerification, 0, 0, 0, [0; 5])
    }

    fn try_new(
        kind: RootRowKind,
        target: i32,
        row_count: u64,
        fragment_bytes: u32,
        [
            field_count,
            blob_type_bytes,
            body_bytes,
            property_count,
            property_bytes,
        ]: [u32; 5],
    ) -> Result<Self, WriteCommitCodecError> {
        let artifact_empty = field_count == 0
            && blob_type_bytes == 0
            && body_bytes == 0
            && property_count == 0
            && property_bytes == 0;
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
                if field_count == 0 || field_count as usize > MAX_CONNECTOR_STATISTICS_COLUMNS {
                    return Err(WriteCommitCodecError::FieldIds);
                }
                if blob_type_bytes == 0
                    || blob_type_bytes as usize > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES
                {
                    return Err(WriteCommitCodecError::BlobType);
                }
                // Every key is non-empty, so a count above the byte total is
                // impossible; reject it before any per-entry work.
                if property_bytes as usize > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES
                    || property_count > property_bytes
                {
                    return Err(WriteCommitCodecError::PropertyLimit);
                }
            }
        }
        let record = [
            if kind == RootRowKind::DeleteVerification {
                DELETE_VERIFICATION_PAYLOAD_BYTES
            } else {
                0
            },
            fragment_bytes as usize,
            field_count as usize * 4,
            blob_type_bytes as usize,
            body_bytes as usize,
            property_count as usize * 8,
            property_bytes as usize,
        ]
        .into_iter()
        .try_fold(WRITE_COMMIT_HEADER_BYTES, usize::checked_add)
        .and_then(|bytes| u32::try_from(bytes).ok())
        .ok_or(WriteCommitCodecError::RecordLength)?;
        Ok(Self {
            kind,
            target,
            row_count,
            fragment_bytes,
            field_count,
            blob_type_bytes,
            body_bytes,
            property_count,
            property_bytes,
            record_bytes: record,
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
            [word(28), word(32), word(36), word(40), word(44)],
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
            (28, self.field_count),
            (32, self.blob_type_bytes),
            (36, self.body_bytes),
            (40, self.property_count),
            (44, self.property_bytes),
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
    pub const fn field_count(self) -> usize {
        self.field_count as usize
    }
    pub const fn blob_type_bytes(self) -> usize {
        self.blob_type_bytes as usize
    }
    pub const fn body_bytes(self) -> usize {
        self.body_bytes as usize
    }
    pub const fn property_count(self) -> usize {
        self.property_count as usize
    }
    pub const fn property_bytes(self) -> usize {
        self.property_bytes as usize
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
    /// Validate one assembled record: its header, exact length, UTF-8 blob
    /// type and property text, non-empty keys, positive field IDs and the
    /// declared property byte total.
    pub fn parse(record: &'a [u8]) -> Result<Self, WriteCommitCodecError> {
        let header = WriteCommitRecordHeader::parse(record)?;
        header.validate_record_bytes(record.len())?;
        let view = Self {
            header,
            payload: &record[WRITE_COMMIT_HEADER_BYTES..],
        };
        if header.kind() == RootRowKind::ArtifactDraft {
            if view.field_ids().any(|field| field <= 0) {
                return Err(WriteCommitCodecError::FieldIds);
            }
            std::str::from_utf8(view.blob_bytes()).map_err(|_| WriteCommitCodecError::BlobType)?;
            let mut property_bytes = 0usize;
            for property in view.raw_properties() {
                let (key, value) = property?;
                if key.is_empty() {
                    return Err(WriteCommitCodecError::PropertyKey);
                }
                property_bytes += key.len() + value.len();
            }
            if property_bytes != header.property_bytes() {
                return Err(WriteCommitCodecError::RecordLength);
            }
        }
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
    pub fn field_ids(&self) -> impl Iterator<Item = i32> + 'a {
        let fields = &self.payload[..self.header.field_count() * 4];
        fields
            .as_chunks::<4>()
            .0
            .iter()
            .map(|id| i32::from_le_bytes(*id))
    }
    fn blob_bytes(&self) -> &'a [u8] {
        let start = self.header.field_count() * 4;
        &self.payload[start..start + self.header.blob_type_bytes()]
    }
    pub fn blob_type(&self) -> &'a str {
        std::str::from_utf8(self.blob_bytes()).expect("blob type validated at parse")
    }
    pub fn body(&self) -> &'a [u8] {
        let start = self.header.field_count() * 4 + self.header.blob_type_bytes();
        &self.payload[start..start + self.header.body_bytes()]
    }
    pub fn properties(&self) -> impl Iterator<Item = (&'a str, &'a str)> + 'a {
        self.raw_properties()
            .map(|property| property.expect("properties validated at parse"))
    }
    fn raw_properties(
        &self,
    ) -> impl Iterator<Item = Result<(&'a str, &'a str), WriteCommitCodecError>> + 'a {
        let start = self.header.field_count() * 4
            + self.header.blob_type_bytes()
            + self.header.body_bytes();
        let mut rest = &self.payload[start..];
        let count = self.header.property_count();
        (0..count).map(move |_| {
            let mut text = || -> Result<&'a str, WriteCommitCodecError> {
                if rest.len() < 4 {
                    return Err(WriteCommitCodecError::RecordLength);
                }
                let length = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                let bytes = rest
                    .get(4..4 + length)
                    .ok_or(WriteCommitCodecError::RecordLength)?;
                rest = &rest[4 + length..];
                std::str::from_utf8(bytes).map_err(|_| WriteCommitCodecError::PropertyLimit)
            };
            let key = text()?;
            let value = text()?;
            Ok((key, value))
        })
    }
}

/// Cumulative facts of every record whose encoding has completed. Callers
/// carry them across input batches; they are not commit evidence.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriteCommitTotals {
    row_count_seen: bool,
    delete_verification_seen: bool,
    property_bytes: usize,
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
            RootRowKind::PreparedFragment => {}
            RootRowKind::ArtifactDraft => {
                next.property_bytes = next
                    .property_bytes
                    .checked_add(header.property_bytes())
                    .filter(|bytes| *bytes <= MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES)
                    .ok_or(WriteCommitCodecError::PropertyLimit)?;
            }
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
            Self::FieldIds => (FailureClass::Data, 209),
            Self::BlobType => (FailureClass::Data, 210),
            Self::BodyLimit => (FailureClass::Resource, 211),
            Self::PropertyLimit => (FailureClass::Resource, 212),
            Self::PropertyKey => (FailureClass::Data, 213),
            Self::NullValue => (FailureClass::Data, 214),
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
