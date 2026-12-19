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

//! Private StatisticsArtifactV1 body codec, independent of root transport.
//!
//! Each record starts with exactly 24 bytes: ASCII `STA1`, then five u32LE
//! declarations (complete record bytes INCLUDING this header, field count,
//! blob-type bytes, body bytes, property count). Properties must be empty.
//! Payload is ordered i32LE field IDs, UTF-8 blob type, then opaque body bytes.
//! Headers and payload may cross segments; there is no padding, sequence or ACK.
//! A consumer must assemble the fixed header, validate declarations BEFORE
//! reserving/copying the payload, and reject an incomplete record at End.

use novarocks_connector_types::{
    MAX_CONNECTOR_STATISTICS_COLUMNS, MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES,
};

pub const STATISTICS_HEADER_BYTES: usize = 24;
const MAGIC: [u8; 4] = *b"STA1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsCodecError {
    Schema,
    NullValue,
    FieldIds,
    BlobType,
    RowCountOverflow,
    ByteCountOverflow,
    Properties,
    TruncatedHeader,
    HeaderVersion,
    RecordLength,
    TruncatedRecord,
    TrailingRecordBytes,
    Failed,
    Cancelled,
}
impl std::fmt::Display for StatisticsCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Schema => "statistics artifact schema mismatch",
            Self::NullValue => "statistics artifact contains a null value",
            Self::FieldIds => "statistics artifact field IDs must be positive, unique and bounded",
            Self::BlobType => "statistics artifact blob type is empty or too large",
            Self::RowCountOverflow => "statistics artifact row count overflow",
            Self::ByteCountOverflow => "statistics artifact byte count overflow",
            Self::Properties => "ANALYZE statistics artifact properties must be empty",
            Self::TruncatedHeader => "statistics artifact header is truncated",
            Self::HeaderVersion => "unsupported statistics artifact header version",
            Self::RecordLength => {
                "statistics artifact record length disagrees with its declarations"
            }
            Self::TruncatedRecord => "statistics artifact record is truncated",
            Self::TrailingRecordBytes => "statistics artifact record has trailing bytes",
            Self::Failed => "statistics artifact cursor has failed",
            Self::Cancelled => "statistics artifact cursor was cancelled",
        })
    }
}
impl std::error::Error for StatisticsCodecError {}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatisticsCodecTotals {
    pub rows: usize,
    pub body_bytes: usize,
    /// Includes headers and field IDs as well as blob-type bytes.
    pub metadata_bytes: usize,
}
impl StatisticsCodecTotals {
    /// Pure cumulative declaration preflight; publishes no artifact facts.
    pub fn checked_add(
        self,
        header: StatisticsArtifactHeader,
    ) -> Result<Self, StatisticsCodecError> {
        Ok(Self {
            rows: self
                .rows
                .checked_add(1)
                .ok_or(StatisticsCodecError::RowCountOverflow)?,
            body_bytes: self
                .body_bytes
                .checked_add(header.body_bytes())
                .ok_or(StatisticsCodecError::ByteCountOverflow)?,
            metadata_bytes: self
                .metadata_bytes
                .checked_add(header.metadata_bytes())
                .ok_or(StatisticsCodecError::ByteCountOverflow)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatisticsArtifactHeader {
    field_count: u32,
    blob_type_bytes: u32,
    body_bytes: u32,
    record_bytes: u32,
}
impl StatisticsArtifactHeader {
    pub fn try_new(fields: usize, blob: usize, body: usize) -> Result<Self, StatisticsCodecError> {
        if fields == 0 || fields > MAX_CONNECTOR_STATISTICS_COLUMNS {
            return Err(StatisticsCodecError::FieldIds);
        }
        if blob == 0 || blob > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES {
            return Err(StatisticsCodecError::BlobType);
        }
        let record = STATISTICS_HEADER_BYTES
            .checked_add(
                fields
                    .checked_mul(4)
                    .ok_or(StatisticsCodecError::RecordLength)?,
            )
            .and_then(|bytes| bytes.checked_add(blob))
            .and_then(|bytes| bytes.checked_add(body))
            .ok_or(StatisticsCodecError::RecordLength)?;
        Ok(Self {
            field_count: fields as u32,
            blob_type_bytes: blob as u32,
            body_bytes: body as u32,
            record_bytes: u32::try_from(record).map_err(|_| StatisticsCodecError::RecordLength)?,
        })
    }
    /// Reads only the fixed prefix, ignoring any following payload. Lengths
    /// are bounded and checked without copying, allocating or accessing body.
    pub fn parse(prefix: &[u8]) -> Result<Self, StatisticsCodecError> {
        if prefix.len() < STATISTICS_HEADER_BYTES {
            return Err(StatisticsCodecError::TruncatedHeader);
        }
        if prefix[..4] != MAGIC {
            return Err(StatisticsCodecError::HeaderVersion);
        }
        let word = |at: usize| u32::from_le_bytes(prefix[at..at + 4].try_into().unwrap());
        if word(20) != 0 {
            return Err(StatisticsCodecError::Properties);
        }
        let header = Self::try_new(word(8) as usize, word(12) as usize, word(16) as usize)?;
        if header.record_bytes != word(4) {
            return Err(StatisticsCodecError::RecordLength);
        }
        Ok(header)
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
    pub const fn record_bytes(self) -> usize {
        self.record_bytes as usize
    }
    pub const fn metadata_bytes(self) -> usize {
        self.record_bytes() - self.body_bytes()
    }
    /// A single assembled record must have precisely its declared length.
    /// End with fewer bytes is not an empty or completed artifact.
    pub fn validate_record_bytes(self, available: usize) -> Result<(), StatisticsCodecError> {
        match available.cmp(&self.record_bytes()) {
            std::cmp::Ordering::Less => Err(StatisticsCodecError::TruncatedRecord),
            std::cmp::Ordering::Greater => Err(StatisticsCodecError::TrailingRecordBytes),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }
    pub fn bytes(self) -> [u8; STATISTICS_HEADER_BYTES] {
        let mut bytes = [0; STATISTICS_HEADER_BYTES];
        bytes[..4].copy_from_slice(&MAGIC);
        for (at, value) in [
            (4, self.record_bytes),
            (8, self.field_count),
            (12, self.blob_type_bytes),
            (16, self.body_bytes),
        ] {
            bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        bytes
    }
}

/// One complete, validated statistics artifact record, borrowed.
#[derive(Clone, Copy, Debug)]
pub struct StatisticsArtifactRecordView<'a> {
    header: StatisticsArtifactHeader,
    payload: &'a [u8],
}

impl<'a> StatisticsArtifactRecordView<'a> {
    /// Validate one assembled record: its header, exact length, positive
    /// field IDs and UTF-8 blob type. Properties are always empty.
    pub fn parse(record: &'a [u8]) -> Result<Self, StatisticsCodecError> {
        let header = StatisticsArtifactHeader::parse(record)?;
        header.validate_record_bytes(record.len())?;
        let view = Self {
            header,
            payload: &record[STATISTICS_HEADER_BYTES..],
        };
        if view.field_ids().any(|field| field <= 0) {
            return Err(StatisticsCodecError::FieldIds);
        }
        std::str::from_utf8(view.blob_bytes()).map_err(|_| StatisticsCodecError::BlobType)?;
        Ok(view)
    }
    pub fn field_ids(&self) -> impl ExactSizeIterator<Item = i32> + Clone + 'a {
        self.payload[..self.header.field_count() * 4]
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
}

impl novarocks_execution_types::failure::FailureProjection for StatisticsCodecError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Schema => (FailureClass::Invariant, 100),
            Self::NullValue => (FailureClass::Data, 101),
            Self::FieldIds => (FailureClass::Data, 102),
            Self::BlobType => (FailureClass::Data, 103),
            Self::RowCountOverflow => (FailureClass::Resource, 105),
            Self::ByteCountOverflow => (FailureClass::Resource, 106),
            Self::Properties => (FailureClass::Data, 107),
            Self::TruncatedHeader => (FailureClass::Data, 108),
            Self::HeaderVersion => (FailureClass::Data, 109),
            Self::RecordLength => (FailureClass::Data, 110),
            Self::TruncatedRecord => (FailureClass::Data, 111),
            Self::TrailingRecordBytes => (FailureClass::Data, 112),
            Self::Failed => (FailureClass::Invariant, 113),
            Self::Cancelled => (FailureClass::Control, 114),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
