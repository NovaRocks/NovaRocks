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
//! Records contain STA1, total bytes (including the header), the zero-based
//! manifest ordinal and the opaque body. Both integers are little-endian u32.
//! Validate the fixed prefix before reserving space for a spanning record.

pub const STATISTICS_HEADER_BYTES: usize = 12;
const MAGIC: [u8; 4] = *b"STA1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsCodecError {
    Schema,
    NullValue,
    RowCountOverflow,
    ByteCountOverflow,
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
            Self::RowCountOverflow => "statistics artifact row count overflow",
            Self::ByteCountOverflow => "statistics artifact byte count overflow",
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
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatisticsArtifactHeader {
    ordinal: u32,
    record_bytes: u32,
}
impl StatisticsArtifactHeader {
    pub fn try_new(ordinal: usize, body: usize) -> Result<Self, StatisticsCodecError> {
        let record = STATISTICS_HEADER_BYTES
            .checked_add(body)
            .ok_or(StatisticsCodecError::RecordLength)?;
        Ok(Self {
            ordinal: u32::try_from(ordinal).map_err(|_| StatisticsCodecError::RecordLength)?,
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
        let record_bytes = word(4);
        if (record_bytes as usize) < STATISTICS_HEADER_BYTES {
            return Err(StatisticsCodecError::RecordLength);
        }
        Ok(Self {
            record_bytes,
            ordinal: word(8),
        })
    }
    pub const fn ordinal(self) -> usize {
        self.ordinal as usize
    }
    pub const fn body_bytes(self) -> usize {
        self.record_bytes() - STATISTICS_HEADER_BYTES
    }
    pub const fn record_bytes(self) -> usize {
        self.record_bytes as usize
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
        bytes[4..8].copy_from_slice(&self.record_bytes.to_le_bytes());
        bytes[8..].copy_from_slice(&self.ordinal.to_le_bytes());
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
    pub fn parse(record: &'a [u8]) -> Result<Self, StatisticsCodecError> {
        let header = StatisticsArtifactHeader::parse(record)?;
        header.validate_record_bytes(record.len())?;
        Ok(Self {
            header,
            payload: &record[STATISTICS_HEADER_BYTES..],
        })
    }
    pub fn ordinal(&self) -> usize {
        self.header.ordinal()
    }
    pub fn body(&self) -> &'a [u8] {
        self.payload
    }
}

impl novarocks_execution_types::failure::FailureProjection for StatisticsCodecError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Schema => (FailureClass::Invariant, 100),
            Self::NullValue => (FailureClass::Data, 101),
            Self::RowCountOverflow => (FailureClass::Resource, 105),
            Self::ByteCountOverflow => (FailureClass::Resource, 106),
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
