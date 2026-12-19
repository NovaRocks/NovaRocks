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

//! Frozen source endpoints and exact partition slice facts.

use crate::{ConnectorError, ConnectorErrorKind};
use std::num::NonZeroU32;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorReadChangeWindow {
    from_snapshot_id: i64,
    to_snapshot_id: i64,
}

impl ConnectorReadChangeWindow {
    pub const fn new(from_snapshot_id: i64, to_snapshot_id: i64) -> Self {
        Self {
            from_snapshot_id,
            to_snapshot_id,
        }
    }

    pub const fn from_snapshot_id(&self) -> i64 {
        self.from_snapshot_id
    }

    pub const fn to_snapshot_id(&self) -> i64 {
        self.to_snapshot_id
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadSourceSelection {
    Snapshot(i64),
    /// The data snapshot of the original Current observation, projected
    /// through that observation's declared schema.
    CurrentAtSnapshot(i64),
    ChangeWindow(ConnectorReadChangeWindow),
}

impl ConnectorReadSourceSelection {
    pub const fn to_snapshot_id(self) -> i64 {
        match self {
            Self::Snapshot(snapshot) | Self::CurrentAtSnapshot(snapshot) => snapshot,
            Self::ChangeWindow(window) => window.to_snapshot_id(),
        }
    }
}

/// A projection cannot choose a new endpoint or change the prepared decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadSourceProjection {
    To,
    From,
    Delta,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ConnectorChangePartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket { buckets: NonZeroU32 },
    Truncate { width: NonZeroU32 },
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ConnectorChangePartitionValue {
    Null,
    String(Arc<str>),
}

/// An ordered source coordinate for a target partition field proved by MV mapping.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConnectorExactSourcePartitionField {
    pub source_field_id: bytes::Bytes,
    pub transform: ConnectorChangePartitionTransform,
}

/// Physical data-file metrics over all files included by the exact source
/// predicate. Delete applicability can decrease the logical result row count.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorExactPartitionSliceVolume {
    pub record_count: u128,
    pub file_size_in_bytes: u128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorExactPartitionSliceOutcome {
    Proven(ConnectorExactPartitionSliceVolume),
    NotAligned,
}

/// The complete inverse image of affected target keys at the enclosing To pin.
/// The connector must prove it can evaluate this predicate exactly before
/// admitting the read. It may not turn it into an unrestricted snapshot read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorExactSourcePartitionSlice {
    fields: Arc<[ConnectorExactSourcePartitionField]>,
    keys: Arc<[Vec<ConnectorChangePartitionValue>]>,
}

impl ConnectorExactSourcePartitionSlice {
    pub fn try_new(
        fields: Vec<ConnectorExactSourcePartitionField>,
        keys: Arc<[Vec<ConnectorChangePartitionValue>]>,
    ) -> Result<Self, ConnectorError> {
        if fields.is_empty()
            || fields.iter().any(|field| field.source_field_id.is_empty())
            || keys.iter().any(|key| key.len() != fields.len())
            || keys.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "exact source partition slice requires fields and ordered distinct complete keys",
            ));
        }
        Ok(Self {
            fields: fields.into(),
            keys,
        })
    }

    pub fn fields(&self) -> &[ConnectorExactSourcePartitionField] {
        &self.fields
    }

    pub fn keys(&self) -> &[Vec<ConnectorChangePartitionValue>] {
        &self.keys
    }
}
