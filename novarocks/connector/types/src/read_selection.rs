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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadSelector {
    Current,
    SnapshotId(i64),
    TimestampMicros(i64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorScanSelection {
    Snapshot(ConnectorReadSelector),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorScanAdmission {
    Snapshot,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadRelationVersion {
    Current,
    SnapshotId(i64),
    /// Rows of one snapshot, read through one schema the metadata retains.
    SnapshotInSchema {
        snapshot_id: i64,
        schema_id: i32,
    },
    Reference,
}

impl TryFrom<ConnectorReadRelationVersion> for crate::ConnectorReadMetadataVersion {
    type Error = crate::ConnectorError;

    fn try_from(value: ConnectorReadRelationVersion) -> Result<Self, Self::Error> {
        match value {
            ConnectorReadRelationVersion::Current => Ok(Self::Current),
            ConnectorReadRelationVersion::SnapshotId(id) => Self::try_new(Self::SnapshotId(id)),
            ConnectorReadRelationVersion::SnapshotInSchema { .. } => Err(invalid(
                "connector metadata request cannot select a table schema",
            )),
            ConnectorReadRelationVersion::Reference => Err(invalid(
                "connector metadata request cannot preserve a reference without its name",
            )),
        }
    }
}

fn invalid(message: impl Into<String>) -> crate::ConnectorError {
    crate::ConnectorError::new(crate::ConnectorErrorKind::InvalidRequest, message)
}
