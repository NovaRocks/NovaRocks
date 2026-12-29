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

//! Standard refresh facts carried by a materialized view result snapshot.

use uuid::Uuid;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConnectorMvSourceName {
    pub catalog: String,
    pub namespace: Vec<String>,
    pub name: String,
    pub uuid: Uuid,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ConnectorMvSourceState {
    Table {
        source: ConnectorMvSourceName,
        snapshot_id: Option<i64>,
        reference: Option<String>,
    },
    View {
        source: ConnectorMvSourceName,
        version_id: i32,
    },
    Unrecognized {
        source_type: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvRefreshState {
    pub view_uuid: Uuid,
    pub view_version_id: i32,
    pub refresh_start_timestamp_ms: u64,
    pub source_states: Vec<ConnectorMvSourceState>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorSnapshotOperation {
    Append,
    Delete,
    Overwrite,
    Replace,
}

/// The original Connector's visible removal count for an exact target selection.
#[derive(Clone, Debug)]
pub struct ConnectorMvPartitionRemoval(std::sync::Arc<PartitionRemoval>);

#[derive(Debug)]
struct PartitionRemoval {
    selection: crate::connector::read_stack::ConnectorMvTargetPartitionSelection,
    removed_rows: u64,
    payload: crate::connector::ConnectorProcessLocalPayload,
}

impl ConnectorMvPartitionRemoval {
    pub fn new(
        selection: crate::connector::read_stack::ConnectorMvTargetPartitionSelection,
        removed_rows: u64,
        payload: crate::connector::ConnectorProcessLocalPayload,
    ) -> Self {
        Self(std::sync::Arc::new(PartitionRemoval {
            selection,
            removed_rows,
            payload,
        }))
    }

    pub fn selection(&self) -> &crate::connector::read_stack::ConnectorMvTargetPartitionSelection {
        &self.0.selection
    }

    pub fn removed_rows(&self) -> u64 {
        self.0.removed_rows
    }

    pub fn payload(&self) -> &crate::connector::ConnectorProcessLocalPayload {
        &self.0.payload
    }
}

impl PartialEq for ConnectorMvPartitionRemoval {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ConnectorMvPartitionRemoval {}
