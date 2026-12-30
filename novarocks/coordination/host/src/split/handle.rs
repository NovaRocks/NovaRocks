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

//! Catalog-scoped engine wrappers around validated connector carriers.

use novarocks_connector_api::connector::read_stack::ConnectorReadSplit;

/// One enumerated split with the length of its encoded connector message. The
/// length lets a scheduler cut an update without encoding or keeping messages.
///
/// It carries no catalog because connector identity belongs to the scan's
/// frozen facts, not to the assignment that routes this split.
#[derive(Clone, Debug)]
pub struct MeasuredSplit {
    split: ConnectorReadSplit,
    encoded_len: usize,
}

impl MeasuredSplit {
    pub fn new(split: ConnectorReadSplit, encoded_len: usize) -> Self {
        Self { split, encoded_len }
    }

    pub const fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    /// Only remotely readable splits can use a soft placement preference.
    pub(super) fn remote_affinity_key(&self) -> Option<&str> {
        let facts = self.split.facts();
        if facts.remotely_accessible() {
            facts.affinity_key()
        } else {
            None
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn catalog_name(&self) -> &str {
        self.split
            .binding()
            .catalog_handle()
            .catalog_name()
            .as_str()
    }

    pub fn into_split(self) -> ConnectorReadSplit {
        self.split
    }

    /// Relative scheduling cost. Weight only influences placement; it never
    /// changes what the split reads.
    pub fn weight_raw(&self) -> u64 {
        self.split.facts().split_weight().raw_value()
    }

    pub fn retained_bytes(&self) -> u64 {
        self.split.facts().retained_size_in_bytes()
    }
}
