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

use uuid::Uuid;
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorWriteOperationId(Uuid);

impl ConnectorWriteOperationId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

impl From<super::LakePublicationId> for ConnectorWriteOperationId {
    fn from(publication_id: super::LakePublicationId) -> Self {
        Self::from_bytes(publication_id.to_bytes())
    }
}

impl std::fmt::Display for ConnectorWriteOperationId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::str::FromStr for ConnectorWriteOperationId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(value).map(Self)
    }
}

impl Default for ConnectorWriteOperationId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorMutationOperationId(Uuid);

impl ConnectorMutationOperationId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

impl Default for ConnectorMutationOperationId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct CredentialAcquisitionOwnerId(uuid::Uuid);
impl CredentialAcquisitionOwnerId {
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7())
    }
}
impl Default for CredentialAcquisitionOwnerId {
    fn default() -> Self {
        Self::new()
    }
}
impl std::fmt::Debug for CredentialAcquisitionOwnerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CredentialAcquisitionOwnerId { .. }")
    }
}

/// One original seed authorization instance, independent of query/lease ids.
/// Copies of this value name the same grant; a new grant gets a fresh identity.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct VendedS3SeedGrantId(uuid::Uuid);
impl VendedS3SeedGrantId {
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7())
    }
}
impl Default for VendedS3SeedGrantId {
    fn default() -> Self {
        Self::new()
    }
}
impl std::fmt::Debug for VendedS3SeedGrantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VendedS3SeedGrantId { .. }")
    }
}


/// Process-local statement identity selected by the coordinator operation owner.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorCleanupOperationId(Uuid);

impl ConnectorCleanupOperationId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

impl Default for ConnectorCleanupOperationId {
    fn default() -> Self {
        Self::new()
    }
}

