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

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorMutationOperationId(Uuid);

impl ConnectorMutationOperationId {
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct CredentialAcquisitionOwnerId(uuid::Uuid);
impl CredentialAcquisitionOwnerId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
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
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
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
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

use std::sync::{Arc, Mutex, OnceLock};

/// Effective identity of one runtime operation. Never part of a static recipe.
#[derive(Clone)]
pub struct ConnectorIdentity(Arc<IdentitySnapshot>);

struct IdentitySnapshot {
    user: Arc<str>,
    groups: Box<[String]>,
    observation: OnceLock<SnapshotObservation>,
}

// Observation is local to an allocation, not part of the operation's semantics.
impl PartialEq for ConnectorIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.user() == other.user() && self.groups() == other.groups()
    }
}
impl Eq for ConnectorIdentity {}

impl std::hash::Hash for ConnectorIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.user().hash(state);
        self.groups().hash(state);
    }
}

impl std::fmt::Debug for ConnectorIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorIdentity")
            .field("group_count", &self.groups().len())
            .finish_non_exhaustive()
    }
}

/// Role-local observation of complete snapshots through their last alias.
#[derive(Clone, Default)]
pub struct IdentitySnapshotTracker(Arc<Mutex<IdentitySnapshotStatus>>);

#[derive(Clone, Copy, Default)]
pub struct IdentitySnapshotStatus {
    pub snapshots: usize,
    pub requested_bytes: usize,
}

impl IdentitySnapshotTracker {
    pub fn status(&self) -> IdentitySnapshotStatus {
        *self.0.lock().unwrap_or_else(|error| error.into_inner())
    }
}

struct SnapshotObservation {
    tracker: IdentitySnapshotTracker,
    bytes: usize,
}

impl Drop for SnapshotObservation {
    fn drop(&mut self) {
        let mut status = self
            .tracker
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        status.snapshots -= 1;
        status.requested_bytes -= self.bytes;
    }
}

impl ConnectorIdentity {
    pub fn new(user: impl Into<Arc<str>>, mut groups: Vec<String>) -> Result<Self, &'static str> {
        let user = user.into();
        if user.trim().is_empty() || groups.iter().any(|group| group.trim().is_empty()) {
            return Err("operation user and group names must be nonempty");
        }
        groups.sort_unstable();
        groups.dedup();
        Ok(Self(Arc::new(IdentitySnapshot {
            user,
            groups: groups.into(),
            observation: OnceLock::new(),
        })))
    }

    pub fn user(&self) -> &Arc<str> {
        &self.0.user
    }

    pub fn groups(&self) -> &[String] {
        &self.0.groups
    }

    /// Observation never grants capacity. Clones share the original receipt.
    pub fn observe_snapshot(&self, tracker: &IdentitySnapshotTracker) {
        use novarocks_scalar_types::owned_resources::layout::arc_layout;
        use std::alloc::Layout;
        let (Ok(snapshot), Ok(user)) = (
            arc_layout(Layout::new::<IdentitySnapshot>()),
            arc_layout(Layout::for_value(self.user().as_ref())),
        ) else {
            return;
        };
        self.0.observation.get_or_init(|| {
            let bytes = snapshot.size()
                + user.size()
                + std::mem::size_of_val(self.groups())
                + self.groups().iter().map(String::capacity).sum::<usize>();
            let mut status = tracker.0.lock().unwrap_or_else(|error| error.into_inner());
            status.snapshots += 1;
            status.requested_bytes += bytes;
            SnapshotObservation {
                tracker: tracker.clone(),
                bytes,
            }
        });
    }
}

/// Background work has no statement subject.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperationIdentity {
    Statement(ConnectorIdentity),
    Background,
}
