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

use novarocks_connector_types::{
    ConnectorEncodedPayload, ConnectorReadBinding, ConnectorReadRelationPayload,
};

use crate::{IdentityError, PhysicalProperties, ValueType, stable_identity};

pub use novarocks_connector_types::ConnectorReadInputVersion as ExactInputVersion;

/// Frozen, no-I/O connector relation reference.
///
/// The relation contains distinct connector-private table and read-view values
/// with public exact binding headers. Runtime handles and connector instances
/// are resolved later by the execution application from this immutable
/// reference.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConnectorReadReference {
    pub binding: ConnectorReadBinding,
    pub input_version: ExactInputVersion,
    pub relation: ConnectorReadRelationPayload,
}

/// Exact connector column identity associated with the same frozen relation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorColumnReference {
    pub column_payload: ConnectorEncodedPayload,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationField {
    pub column: ConnectorColumnReference,
    pub ty: ValueType,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DataRelation {
    pub read: ConnectorReadReference,

    /// Digest of the exact frozen row/split selection represented by this scan.
    pub selection_digest: [u8; 32],
    pub schema: Box<[RelationField]>,
    pub provided_properties: PhysicalProperties,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MetadataRelationKind(Box<str>);

impl MetadataRelationKind {
    pub fn try_new(value: impl AsRef<str>) -> Result<Self, IdentityError> {
        stable_identity("metadata relation kind", value).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Closed source contract for connector metadata discovery.
///
/// `coverage_evidence` is connector-defined immutable evidence for the exact
/// source coverage represented by this relation. It does not grant I/O or
/// publication authority.
#[derive(Clone, Debug, PartialEq)]
pub struct MetadataRelation {
    pub kind: MetadataRelationKind,
    pub read: ConnectorReadReference,

    /// Digest of the exact frozen metadata selection represented by this scan.
    pub selection_digest: [u8; 32],
    pub schema: Box<[RelationField]>,
    pub provided_properties: PhysicalProperties,
    pub coverage_evidence: Box<[u8]>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Relation {
    Data(DataRelation),
    Metadata(MetadataRelation),
}

impl Relation {
    pub const fn read(&self) -> &ConnectorReadReference {
        match self {
            Self::Data(relation) => &relation.read,
            Self::Metadata(relation) => &relation.read,
        }
    }

    pub fn schema(&self) -> &[RelationField] {
        match self {
            Self::Data(relation) => &relation.schema,
            Self::Metadata(relation) => &relation.schema,
        }
    }

    /// Digest of the exact frozen selection represented by this scan.
    pub const fn selection_digest(&self) -> [u8; 32] {
        match self {
            Self::Data(relation) => relation.selection_digest,
            Self::Metadata(relation) => relation.selection_digest,
        }
    }

    pub fn provided_properties(&self) -> &PhysicalProperties {
        match self {
            Self::Data(relation) => &relation.provided_properties,
            Self::Metadata(relation) => &relation.provided_properties,
        }
    }
}
