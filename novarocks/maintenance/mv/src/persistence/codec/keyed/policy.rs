// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Policy dependencies belong to the private publication. They do not
//! participate in the definition occurrence order or incremental windows.

use super::super::{
    ReadSelection,
    binding_codec::{decode_selection, encode_selection},
};
use novarocks_connector_api::connector::ConnectorMvSourceName;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PolicySource {
    View {
        source: ConnectorMvSourceName,
        version_id: i32,
    },
    Table {
        source: ConnectorMvSourceName,
        selection: ReadSelection,
        snapshot_id: Option<i64>,
    },
    Storage {
        source: ConnectorMvSourceName,
        snapshot_id: i64,
    },
}

pub(super) fn point(id: Option<i64>) -> proto::PublicationEndpoint {
    use proto::publication_endpoint::Point;
    proto::PublicationEndpoint {
        point: Some(match id {
            Some(id) => Point::SnapshotId(id),
            None => Point::EmptyMain(true),
        }),
    }
}

pub(super) fn read_point(
    value: proto::PublicationEndpoint,
) -> Result<Option<i64>, PersistenceCodecError> {
    use proto::publication_endpoint::Point;
    match required(value.point, "publication.endpoint")? {
        Point::SnapshotId(id) => Ok(Some(id)),
        Point::EmptyMain(true) => Ok(None),
        Point::EmptyMain(false) => malformed("invalid empty main endpoint"),
    }
}

use uuid::Uuid;

use super::{PersistenceCodecError, malformed, proto, required};

/// Reasons why the comparable policy endpoints alone cannot establish freshness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyFreshness(u32);

impl PolicyFreshness {
    pub const COMPARABLE: Self = Self(0);
    pub const NON_DETERMINISTIC: Self = Self(1);
    pub const UNVERSIONED: Self = Self(1 << 1);
    pub const CROSS_CATALOG: Self = Self(1 << 2);
    pub const ICEBERG_METADATA: Self = Self(1 << 4);
    pub const SYSTEM: Self = Self(1 << 5);
    pub const TABLE_CHANGES: Self = Self(1 << 6);

    pub fn contains(self, kind: Self) -> bool {
        if kind == Self::COMPARABLE {
            self == kind
        } else {
            self.0 & kind.0 == kind.0
        }
    }
}

impl std::ops::BitOr for PolicyFreshness {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl std::ops::BitOrAssign for PolicyFreshness {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

pub(super) fn encode(
    sources: &[PolicySource],
    freshness: PolicyFreshness,
) -> Result<proto::PublicationPolicy, PersistenceCodecError> {
    Ok(proto::PublicationPolicy {
        sources: sources
            .iter()
            .map(encode_source)
            .collect::<Result<_, _>>()?,
        unknown_kinds: Some(freshness.0),
    })
}

fn encode_source(value: &PolicySource) -> Result<proto::PolicySource, PersistenceCodecError> {
    use proto::policy_source::Endpoint;
    let (source, endpoint) = match value {
        PolicySource::Table {
            source,
            snapshot_id,
            selection,
        } => {
            if !selection.accepts(*snapshot_id) {
                return malformed("policy table endpoint contradicts its selection");
            }
            (
                source,
                Endpoint::Table(proto::PolicyTable {
                    endpoint: Some(point(*snapshot_id)),
                    selection: Some(encode_selection(selection)),
                }),
            )
        }
        PolicySource::Storage {
            source,
            snapshot_id,
        } => (source, Endpoint::Storage(point(Some(*snapshot_id)))),
        PolicySource::View { source, version_id } if *version_id > 0 => {
            (source, Endpoint::ViewVersionId(*version_id))
        }
        PolicySource::View { .. } => return malformed("invalid policy view version"),
    };
    if source.catalog.is_empty() || source.name.is_empty() {
        return malformed("missing policy source name");
    }
    Ok(proto::PolicySource {
        catalog: Some(source.catalog.clone()),
        namespace: source.namespace.clone(),
        name: Some(source.name.clone()),
        uuid: Some(source.uuid.as_bytes().to_vec()),
        endpoint: Some(endpoint),
    })
}

pub(super) fn decode(
    dto: proto::PublicationPolicy,
) -> Result<(Vec<PolicySource>, PolicyFreshness), PersistenceCodecError> {
    let freshness = PolicyFreshness(required(
        dto.unknown_kinds,
        "publication.policy.unknown_kinds",
    )?);
    if freshness.0 >= 1 << 7 || freshness.0 & (1 << 3) != 0 {
        return malformed("unknown policy dependency kind");
    }
    let sources = dto
        .sources
        .into_iter()
        .map(decode_source)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((sources, freshness))
}

fn decode_source(value: proto::PolicySource) -> Result<PolicySource, PersistenceCodecError> {
    use proto::policy_source::Endpoint;
    let source = ConnectorMvSourceName {
        catalog: required(value.catalog, "publication.policy.catalog")?,
        namespace: value.namespace,
        name: required(value.name, "publication.policy.name")?,
        uuid: Uuid::from_slice(&required(value.uuid, "publication.policy.uuid")?).map_err(
            |_| PersistenceCodecError::MalformedWire("invalid policy source UUID".into()),
        )?,
    };
    Ok(
        match required(value.endpoint, "publication.policy.endpoint")? {
            Endpoint::Table(table) => PolicySource::Table {
                source,
                snapshot_id: read_point(required(table.endpoint, "policy.endpoint")?)?,
                selection: decode_selection(required(table.selection, "policy.selection")?)?,
            },
            Endpoint::Storage(endpoint) => PolicySource::Storage {
                source,
                snapshot_id: required(read_point(endpoint)?, "policy.storage.snapshot")?,
            },
            Endpoint::ViewVersionId(version_id) => PolicySource::View { source, version_id },
        },
    )
}
