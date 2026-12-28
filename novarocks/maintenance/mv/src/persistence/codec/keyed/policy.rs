// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Policy dependencies belong to the private publication. They do not
//! participate in the definition occurrence order or incremental windows.

use novarocks_connector_api::connector::{ConnectorMvSourceName, ConnectorMvSourceState};
use prost::Message;
use uuid::Uuid;

use super::{PersistenceCodecError, malformed, proto, required, wire};

/// Reasons why the comparable policy endpoints alone cannot establish freshness.
/// A named selection is unknown even if it resolved to the current main snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyFreshness(u32);

impl PolicyFreshness {
    pub const COMPARABLE: Self = Self(0);
    pub const NON_DETERMINISTIC: Self = Self(1);
    pub const UNVERSIONED: Self = Self(1 << 1);
    pub const CROSS_CATALOG: Self = Self(1 << 2);
    pub const NAMED_REFERENCE: Self = Self(1 << 3);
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
    sources: &[ConnectorMvSourceState],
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

fn encode_source(
    value: &ConnectorMvSourceState,
) -> Result<proto::PolicySource, PersistenceCodecError> {
    use proto::policy_source::Endpoint;
    let (source, endpoint) = match value {
        ConnectorMvSourceState::Table {
            source,
            snapshot_id,
            reference,
        } => {
            if !matches!(
                (reference.as_deref(), snapshot_id),
                (Some("main"), _) | (None, Some(_))
            ) {
                return malformed("invalid comparable policy table endpoint");
            }
            (
                source,
                Endpoint::Table(proto::PolicyTable {
                    snapshot_id: *snapshot_id,
                    reference: reference.clone(),
                }),
            )
        }
        ConnectorMvSourceState::View { source, version_id } if *version_id > 0 => {
            (source, Endpoint::ViewVersionId(*version_id))
        }
        ConnectorMvSourceState::View { .. } => return malformed("invalid policy view version"),
        ConnectorMvSourceState::Unrecognized { .. } => {
            return malformed("unrecognized source in policy dependencies");
        }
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
    bytes: &[u8],
) -> Result<(Vec<ConnectorMvSourceState>, PolicyFreshness), PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::PublicationPolicy)?;
    let dto =
        proto::PublicationPolicy::decode(bytes).map_err(PersistenceCodecError::ProtobufDecode)?;
    let freshness = PolicyFreshness(required(
        dto.unknown_kinds,
        "publication.policy.unknown_kinds",
    )?);
    if freshness.0 >= 1 << 7 {
        return malformed("unknown policy dependency kind");
    }
    let sources = dto
        .sources
        .into_iter()
        .map(decode_source)
        .collect::<Result<Vec<_>, _>>()?;
    if encode(&sources, freshness)?.encode_to_vec() != bytes {
        return malformed("non-canonical policy dependencies");
    }
    Ok((sources, freshness))
}

fn decode_source(
    value: proto::PolicySource,
) -> Result<ConnectorMvSourceState, PersistenceCodecError> {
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
            Endpoint::Table(table) => ConnectorMvSourceState::Table {
                source,
                snapshot_id: table.snapshot_id,
                reference: table.reference,
            },
            Endpoint::ViewVersionId(version_id) => {
                ConnectorMvSourceState::View { source, version_id }
            }
        },
    )
}
