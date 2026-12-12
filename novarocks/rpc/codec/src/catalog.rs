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

//! Validated generated catalog carriers.

use novarocks_execution_types::CatalogManagementMode;
use prost::Message;

use crate::{FieldPath, ProtocolError, ProtocolErrorKind};
use novarocks_connector_api::connector::DevMemoryCatalogDefinition;
use novarocks_connector_types::{
    CATALOG_VERSION_BYTES, CatalogCredentialBinding, CatalogCredentialMode,
    CatalogCredentialPurpose, CatalogHandle, CatalogProperties, CatalogProperty, CatalogVersion,
    ConnectorInstanceId, ConnectorProviderId, CredentialConsumerRole, MAX_CATALOG_SET_BYTES,
    MAX_CATALOGS_PER_QUERY, MAX_PRUNE_CATALOG_SET_BYTES, MAX_REACHABLE_CATALOGS_PER_PRUNE,
    NodeLocalCredentialReference, StaticCredentialReference,
};
use novarocks_proto::catalog as wire;

/// One exact, validated query-wide catalog contribution.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogSet {
    raw: wire::CatalogSet,
}

/// One complete, validated reachability snapshot for one backend.
///
/// The snapshot intentionally carries the full `CatalogHandle` rather than a
/// catalog name: pruning a newly installed incarnation from an older query's
/// reachability set would otherwise be possible.
#[derive(Clone, Debug, PartialEq)]
pub struct PruneCatalogsRequest {
    raw: wire::PruneCatalogsRequest,
}

/// The closed outcome of a catalog reachability prune request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PruneCatalogsOutcome {
    Accepted,
    Rejected { safe_detail: String },
}

/// Validated response to a reachability prune request.
#[derive(Clone, Debug, PartialEq)]
pub struct PruneCatalogsResponse {
    raw: wire::PruneCatalogsResponse,
}

impl CatalogSet {
    pub fn new(
        catalogs: impl IntoIterator<Item = CatalogProperties>,
    ) -> Result<Self, ProtocolError> {
        Self::parse(wire::CatalogSet {
            catalogs: catalogs
                .into_iter()
                .map(encode_catalog_properties)
                .collect::<Result<Vec<_>, _>>()?,
        })
    }

    pub fn parse(raw: wire::CatalogSet) -> Result<Self, ProtocolError> {
        if raw.encoded_len() > MAX_CATALOG_SET_BYTES {
            return Err(resource_exhausted(
                FieldPath::root("catalog_set"),
                "encoded catalog set exceeds 1 MiB",
            ));
        }
        if raw.catalogs.len() > MAX_CATALOGS_PER_QUERY {
            return Err(resource_exhausted(
                FieldPath::root("catalog_set").field("catalogs"),
                "catalog set exceeds 256 entries",
            ));
        }
        let mut previous_name = None;
        for (index, properties) in raw.catalogs.iter().cloned().enumerate() {
            let properties = decode_catalog_properties(
                properties,
                FieldPath::root("catalog_set")
                    .field("catalogs")
                    .index(index),
            )?;
            let name = properties.handle().catalog_name().as_str().to_owned();
            if previous_name
                .as_deref()
                .is_some_and(|previous| previous >= name.as_str())
            {
                return Err(invalid(
                    FieldPath::root("catalog_set")
                        .field("catalogs")
                        .index(index),
                    "catalogs must be strictly sorted by catalog name with no duplicate name",
                ));
            }
            previous_name = Some(name);
        }
        Ok(Self { raw })
    }

    pub const fn as_proto(&self) -> &wire::CatalogSet {
        &self.raw
    }

    pub fn catalogs(&self) -> Result<Vec<CatalogProperties>, ProtocolError> {
        self.raw
            .catalogs
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, properties)| {
                decode_catalog_properties(
                    properties,
                    FieldPath::root("catalog_set")
                        .field("catalogs")
                        .index(index),
                )
            })
            .collect()
    }
}

impl PruneCatalogsRequest {
    pub fn new(
        reachable_catalogs: impl IntoIterator<Item = CatalogHandle>,
    ) -> Result<Self, ProtocolError> {
        Self::parse(wire::PruneCatalogsRequest {
            reachable_catalogs: reachable_catalogs
                .into_iter()
                .map(|handle| encode_catalog_handle(&handle))
                .collect(),
        })
    }

    pub fn parse(raw: wire::PruneCatalogsRequest) -> Result<Self, ProtocolError> {
        if raw.encoded_len() > MAX_PRUNE_CATALOG_SET_BYTES {
            return Err(resource_exhausted(
                FieldPath::root("prune_catalogs_request"),
                "encoded reachable catalog snapshot exceeds 8 MiB",
            ));
        }
        if raw.reachable_catalogs.len() > MAX_REACHABLE_CATALOGS_PER_PRUNE {
            return Err(resource_exhausted(
                FieldPath::root("prune_catalogs_request").field("reachable_catalogs"),
                "reachable catalog snapshot exceeds 65536 entries",
            ));
        }

        let mut previous = None;
        for (index, handle) in raw.reachable_catalogs.iter().cloned().enumerate() {
            let handle = decode_catalog_handle(
                handle,
                FieldPath::root("prune_catalogs_request")
                    .field("reachable_catalogs")
                    .index(index),
            )?;
            if previous
                .as_ref()
                .is_some_and(|previous: &CatalogHandle| previous >= &handle)
            {
                return Err(invalid(
                    FieldPath::root("prune_catalogs_request")
                        .field("reachable_catalogs")
                        .index(index),
                    "reachable catalogs must be strictly sorted by catalog handle with no duplicate",
                ));
            }
            previous = Some(handle);
        }
        Ok(Self { raw })
    }

    pub const fn as_proto(&self) -> &wire::PruneCatalogsRequest {
        &self.raw
    }

    pub fn reachable_catalogs(&self) -> Result<Vec<CatalogHandle>, ProtocolError> {
        self.raw
            .reachable_catalogs
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, handle)| {
                decode_catalog_handle(
                    handle,
                    FieldPath::root("prune_catalogs_request")
                        .field("reachable_catalogs")
                        .index(index),
                )
            })
            .collect()
    }
}

impl PruneCatalogsResponse {
    pub fn accepted() -> Self {
        Self {
            raw: wire::PruneCatalogsResponse {
                outcome: Some(wire::prune_catalogs_response::Outcome::Accepted(
                    wire::PruneCatalogsAccepted {},
                )),
            },
        }
    }

    pub fn rejected(safe_detail: impl Into<String>) -> Result<Self, ProtocolError> {
        let safe_detail = safe_detail.into();
        validate_safe_text(
            &safe_detail,
            FieldPath::root("prune_catalogs_response")
                .field("rejected")
                .field("safe_detail"),
        )?;
        Ok(Self {
            raw: wire::PruneCatalogsResponse {
                outcome: Some(wire::prune_catalogs_response::Outcome::Rejected(
                    wire::PruneCatalogsRejected { safe_detail },
                )),
            },
        })
    }

    pub fn parse(raw: wire::PruneCatalogsResponse) -> Result<Self, ProtocolError> {
        use wire::prune_catalogs_response::Outcome;

        match raw.outcome.as_ref() {
            Some(Outcome::Accepted(_)) => Ok(Self { raw }),
            Some(Outcome::Rejected(rejected)) => {
                validate_safe_text(
                    &rejected.safe_detail,
                    FieldPath::root("prune_catalogs_response")
                        .field("rejected")
                        .field("safe_detail"),
                )?;
                Ok(Self { raw })
            }
            None => Err(missing(
                FieldPath::root("prune_catalogs_response").field("outcome"),
                "prune catalogs outcome is required and must be known",
            )),
        }
    }

    pub const fn as_proto(&self) -> &wire::PruneCatalogsResponse {
        &self.raw
    }

    pub fn outcome(&self) -> PruneCatalogsOutcome {
        match self.raw.outcome.as_ref() {
            Some(wire::prune_catalogs_response::Outcome::Accepted(_)) => {
                PruneCatalogsOutcome::Accepted
            }
            Some(wire::prune_catalogs_response::Outcome::Rejected(rejected)) => {
                PruneCatalogsOutcome::Rejected {
                    safe_detail: rejected.safe_detail.clone(),
                }
            }
            None => unreachable!("PruneCatalogsResponse::parse validates the required outcome"),
        }
    }
}

/// Encode a canonical handle set as a present message even if it is empty.
pub fn encode_catalog_handles(handles: &[CatalogHandle]) -> wire::CatalogHandles {
    wire::CatalogHandles {
        handles: handles.iter().map(encode_catalog_handle).collect(),
    }
}

/// Decode exact handles before the typed owner consumes a request.
pub fn decode_catalog_handles(
    raw: &wire::CatalogHandles,
    root: FieldPath,
) -> Result<Vec<CatalogHandle>, ProtocolError> {
    let mut handles = Vec::with_capacity(raw.handles.len());
    let root = root.field("handles");
    for (index, raw) in raw.handles.iter().enumerate() {
        let path = root.clone().index(index);
        let handle = decode_catalog_handle_ref(raw, path.clone())?;
        if handles.last().is_some_and(|previous| previous >= &handle) {
            return Err(invalid(
                path,
                "catalog handles must be strictly ordered and unique",
            ));
        }
        handles.push(handle);
    }
    Ok(handles)
}

/// Catalog binding of one participation after structural and canonical checks.
#[derive(Debug)]
pub enum ParticipationCatalogAssignment {
    Static(Vec<CatalogHandle>),
    DevMemory {
        required: Vec<CatalogHandle>,
        definitions: Vec<DevMemoryCatalogDefinition>,
    },
}

impl ParticipationCatalogAssignment {
    pub fn from_proto(
        raw: &wire::ParticipationCatalogAssignment,
        path: FieldPath,
    ) -> Result<Self, ProtocolError> {
        use wire::participation_catalog_assignment::Mode;

        match raw.mode.as_ref().ok_or_else(|| {
            missing(
                path.clone().field("mode"),
                "catalog assignment must declare a source mode",
            )
        })? {
            Mode::StaticHandles(handles) => Ok(Self::Static(decode_catalog_handles(
                handles,
                path.field("static_handles"),
            )?)),
            Mode::DevMemory(assigned) => {
                let path = path.field("dev_memory");
                let required_path = path.clone().field("required_handles");
                let required = assigned.required_handles.as_ref().ok_or_else(|| {
                    missing(
                        required_path.clone(),
                        "development catalog assignment requires its exact handle set",
                    )
                })?;
                let required = decode_catalog_handles(required, required_path)?;
                if assigned.definitions.len() != required.len() {
                    return Err(invalid(
                        path.field("definitions"),
                        "development definitions must match the assigned handle set",
                    ));
                }
                let definitions = assigned
                    .definitions
                    .iter()
                    .zip(&required)
                    .enumerate()
                    .map(|(index, (raw, expected))| {
                        decode_development_definition(
                            raw,
                            expected,
                            path.clone().field("definitions").index(index),
                        )
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Self::DevMemory {
                    required,
                    definitions,
                })
            }
        }
    }

    pub const fn mode(&self) -> CatalogManagementMode {
        match self {
            Self::Static(_) => CatalogManagementMode::Static,
            Self::DevMemory { .. } => CatalogManagementMode::DevMemory,
        }
    }

    pub fn into_proto(self) -> wire::ParticipationCatalogAssignment {
        use wire::participation_catalog_assignment::Mode;

        let mode = match self {
            Self::Static(handles) => Mode::StaticHandles(encode_catalog_handles(&handles)),
            Self::DevMemory {
                required,
                definitions,
            } => Mode::DevMemory(wire::DevelopmentCatalogAssignment {
                required_handles: Some(encode_catalog_handles(&required)),
                definitions: definitions
                    .iter()
                    .map(encode_development_definition)
                    .collect(),
            }),
        };
        wire::ParticipationCatalogAssignment { mode: Some(mode) }
    }
}

fn encode_development_definition(
    definition: &DevMemoryCatalogDefinition,
) -> wire::DevelopmentCatalogDefinition {
    let properties = definition.properties();
    wire::DevelopmentCatalogDefinition {
        handle: Some(encode_catalog_handle(properties.handle())),
        provider_id: properties.provider_id().as_str().to_owned(),
        config_format_version: properties.config_format_version(),
        execution_properties: properties
            .execution_properties()
            .iter()
            .map(|property| wire::CatalogProperty {
                key: property.key().to_owned(),
                value: property.value().to_owned(),
            })
            .collect(),
    }
}

fn decode_development_definition(
    raw: &wire::DevelopmentCatalogDefinition,
    expected: &CatalogHandle,
    path: FieldPath,
) -> Result<DevMemoryCatalogDefinition, ProtocolError> {
    let handle_path = path.clone().field("handle");
    let handle = raw.handle.as_ref().ok_or_else(|| {
        missing(
            handle_path.clone(),
            "development definition requires a handle",
        )
    })?;
    let handle = decode_catalog_handle_ref(handle, handle_path.clone())?;
    if &handle != expected {
        return Err(invalid(
            handle_path,
            "development definition has a different assigned catalog handle",
        ));
    }
    let provider = ConnectorProviderId::parse(&raw.provider_id)
        .map_err(|error| invalid(path.clone().field("provider_id"), error.to_string()))?;
    let mut properties = Vec::with_capacity(raw.execution_properties.len());
    for (index, raw) in raw.execution_properties.iter().enumerate() {
        let property_path = path.clone().field("execution_properties").index(index);
        let property = CatalogProperty::new(&raw.key, &raw.value)
            .map_err(|error| invalid(property_path.clone(), error.to_string()))?;
        if properties
            .last()
            .is_some_and(|previous: &CatalogProperty| previous.key() >= property.key())
        {
            return Err(invalid(
                property_path,
                "development catalog properties must be strictly ordered and unique",
            ));
        }
        properties.push(property);
    }
    let properties = CatalogProperties::new(
        handle,
        provider,
        raw.config_format_version,
        properties,
        Vec::new(),
    )
    .map_err(|error| invalid(path.clone(), error.to_string()))?;
    DevMemoryCatalogDefinition::try_new(expected, properties)
        .map_err(|error| invalid(path, error.to_string()))
}

pub fn encode_catalog_handle(handle: &CatalogHandle) -> wire::CatalogHandle {
    wire::CatalogHandle {
        catalog_name: handle.catalog_name().as_str().to_owned(),
        version: handle.version().as_bytes().to_vec(),
    }
}

pub fn decode_catalog_handle(
    raw: wire::CatalogHandle,
    root: FieldPath,
) -> Result<CatalogHandle, ProtocolError> {
    decode_catalog_handle_ref(&raw, root)
}

fn decode_catalog_handle_ref(
    raw: &wire::CatalogHandle,
    root: FieldPath,
) -> Result<CatalogHandle, ProtocolError> {
    let catalog_name = ConnectorInstanceId::try_from_canonical(&raw.catalog_name)
        .map_err(|error| invalid(root.clone().field("catalog_name"), error.to_string()))?;
    let version: [u8; CATALOG_VERSION_BYTES] = raw.version.as_slice().try_into().map_err(|_| {
        invalid(
            root.field("version"),
            "catalog version must contain exactly 32 bytes",
        )
    })?;
    Ok(CatalogHandle::new(
        catalog_name,
        CatalogVersion::from_bytes(version),
    ))
}

pub fn encode_catalog_properties(
    properties: CatalogProperties,
) -> Result<wire::CatalogProperties, ProtocolError> {
    Ok(wire::CatalogProperties {
        handle: Some(encode_catalog_handle(properties.handle())),
        provider_id: properties.provider_id().as_str().to_owned(),
        config_format_version: properties.config_format_version(),
        execution_properties: properties
            .execution_properties()
            .iter()
            .map(|property| wire::CatalogProperty {
                key: property.key().to_owned(),
                value: property.value().to_owned(),
            })
            .collect(),
        credential_bindings: properties
            .credential_bindings()
            .iter()
            .cloned()
            .map(encode_catalog_credential_binding)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

pub fn decode_catalog_properties(
    raw: wire::CatalogProperties,
    root: FieldPath,
) -> Result<CatalogProperties, ProtocolError> {
    let handle = raw
        .handle
        .ok_or_else(|| missing(root.clone().field("handle"), "catalog handle is required"))
        .and_then(|handle| decode_catalog_handle(handle, root.clone().field("handle")))?;
    let provider_id = ConnectorProviderId::parse(&raw.provider_id)
        .map_err(|error| invalid(root.clone().field("provider_id"), error.to_string()))?;
    let mut properties = Vec::with_capacity(raw.execution_properties.len());
    for (index, property) in raw.execution_properties.into_iter().enumerate() {
        let decoded = CatalogProperty::new(&property.key, &property.value).map_err(|error| {
            invalid(
                root.clone().field("execution_properties").index(index),
                error.to_string(),
            )
        })?;
        if properties
            .last()
            .is_some_and(|previous: &CatalogProperty| previous.key() >= decoded.key())
        {
            return Err(invalid(
                root.clone().field("execution_properties").index(index),
                "catalog properties must be strictly sorted by key with no duplicate key",
            ));
        }
        properties.push(decoded);
    }
    let mut bindings = Vec::with_capacity(raw.credential_bindings.len());
    for (index, binding) in raw.credential_bindings.into_iter().enumerate() {
        let path = root.clone().field("credential_bindings").index(index);
        let decoded = decode_catalog_credential_binding(binding, path.clone())?;
        if bindings.last().is_some_and(|previous| previous >= &decoded) {
            return Err(invalid(
                path,
                "catalog credential bindings must be strictly sorted with no duplicate purpose",
            ));
        }
        bindings.push(decoded);
    }
    CatalogProperties::new(
        handle,
        provider_id,
        raw.config_format_version,
        properties,
        bindings,
    )
    .map_err(|error| invalid(root, error.to_string()))
}

/// The two purposes an execution node may be given, and no others.
///
/// `CatalogControl` is absent on purpose and must stay absent: refusing it here
/// is what keeps "an execution node holds no catalog control identity" a
/// structural fact rather than a deployment convention (CAD-1 D1).
const BACKEND_ADMITTED_PURPOSES: [CatalogCredentialPurpose; 2] = [
    CatalogCredentialPurpose::ObjectStoreData,
    CatalogCredentialPurpose::DataCredentialVending,
];

const BACKEND_BINDING_REJECTION: &str = "backend CatalogSet credential bindings must use object-store-data or \
     data-credential-vending with backend consumer role";

fn encode_catalog_credential_binding(
    binding: CatalogCredentialBinding,
) -> Result<wire::CatalogCredentialBinding, ProtocolError> {
    if !BACKEND_ADMITTED_PURPOSES.contains(&binding.purpose())
        || binding.consumer_role() != CredentialConsumerRole::Worker
    {
        return Err(invalid(
            FieldPath::root("catalog_properties").field("credential_bindings"),
            BACKEND_BINDING_REJECTION,
        ));
    }
    let purpose = match binding.purpose() {
        CatalogCredentialPurpose::ObjectStoreData => {
            wire::CatalogCredentialPurpose::ObjectStoreData
        }
        CatalogCredentialPurpose::DataCredentialVending => {
            wire::CatalogCredentialPurpose::DataCredentialVending
        }
        other => {
            return Err(invalid(
                FieldPath::root("catalog_properties").field("credential_bindings"),
                format!("{other:?} never reaches an execution node"),
            ));
        }
    };
    let mode = match binding.mode() {
        CatalogCredentialMode::Static(reference) => {
            wire::catalog_credential_binding::Mode::StaticCredential(
                wire::StaticCredentialReference {
                    name: reference.name().to_owned(),
                    generation: reference.generation().to_owned(),
                },
            )
        }
        CatalogCredentialMode::Vended => {
            wire::catalog_credential_binding::Mode::VendedCredential(wire::VendedCredential {})
        }
        CatalogCredentialMode::NodeLocal(reference) => {
            wire::catalog_credential_binding::Mode::NodeLocalCredential(
                wire::NodeLocalCredentialReference {
                    name: reference.name().to_owned(),
                    generation: reference.generation().to_owned(),
                },
            )
        }
    };
    Ok(wire::CatalogCredentialBinding {
        purpose: purpose as i32,
        consumer_role: wire::CredentialConsumerRole::Worker as i32,
        mode: Some(mode),
    })
}

fn decode_catalog_credential_binding(
    raw: wire::CatalogCredentialBinding,
    root: FieldPath,
) -> Result<CatalogCredentialBinding, ProtocolError> {
    let purpose = match wire::CatalogCredentialPurpose::try_from(raw.purpose) {
        Ok(wire::CatalogCredentialPurpose::ObjectStoreData) => {
            CatalogCredentialPurpose::ObjectStoreData
        }
        Ok(wire::CatalogCredentialPurpose::DataCredentialVending) => {
            CatalogCredentialPurpose::DataCredentialVending
        }
        _ => return Err(invalid(root.clone(), BACKEND_BINDING_REJECTION)),
    };
    if wire::CredentialConsumerRole::try_from(raw.consumer_role)
        != Ok(wire::CredentialConsumerRole::Worker)
    {
        return Err(invalid(root.clone(), BACKEND_BINDING_REJECTION));
    }
    let mode = match raw
        .mode
        .ok_or_else(|| missing(root.clone().field("mode"), "credential mode is required"))?
    {
        wire::catalog_credential_binding::Mode::StaticCredential(reference) => {
            CatalogCredentialMode::Static(
                StaticCredentialReference::try_new(&reference.name, &reference.generation)
                    .map_err(|error| {
                        invalid(root.clone().field("static_credential"), error.to_string())
                    })?,
            )
        }
        wire::catalog_credential_binding::Mode::VendedCredential(_) => {
            CatalogCredentialMode::Vended
        }
        wire::catalog_credential_binding::Mode::NodeLocalCredential(reference) => {
            CatalogCredentialMode::NodeLocal(
                NodeLocalCredentialReference::try_new(&reference.name, &reference.generation)
                    .map_err(|error| {
                        invalid(
                            root.clone().field("node_local_credential"),
                            error.to_string(),
                        )
                    })?,
            )
        }
    };
    CatalogCredentialBinding::try_new(purpose, CredentialConsumerRole::Worker, mode)
        .map_err(|error| invalid(root, error.to_string()))
}

fn invalid(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidValue, detail)
}

fn missing(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::MissingField, detail)
}

fn resource_exhausted(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::Capacity, detail)
}

fn validate_safe_text(value: &str, root: FieldPath) -> Result<(), ProtocolError> {
    if value.trim().is_empty() || value.len() > 512 {
        return Err(invalid(
            root,
            "safe diagnostic text must be nonempty and at most 512 bytes",
        ));
    }
    if value.contains('\n') || value.contains('\r') {
        return Err(invalid(root, "safe diagnostic text must be a single line"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_local_data_reference_round_trips_without_material() {
        let reference = NodeLocalCredentialReference::try_new("worker-source", "blue").unwrap();
        let binding = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::NodeLocal(reference.clone()),
        )
        .unwrap();
        let encoded = encode_catalog_credential_binding(binding.clone()).unwrap();
        let Some(wire::catalog_credential_binding::Mode::NodeLocalCredential(wire_reference)) =
            &encoded.mode
        else {
            panic!("node-local source must retain its own wire mode");
        };
        assert_eq!(wire_reference.name, reference.name());
        assert_eq!(wire_reference.generation, reference.generation());
        assert_eq!(
            decode_catalog_credential_binding(encoded, FieldPath::root("binding")).unwrap(),
            binding
        );
    }

    #[test]
    fn node_local_wire_does_not_grant_catalog_or_vending_access() {
        let reference = NodeLocalCredentialReference::try_new("source", "blue").unwrap();
        let metadata = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreMetadata,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::NodeLocal(reference),
        )
        .unwrap();
        assert!(encode_catalog_credential_binding(metadata).is_err());
        let raw = wire::CatalogCredentialBinding {
            purpose: wire::CatalogCredentialPurpose::DataCredentialVending as i32,
            consumer_role: wire::CredentialConsumerRole::Worker as i32,
            mode: Some(wire::catalog_credential_binding::Mode::NodeLocalCredential(
                wire::NodeLocalCredentialReference {
                    name: "source".into(),
                    generation: "blue".into(),
                },
            )),
        };
        assert!(decode_catalog_credential_binding(raw, FieldPath::root("binding")).is_err());
        let malformed = wire::CatalogCredentialBinding {
            purpose: wire::CatalogCredentialPurpose::ObjectStoreData as i32,
            consumer_role: wire::CredentialConsumerRole::Worker as i32,
            mode: Some(wire::catalog_credential_binding::Mode::NodeLocalCredential(
                wire::NodeLocalCredentialReference {
                    name: "source".into(),
                    generation: String::new(),
                },
            )),
        };
        assert!(decode_catalog_credential_binding(malformed, FieldPath::root("binding")).is_err());
    }

    fn properties(name: &str, version: u8) -> CatalogProperties {
        CatalogProperties::new(
            CatalogHandle::new(
                ConnectorInstanceId::try_from_canonical(name).unwrap(),
                CatalogVersion::from_bytes([version; CATALOG_VERSION_BYTES]),
            ),
            ConnectorProviderId::parse("iceberg").unwrap(),
            1,
            vec![CatalogProperty::new("warehouse", "s3://warehouse").unwrap()],
            vec![
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker,
                    CatalogCredentialMode::Static(
                        StaticCredentialReference::try_new("object_store", "v1").unwrap(),
                    ),
                )
                .unwrap(),
            ],
        )
        .unwrap()
    }

    fn binding(
        purpose: CatalogCredentialPurpose,
        role: CredentialConsumerRole,
    ) -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            purpose,
            role,
            CatalogCredentialMode::Static(
                StaticCredentialReference::try_new("executor", "v1").unwrap(),
            ),
        )
        .unwrap()
    }

    #[test]
    fn the_vending_purpose_round_trips_to_an_execution_node() {
        // CAD-1 D1: the execution node's own catalog identity has to reach it,
        // and it is the only new thing that may.
        let encoded = encode_catalog_credential_binding(binding(
            CatalogCredentialPurpose::DataCredentialVending,
            CredentialConsumerRole::Worker,
        ))
        .expect("vending binding is admitted");
        assert_eq!(
            encoded.purpose,
            wire::CatalogCredentialPurpose::DataCredentialVending as i32
        );
        let decoded = decode_catalog_credential_binding(encoded, FieldPath::root("binding"))
            .expect("vending binding decodes");
        assert_eq!(
            decoded.purpose(),
            CatalogCredentialPurpose::DataCredentialVending
        );
    }

    #[test]
    fn catalog_control_still_cannot_reach_an_execution_node() {
        // This refusal is the whole reason CAD-1 D1 introduced a separate
        // purpose instead of widening CatalogControl. If it ever softens, the
        // claim that an execution node holds no control identity stops being a
        // structural fact and becomes a deployment convention.
        let rejected = encode_catalog_credential_binding(binding(
            CatalogCredentialPurpose::CatalogControl,
            CredentialConsumerRole::Coordinator,
        ));
        assert!(rejected.is_err());

        let smuggled = wire::CatalogCredentialBinding {
            purpose: wire::CatalogCredentialPurpose::CatalogControl as i32,
            consumer_role: wire::CredentialConsumerRole::Worker as i32,
            mode: Some(wire::catalog_credential_binding::Mode::StaticCredential(
                wire::StaticCredentialReference {
                    name: "executor".to_string(),
                    generation: "v1".to_string(),
                },
            )),
        };
        assert!(decode_catalog_credential_binding(smuggled, FieldPath::root("binding")).is_err());
    }

    #[test]
    fn catalog_handle_preserves_the_complete_canonical_name() {
        let name = format!("café catalog-{}.schema", "東".repeat(64));
        let handle = CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical(&name).unwrap(),
            CatalogVersion::from_bytes([7; CATALOG_VERSION_BYTES]),
        );
        let encoded = encode_catalog_handle(&handle);
        assert_eq!(encoded.catalog_name, name);
        assert_eq!(
            decode_catalog_handle(encoded, FieldPath::root("handle")).unwrap(),
            handle,
        );
        for invalid_name in ["", "Café"] {
            let mut raw = encode_catalog_handle(&handle);
            raw.catalog_name = invalid_name.into();
            assert!(decode_catalog_handle(raw, FieldPath::root("handle")).is_err());
        }
    }

    #[test]
    fn catalog_set_round_trips_exact_sorted_values() {
        let set = CatalogSet::new([properties("alpha", 1), properties("beta", 2)]).unwrap();
        let decoded = CatalogSet::parse(set.as_proto().clone())
            .unwrap()
            .catalogs()
            .unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[1].handle().catalog_name().as_str(), "beta");
    }

    #[test]
    fn catalog_set_rejects_noncanonical_versions_and_order() {
        let mut raw = CatalogSet::new([properties("alpha", 1)])
            .unwrap()
            .as_proto()
            .clone();
        raw.catalogs[0].handle.as_mut().unwrap().version.clear();
        assert!(CatalogSet::parse(raw).is_err());

        let raw = wire::CatalogSet {
            catalogs: vec![
                encode_catalog_properties(properties("beta", 2)).unwrap(),
                encode_catalog_properties(properties("alpha", 1)).unwrap(),
            ],
        };
        assert!(CatalogSet::parse(raw).is_err());
    }

    #[test]
    fn coordinator_credentials_cannot_enter_the_backend_catalog_wire() {
        for (purpose, name) in [
            (CatalogCredentialPurpose::CatalogControl, "control"),
            (CatalogCredentialPurpose::ObjectStoreMetadata, "metadata"),
        ] {
            let coordinator = CatalogProperties::new(
                CatalogHandle::new(
                    ConnectorInstanceId::try_from_canonical(name).unwrap(),
                    CatalogVersion::from_bytes([1; CATALOG_VERSION_BYTES]),
                ),
                ConnectorProviderId::parse("iceberg").unwrap(),
                1,
                vec![],
                vec![
                    CatalogCredentialBinding::try_new(
                        purpose,
                        CredentialConsumerRole::Coordinator,
                        CatalogCredentialMode::Static(
                            StaticCredentialReference::try_new(name, "v1").unwrap(),
                        ),
                    )
                    .unwrap(),
                ],
            )
            .unwrap();

            let error = CatalogSet::new([coordinator])
                .expect_err("coordinator-only credential must fail closed");
            assert!(error.detail().contains("object-store-data"), "{error}");
        }
    }

    #[test]
    fn backend_catalog_wire_rejects_non_data_or_non_backend_bindings() {
        let valid = CatalogSet::new([properties("alpha", 1)])
            .unwrap()
            .as_proto()
            .clone();
        for (purpose, consumer_role) in [
            (
                wire::CatalogCredentialPurpose::CatalogControl as i32,
                wire::CredentialConsumerRole::Coordinator as i32,
            ),
            (
                wire::CatalogCredentialPurpose::ObjectStoreData as i32,
                wire::CredentialConsumerRole::Coordinator as i32,
            ),
            (2, wire::CredentialConsumerRole::Coordinator as i32),
        ] {
            let mut raw = valid.clone();
            let binding = &mut raw.catalogs[0].credential_bindings[0];
            binding.purpose = purpose;
            binding.consumer_role = consumer_role;

            let error = CatalogSet::parse(raw).expect_err("invalid BE binding must fail closed");
            assert!(error.detail().contains("object-store-data"), "{error}");
        }
    }

    #[test]
    fn prune_catalogs_request_round_trips_a_complete_sorted_snapshot() {
        let request = PruneCatalogsRequest::new([
            properties("alpha", 1).handle().clone(),
            properties("beta", 2).handle().clone(),
        ])
        .unwrap();

        let decoded = PruneCatalogsRequest::parse(request.as_proto().clone())
            .unwrap()
            .reachable_catalogs()
            .unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].catalog_name().as_str(), "alpha");
        assert_eq!(decoded[1].catalog_name().as_str(), "beta");
    }

    #[test]
    fn prune_catalogs_request_rejects_duplicate_and_malformed_handles() {
        let duplicate = wire::PruneCatalogsRequest {
            reachable_catalogs: vec![
                encode_catalog_handle(properties("alpha", 1).handle()),
                encode_catalog_handle(properties("alpha", 1).handle()),
            ],
        };
        let duplicate_error = PruneCatalogsRequest::parse(duplicate)
            .expect_err("duplicate catalog handles must be rejected");
        assert!(duplicate_error.detail().contains("strictly sorted"));

        let malformed = wire::PruneCatalogsRequest {
            reachable_catalogs: vec![wire::CatalogHandle {
                catalog_name: "alpha".into(),
                version: vec![1],
            }],
        };
        let malformed_error = PruneCatalogsRequest::parse(malformed)
            .expect_err("catalog handles require exactly 32 version bytes");
        assert!(malformed_error.detail().contains("exactly 32 bytes"));
    }

    #[test]
    fn prune_catalogs_response_is_closed_and_safe() {
        assert_eq!(
            PruneCatalogsResponse::parse(PruneCatalogsResponse::accepted().as_proto().clone())
                .unwrap()
                .outcome(),
            PruneCatalogsOutcome::Accepted
        );
        assert_eq!(
            PruneCatalogsResponse::rejected("manager is shutting down")
                .unwrap()
                .outcome(),
            PruneCatalogsOutcome::Rejected {
                safe_detail: "manager is shutting down".into(),
            }
        );

        let unsafe_detail = wire::PruneCatalogsResponse {
            outcome: Some(wire::prune_catalogs_response::Outcome::Rejected(
                wire::PruneCatalogsRejected {
                    safe_detail: "line one\nline two".into(),
                },
            )),
        };
        assert!(PruneCatalogsResponse::parse(unsafe_detail).is_err());

        // Prost discards unknown oneof tags. The validated carrier must still
        // reject that decoded result instead of interpreting it as accepted.
        let unknown_oneof = wire::PruneCatalogsResponse::decode([0x1a, 0x00].as_slice()).unwrap();
        let unknown_error = PruneCatalogsResponse::parse(unknown_oneof)
            .expect_err("an unknown outcome must fail closed");
        assert!(unknown_error.detail().contains("must be known"));
    }
}
