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

//! The single session-property vocabulary and its immutable declarations.
//!
//! Raw input, admitted overrides, declaration defaults and effective settings
//! have distinct meanings. Only the original session owner may project an
//! admitted override into its settings; constructing metadata never does so.

use super::{SessionSettingError, SessionSqlState};
use crate::session_error::QueryServiceError;
use novarocks_config_value::{DurationValue, parse_data_size, parse_duration};
use novarocks_connector_types::ConnectorName;
use novarocks_query_admission::PlanningTimeLimit;
use novarocks_resource_group_types::{PriorityOrigin, QueryPriority};
use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

mod catalog;
const TIME_ZONE_ID: &str = "time_zone_id";
const QUERY_PRIORITY: &str = "query_priority";

mod baseline;
mod constant;
mod declarations;
mod inputs;
mod sql_entry;
mod trino_484;
pub use baseline::SessionPropertyBaseline;
pub use catalog::{
    CatalogPropertyDeclarationFactory, CatalogPropertyIdentity, CatalogPropertyMetadata,
    EmptyCatalogPropertyDeclarationFactory, SessionCatalogPropertyAdmission,
    SessionCatalogPropertyPort, admit_catalog_properties,
};
pub use constant::SqlPropertyDeclaration;
pub use inputs::{SessionPropertyInputs, SessionPropertyMetadata, VisibleSessionProperty};
pub use sql_entry::{ResolvedSqlSessionProperty, sql_session_property_error_at};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionPropertyType {
    Boolean,
    Integer,
    Bigint,
    Double,
    Varchar,
    ArrayVarchar,
}
impl SessionPropertyType {
    pub const fn sql_name(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Bigint => "bigint",
            Self::Double => "double",
            Self::Varchar => "varchar",
            Self::ArrayVarchar => "array(varchar)",
        }
    }
    pub fn data_type(self) -> arrow::datatypes::DataType {
        use arrow::datatypes::DataType;
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Integer => DataType::Int32,
            Self::Bigint => DataType::Int64,
            Self::Double => DataType::Float64,
            Self::Varchar => DataType::Utf8,
            Self::ArrayVarchar => DataType::List(Arc::new(
                arrow::datatypes::Field::new_list_field(DataType::Utf8, true),
            )),
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum SessionPropertyValue {
    Boolean(bool),
    Integer(i32),
    Bigint(i64),
    Double(f64),
    Varchar(String),
    ArrayVarchar(Vec<Option<String>>),
}
impl SessionPropertyValue {
    pub const fn value_type(&self) -> SessionPropertyType {
        match self {
            Self::Boolean(_) => SessionPropertyType::Boolean,
            Self::Integer(_) => SessionPropertyType::Integer,
            Self::Bigint(_) => SessionPropertyType::Bigint,
            Self::Double(_) => SessionPropertyType::Double,
            Self::Varchar(_) => SessionPropertyType::Varchar,
            Self::ArrayVarchar(_) => SessionPropertyType::ArrayVarchar,
        }
    }
    pub fn render(&self) -> Result<String, SessionPropertyError> {
        Ok(match self {
            Self::Boolean(v) => v.to_string(),
            Self::Integer(v) => v.to_string(),
            Self::Bigint(v) => v.to_string(),
            Self::Double(v) => novarocks_result_render::render_session_double(*v)
                .map_err(SessionPropertyError::Render)?,
            Self::Varchar(v) => v.clone(),
            Self::ArrayVarchar(v) => {
                serde_json::to_string(v).map_err(|_| SessionPropertyError::ProjectionInvariant)?
            }
        })
    }
}

/// Property-input errors are separate from original catalog/resource failures.
#[derive(Debug)]
pub enum SessionPropertyError {
    UnknownProperty { name: String },
    InvalidValue { name: String, detail: String },
    NullValue { name: String },
    UnsupportedValue { name: String, detail: String },
    CatalogNotFound { catalog: String },
    DuplicateProperty { name: String },
    DuplicateConnector { connector: String },
    InvalidDeclaration { detail: &'static str },
    CatalogIdentityMismatch,
    Source(QueryServiceError),
    Render(novarocks_result_render::RenderError),
    SettingProjection(SessionSettingError),
    ProjectionInvariant,
    Constant(novarocks_constant_types::ConstantError),
}
impl fmt::Display for SessionPropertyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownProperty { name } => write!(f, "Session property '{name}' does not exist"),
            Self::InvalidValue { name, detail } => {
                write!(f, "Session property '{name}' is invalid: {detail}")
            }
            Self::NullValue { name } => {
                write!(f, "Session property '{name}' value must not be null")
            }
            Self::UnsupportedValue { name, detail } => {
                write!(f, "Session property '{name}' is unsupported: {detail}")
            }
            Self::CatalogNotFound { catalog } => write!(f, "Catalog '{catalog}' not found"),
            Self::DuplicateProperty { name } => write!(f, "Duplicate session property '{name}'"),
            Self::DuplicateConnector { connector } => {
                write!(f, "Duplicate session property connector '{connector}'")
            }
            Self::InvalidDeclaration { detail } => f.write_str(detail),
            Self::CatalogIdentityMismatch => {
                f.write_str("Session property declaration belongs to another catalog instance")
            }
            Self::Source(source) => fmt::Display::fmt(source, f),
            Self::Render(source) => fmt::Display::fmt(source, f),
            Self::SettingProjection(source) => fmt::Display::fmt(source, f),
            Self::Constant(source) => fmt::Display::fmt(source, f),
            Self::ProjectionInvariant => {
                f.write_str("Validated session property projection disagrees with its declaration")
            }
        }
    }
}
impl std::error::Error for SessionPropertyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Source(v) => Some(v),
            Self::Render(v) => Some(v),
            Self::SettingProjection(v) => Some(v),
            Self::Constant(v) => Some(v),
            _ => None,
        }
    }
}

type Validator =
    dyn Fn(&SessionPropertyValue, PropertyDomainValue) -> Result<(), String> + Send + Sync;
type SupportCheck = dyn Fn(&SessionPropertyValue) -> Result<(), &'static str> + Send + Sync;
type Projector = fn(
    &mut SessionSqlState,
    &SessionPropertyValue,
    PropertyDomainValue,
) -> Result<(), SessionPropertyError>;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SessionPropertyDefaultVisibility {
    #[default]
    Public,
    Private,
    ExecutionNode,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SessionPropertyDefaultSource {
    #[default]
    Product,
    Deployment(&'static str),
    ExecutionNode(&'static str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionPropertySupport {
    Applied,
    AcceptedWithoutExecutionEffect,
    Restricted,
    Unsupported,
}

#[derive(Clone, Copy, Default)]
enum PropertyDecoder {
    #[default]
    Sql,
    Duration,
    DurationText,
    DataSize,
    SchemaNames,
}

#[derive(Clone, Copy, Debug)]
enum PropertyDomainValue {
    Sql,
    Duration {
        parsed: DurationValue,
        rounded: Duration,
    },
    DataSize(i64),
}

impl PropertyDecoder {
    fn decode(self, value: &SessionPropertyValue) -> Result<PropertyDomainValue, &'static str> {
        match (self, value) {
            (Self::Sql, _) => Ok(PropertyDomainValue::Sql),
            (Self::Duration, SessionPropertyValue::Varchar(text)) => {
                let (parsed, millis) = parse_duration(text)
                    .and_then(|parsed| Ok((parsed, parsed.round_millis()?)))
                    .map_err(|_| "Expected an Airlift duration representable in milliseconds")?;
                Ok(PropertyDomainValue::Duration {
                    parsed,
                    rounded: Duration::from_millis(millis),
                })
            }
            (Self::DurationText, SessionPropertyValue::Varchar(text)) => {
                parse_duration(text).map_err(|_| "Expected an Airlift duration")?;
                Ok(PropertyDomainValue::Sql)
            }
            (Self::DataSize, SessionPropertyValue::Varchar(text)) => {
                let bytes =
                    parse_data_size(text).map_err(|_| "Expected an absolute Airlift data size")?;
                Ok(PropertyDomainValue::DataSize(bytes as i64))
            }
            (Self::SchemaNames, SessionPropertyValue::ArrayVarchar(values)) => {
                if values
                    .iter()
                    .any(|value| value.as_ref().is_none_or(String::is_empty))
                {
                    return Err("Schema names must be non-null and non-empty");
                }
                Ok(PropertyDomainValue::Sql)
            }
            _ => Err("Property decoder disagrees with its SQL declaration"),
        }
    }

    fn normalize(self, value: &mut SessionPropertyValue) {
        if let (Self::SchemaNames, SessionPropertyValue::ArrayVarchar(names)) = (self, value) {
            let mut seen = std::collections::BTreeSet::new();
            names.retain_mut(|name| {
                let Some(name) = name else { return false };
                *name = name.to_lowercase();
                seen.insert(name.clone())
            });
        }
    }
}

/// Metadata is immutable after composition. Catalog factories may capture the
/// original instance configuration in the validator, but acquire no I/O right.
pub struct PropertyDeclaration {
    name: String,
    value_type: SessionPropertyType,
    default: Option<SessionPropertyValue>,
    description: String,
    hidden: bool,
    validate: Arc<Validator>,
    project: Option<Projector>,
    decoder: PropertyDecoder,
    support: SessionPropertySupport,
    check_support: Option<Arc<SupportCheck>>,
    default_visibility: SessionPropertyDefaultVisibility,
    default_source: SessionPropertyDefaultSource,
}
impl fmt::Debug for PropertyDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PropertyDeclaration")
            .field("name", &self.name)
            .field("value_type", &self.value_type)
            .field("hidden", &self.hidden)
            .finish_non_exhaustive()
    }
}
impl PropertyDeclaration {
    /// Array of nonempty, case-insensitive schema names, as decoded by both
    /// Hive and Iceberg partition filter policies.
    pub fn catalog_schema_names(
        name: &'static str,
        names: &[String],
        description: &'static str,
    ) -> Result<Self, SessionPropertyError> {
        let mut declaration = Self::catalog(
            name,
            SessionPropertyType::ArrayVarchar,
            Some(SessionPropertyValue::ArrayVarchar(
                names.iter().cloned().map(Some).collect(),
            )),
            description,
            false,
            |_| Ok(()),
        )?;
        declaration.decoder = PropertyDecoder::SchemaNames;
        declaration.check_declaration()?;
        Ok(declaration)
    }
    pub fn catalog(
        name: impl Into<String>,
        value_type: SessionPropertyType,
        default: Option<SessionPropertyValue>,
        description: impl Into<String>,
        hidden: bool,
        validate: impl Fn(&SessionPropertyValue) -> Result<(), String> + Send + Sync + 'static,
    ) -> Result<Self, SessionPropertyError> {
        let declaration = Self {
            name: name.into(),
            value_type,
            default,
            description: description.into(),
            hidden,
            validate: Arc::new(move |value, _| validate(value)),
            project: None,
            decoder: PropertyDecoder::Sql,
            support: SessionPropertySupport::Applied,
            check_support: None,
            default_visibility: SessionPropertyDefaultVisibility::Public,
            default_source: SessionPropertyDefaultSource::Product,
        };
        declaration.check_declaration()?;
        Ok(declaration)
    }
    fn check_declaration(&self) -> Result<(), SessionPropertyError> {
        if self.name.is_empty()
            || self.name.contains('.')
            || self.name.bytes().any(|c| c.is_ascii_uppercase())
        {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Session property declaration names must be nonempty, lowercase and unqualified",
            });
        }
        if let Some(value) = &self.default {
            self.check_value(value)?;
        }
        Ok(())
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub const fn value_type(&self) -> SessionPropertyType {
        self.value_type
    }
    pub fn default_value(&self) -> Option<&SessionPropertyValue> {
        if self.default_visibility == SessionPropertyDefaultVisibility::Public {
            self.default.as_ref()
        } else {
            None
        }
    }
    pub fn with_default_visibility(mut self, visibility: SessionPropertyDefaultVisibility) -> Self {
        self.default_visibility = visibility;
        if visibility == SessionPropertyDefaultVisibility::ExecutionNode {
            self.description
                .push_str("; default determined by the execution node");
        }
        self
    }
    pub fn with_default_source(mut self, source: SessionPropertyDefaultSource) -> Self {
        self.default_source = source;
        self
    }
    pub const fn default_source(&self) -> SessionPropertyDefaultSource {
        self.default_source
    }
    pub const fn support(&self) -> SessionPropertySupport {
        self.support
    }
    pub fn description(&self) -> &str {
        &self.description
    }
    pub const fn hidden(&self) -> bool {
        self.hidden
    }
    fn check_value(
        &self,
        value: &SessionPropertyValue,
    ) -> Result<PropertyDomainValue, SessionPropertyError> {
        if value.value_type() != self.value_type {
            return Err(SessionPropertyError::InvalidValue {
                name: self.name.clone(),
                detail: format!("Expected {}", self.value_type.sql_name()),
            });
        }
        let invalid = |detail: String| SessionPropertyError::InvalidValue {
            name: self.name.clone(),
            detail,
        };
        let decoded = self
            .decoder
            .decode(value)
            .map_err(|detail| invalid(detail.into()))?;
        (self.validate)(value, decoded).map_err(invalid)?;
        Ok(decoded)
    }
    fn validate_value(
        &self,
        value: &SessionPropertyValue,
    ) -> Result<PropertyDomainValue, SessionPropertyError> {
        let decoded = self.check_value(value)?;
        if let Some(check_support) = &self.check_support {
            check_support(value).map_err(|detail| SessionPropertyError::UnsupportedValue {
                name: self.name.clone(),
                detail: detail.into(),
            })?;
        }
        Ok(decoded)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionPropertyOrigin {
    Sql,
    Header,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionPropertyScope {
    System,
    Catalog {
        catalog: String,
        identity: Option<CatalogPropertyIdentity>,
    },
}
impl SessionPropertyScope {
    fn qualified_name(&self, name: &str) -> String {
        match self {
            Self::System => name.to_owned(),
            Self::Catalog { catalog, .. } => format!("{catalog}.{name}"),
        }
    }
}
#[derive(Clone, Debug)]
pub struct ValidatedSessionProperty {
    declaration: Arc<PropertyDeclaration>,
    value: SessionPropertyValue,
    raw: String,
    scope: SessionPropertyScope,
    constant_source: Option<novarocks_constant_types::ConstantValue>,
    decoded: PropertyDomainValue,
}
impl ValidatedSessionProperty {
    pub async fn check_access(
        &self,
        access: &novarocks_access_control::StatementAccess,
    ) -> novarocks_access_control::AccessResult {
        use novarocks_access_control::{CatalogAction, SystemAction};
        match self.scope() {
            SessionPropertyScope::System => {
                access
                    .check_system(SystemAction::SetSystemSessionProperty(self.name().into()))
                    .await
            }
            SessionPropertyScope::Catalog { catalog, .. } => {
                access
                    .check_catalog(
                        catalog,
                        CatalogAction::SetCatalogSessionProperty(self.name().into()),
                    )
                    .await
            }
        }
    }

    pub fn name(&self) -> &str {
        self.declaration.name()
    }
    pub fn qualified_name(&self) -> String {
        self.scope.qualified_name(self.name())
    }
    pub fn value(&self) -> &SessionPropertyValue {
        &self.value
    }
    pub fn raw_value(&self) -> &str {
        &self.raw
    }
    pub fn render(&self) -> String {
        self.raw.clone()
    }
    pub const fn scope(&self) -> &SessionPropertyScope {
        &self.scope
    }
    pub fn constant_source(&self) -> Option<&novarocks_constant_types::ConstantValue> {
        self.constant_source.as_ref()
    }
    pub fn declaration(&self) -> &PropertyDeclaration {
        &self.declaration
    }
    /// This projects only an already admitted override. The session owner also
    /// retains the original input; settings cannot reconstruct that input.
    pub fn project_into(&self, state: &mut SessionSqlState) -> Result<(), SessionPropertyError> {
        match &self.scope {
            SessionPropertyScope::System => match self.declaration.project {
                Some(project) => project(state, &self.value, self.decoded),
                None => Ok(()),
            },
            SessionPropertyScope::Catalog { .. } => Ok(()),
        }
    }
}

// Design: ADR-0222 (docs/adr/ADR-0222-session-property-declarations-and-required-constant-evaluation.md)
pub struct SessionPropertyRegistry {
    pub(crate) credential_names: BTreeMap<
        novarocks_connector_types::CatalogHandle,
        novarocks_connector_types::CredentialNames,
    >,
    forced_time_zone: Option<novarocks_scalar_types::TimeZoneKey>,
    system: BTreeMap<String, Arc<PropertyDeclaration>>,
    catalog_sources: BTreeMap<String, CatalogPropertySources>,
    baseline: Option<Arc<SessionPropertyBaseline>>,
}

struct CatalogPropertySources {
    connector: Arc<dyn CatalogPropertyDeclarationFactory>,
    application: BTreeMap<String, Arc<PropertyDeclaration>>,
}
impl SessionPropertyRegistry {
    /// Only key names live in the static declaration registry.
    pub fn with_credential_names(
        mut self,
        names: BTreeMap<
            novarocks_connector_types::CatalogHandle,
            novarocks_connector_types::CredentialNames,
        >,
    ) -> Self {
        self.credential_names = names;
        self
    }

    pub fn new() -> Result<Self, SessionPropertyError> {
        Self::with_catalog_factories(Vec::new())
    }
    pub fn with_catalog_factories(
        factories: Vec<Arc<dyn CatalogPropertyDeclarationFactory>>,
    ) -> Result<Self, SessionPropertyError> {
        Self::with_configured_baseline(factories, SessionPropertyBaseline::trino_defaults()?)
    }
    pub fn with_configured_baseline(
        factories: Vec<Arc<dyn CatalogPropertyDeclarationFactory>>,
        baseline: SessionPropertyBaseline,
    ) -> Result<Self, SessionPropertyError> {
        let mut registry = Self::compose(declarations::system_declarations(&baseline)?, factories)?;
        registry.baseline = Some(Arc::new(baseline));
        Ok(registry)
    }
    pub fn with_forced_time_zone(
        mut self,
        zone: Option<novarocks_scalar_types::TimeZoneKey>,
    ) -> Self {
        self.forced_time_zone = zone;
        self
    }
    pub fn new_session_sql_state(&self) -> SessionSqlState {
        let mut state = SessionSqlState::with_property_baseline(self.baseline.clone());
        state.forced_time_zone = self.forced_time_zone;
        state
    }
    fn compose(
        system: Vec<PropertyDeclaration>,
        factories: Vec<Arc<dyn CatalogPropertyDeclarationFactory>>,
    ) -> Result<Self, SessionPropertyError> {
        let system = compose_declarations(system)?;
        let mut catalog_sources = BTreeMap::new();
        for factory in factories {
            let connector = factory.connector_name().as_str().to_owned();
            let sources = CatalogPropertySources {
                connector: factory,
                application: BTreeMap::new(),
            };
            if catalog_sources.insert(connector.clone(), sources).is_some() {
                return Err(SessionPropertyError::DuplicateConnector { connector });
            }
        }
        Ok(Self {
            system,
            credential_names: BTreeMap::new(),
            catalog_sources,
            baseline: None,
            forced_time_zone: None,
        })
    }

    /// Add declarations from applications for already registered connectors.
    /// Connectors still supply the declarations for each admitted catalog
    /// instance. Their names are checked against these declarations at binding.
    pub fn with_catalog_application_declarations(
        mut self,
        declarations: impl IntoIterator<Item = (ConnectorName, PropertyDeclaration)>,
    ) -> Result<Self, SessionPropertyError> {
        for (connector, declaration) in declarations {
            let sources = self.catalog_sources.get_mut(connector.as_str()).ok_or(
                SessionPropertyError::InvalidDeclaration {
                    detail: "Catalog application declarations require a connector declaration factory",
                },
            )?;
            if declaration.project.is_some() {
                return Err(SessionPropertyError::ProjectionInvariant);
            }
            declaration.check_declaration()?;
            insert_declaration(&mut sources.application, Arc::new(declaration))?;
        }
        Ok(self)
    }
    pub fn system_declarations(&self) -> impl Iterator<Item = &PropertyDeclaration> {
        self.system.values().map(Arc::as_ref)
    }
    pub fn lookup_system(
        &self,
        name: &str,
        origin: SessionPropertyOrigin,
    ) -> Result<Arc<PropertyDeclaration>, SessionPropertyError> {
        let name = match origin {
            SessionPropertyOrigin::Sql => name.to_ascii_lowercase(),
            SessionPropertyOrigin::Header => name.to_owned(),
        };
        self.system
            .get(&name)
            .cloned()
            .ok_or(SessionPropertyError::UnknownProperty { name })
    }
    pub fn prepare_sql(
        &self,
        name: &str,
        mut value: SessionPropertyValue,
    ) -> Result<ValidatedSessionProperty, SessionPropertyError> {
        let declaration = self.lookup_system(name, SessionPropertyOrigin::Sql)?;
        let decoded = declaration.validate_value(&value)?;
        let raw = value.render()?;
        declaration.decoder.normalize(&mut value);
        Ok(ValidatedSessionProperty {
            declaration,
            value,
            raw,
            scope: SessionPropertyScope::System,
            constant_source: None,
            decoded,
        })
    }
    pub fn prepare_system_header(
        &self,
        name: &str,
        raw: &str,
    ) -> Result<ValidatedSessionProperty, SessionPropertyError> {
        let declaration = self.lookup_system(name, SessionPropertyOrigin::Header)?;
        let (value, decoded) = decode_header(&declaration, raw)?;
        Ok(ValidatedSessionProperty {
            declaration,
            value,
            raw: raw.to_owned(),
            scope: SessionPropertyScope::System,
            constant_source: None,
            decoded,
        })
    }
    /// Header framing and last-wins were already applied by the protocol owner.
    /// Both passes stage inputs; no partial result escapes on failure.
    pub fn prepare_header_inputs(
        &self,
        raw: &[(String, String)],
        catalogs: &dyn SessionCatalogPropertyPort,
    ) -> Result<SessionPropertyInputs, SessionPropertyError> {
        let mut inputs = SessionPropertyInputs::default();
        for (name, value) in raw.iter().filter(|(name, _)| !name.contains('.')) {
            inputs.insert(self.prepare_system_header(name, value)?);
        }
        let mut bound_catalogs: BTreeMap<&str, Arc<CatalogPropertyMetadata>> = BTreeMap::new();
        for (name, value) in raw.iter().filter(|(name, _)| name.contains('.')) {
            let (catalog, property) = name
                .rsplit_once('.')
                .ok_or(SessionPropertyError::ProjectionInvariant)?;
            let metadata = match bound_catalogs.get(catalog) {
                Some(metadata) => metadata.clone(),
                None => {
                    let metadata = admit_catalog_properties(catalogs, catalog)?;
                    bound_catalogs.insert(catalog, metadata.clone());
                    metadata
                }
            };
            inputs.insert(metadata.prepare_header(catalog, property, value)?);
        }
        Ok(inputs)
    }
}
fn compose_declarations(
    values: Vec<PropertyDeclaration>,
) -> Result<BTreeMap<String, Arc<PropertyDeclaration>>, SessionPropertyError> {
    let mut map = BTreeMap::new();
    for value in values {
        value.check_declaration()?;
        insert_declaration(&mut map, Arc::new(value))?;
    }
    Ok(map)
}
fn insert_declaration(
    declarations: &mut BTreeMap<String, Arc<PropertyDeclaration>>,
    declaration: Arc<PropertyDeclaration>,
) -> Result<(), SessionPropertyError> {
    let name = declaration.name.clone();
    if declarations.insert(name.clone(), declaration).is_some() {
        return Err(SessionPropertyError::DuplicateProperty { name });
    }
    Ok(())
}
fn decode_header(
    declaration: &PropertyDeclaration,
    raw: &str,
) -> Result<(SessionPropertyValue, PropertyDomainValue), SessionPropertyError> {
    use SessionPropertyValue as V;
    let invalid = || SessionPropertyError::InvalidValue {
        name: declaration.name.clone(),
        detail: format!("Expected {}", declaration.value_type.sql_name()),
    };
    let mut value = match declaration.value_type {
        SessionPropertyType::Boolean if raw.eq_ignore_ascii_case("true") => V::Boolean(true),
        SessionPropertyType::Boolean if raw.eq_ignore_ascii_case("false") => V::Boolean(false),
        SessionPropertyType::Boolean => return Err(invalid()),
        SessionPropertyType::Integer => V::Integer(raw.parse().map_err(|_| invalid())?),
        SessionPropertyType::Bigint => V::Bigint(raw.parse().map_err(|_| invalid())?),
        SessionPropertyType::Double => {
            let number = match raw {
                "NaN" => f64::NAN,
                "Infinity" | "+Infinity" => f64::INFINITY,
                "-Infinity" => f64::NEG_INFINITY,
                _ => {
                    let unsigned = raw.strip_prefix(['+', '-']).unwrap_or(raw);
                    if !matches!(unsigned.as_bytes().first(), Some(b'0'..=b'9' | b'.')) {
                        return Err(invalid());
                    }
                    raw.parse::<f64>().map_err(|_| invalid())?
                }
            };
            V::Double(number)
        }
        SessionPropertyType::Varchar => V::Varchar(raw.to_owned()),
        SessionPropertyType::ArrayVarchar => {
            V::ArrayVarchar(serde_json::from_str(raw).map_err(|_| invalid())?)
        }
    };
    let decoded = declaration.validate_value(&value)?;
    declaration.decoder.normalize(&mut value);
    Ok((value, decoded))
}

#[cfg(test)]
mod tests;
