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

//! Inputs and their derived overrides share one session owner.
use super::*;
use novarocks_connector_types::LocalConnectorBindingKey;

#[derive(Clone, Debug, Default)]
pub struct SessionPropertyInputs {
    pub(crate) origin:
        Option<Arc<novarocks_connector_api::connector::read_stack::ConnectorSession>>,
    system: BTreeMap<String, ValidatedSessionProperty>,
    catalogs: BTreeMap<String, BTreeMap<String, ValidatedSessionProperty>>,
    // Set only on the local state returned by a successful WITH SESSION batch.
    pub(super) statement_priority: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct SessionPropertyMetadata {
    pub name: String,
    pub value: Option<String>,
    pub default: Option<String>,
    pub value_type: SessionPropertyType,
    pub description: String,
}
/// Borrowed metadata from the declarations and overrides frozen for this read.
#[derive(Clone, Copy, Debug)]
pub struct VisibleSessionProperty<'a> {
    pub catalog: Option<&'a str>,
    pub name: &'a str,
    pub override_value: Option<&'a str>,
    pub default_value: Option<&'a SessionPropertyValue>,
    pub value_type: SessionPropertyType,
    pub description: &'a str,
}

impl SessionPropertyInputs {
    pub async fn check_access(
        &self,
        access: &novarocks_access_control::StatementAccess,
    ) -> novarocks_access_control::AccessResult {
        for value in self
            .system
            .values()
            .chain(self.catalogs.values().flat_map(|values| values.values()))
        {
            value.check_access(access).await?;
        }
        Ok(())
    }

    /// Only the assignments validated in this WITH SESSION phase require
    /// decisions. Already checked header properties are inherited unchanged.
    pub async fn check_query_properties<'a>(
        &self,
        access: &novarocks_access_control::StatementAccess,
        properties: impl Iterator<Item = &'a novarocks_sql_parser::ast::SessionProperty>,
    ) -> Result<(), QueryServiceError> {
        for property in properties {
            let parts = super::sql_entry::sql_parts(&property.name);
            let value = match parts.as_slice() {
                [name] => self.system.get(name),
                [catalog, name] => self
                    .catalogs
                    .get(catalog)
                    .and_then(|values| values.get(name)),
                _ => None,
            }
            .ok_or_else(|| {
                QueryServiceError::new(
                    crate::session_error::QueryServiceErrorKind::Internal,
                    "Validated session assignment was not staged",
                )
            })?;
            value.check_access(access).await?;
        }
        Ok(())
    }

    /// This mutates only the owner's prepared inputs. The application commits
    /// the whole staged state once, after CPU exit and cancellation checks.
    pub fn insert(&mut self, mut value: ValidatedSessionProperty) {
        // The decoded override is session-owned. The original prepared
        // effects retain their CV through the receiving consumer; copying
        // this override must not pin a past statement's result window.
        drop(value.constant_source.take());
        match &value.scope {
            SessionPropertyScope::System => {
                if value.name() == QUERY_PRIORITY {
                    self.statement_priority = false;
                }
                self.system.insert(value.name().to_owned(), value);
            }
            SessionPropertyScope::Catalog { catalog, .. } => {
                self.catalogs
                    .entry(catalog.clone())
                    .or_default()
                    .insert(value.name().to_owned(), value);
            }
        }
    }
    // Return whether an effective system projection must be rebuilt.
    pub(in crate::sql::session) fn remove_sql_override(
        &mut self,
        property: &ResolvedSqlSessionProperty,
    ) -> bool {
        match property.scope() {
            SessionPropertyScope::System => self.system.remove(property.name()).is_some(),
            SessionPropertyScope::Catalog { catalog, .. } => {
                // RESET clears the protocol key. A retired generation's stale
                // spelling is cleared too, though it could never be read by
                // the replacement binding.
                if let Some(values) = self.catalogs.get_mut(catalog) {
                    values.remove(property.name());
                    if values.is_empty() {
                        self.catalogs.remove(catalog);
                    }
                }
                false
            }
        }
    }

    pub fn raw_system_value(&self, name: &str) -> Option<&str> {
        self.system
            .get(name)
            .map(ValidatedSessionProperty::raw_value)
    }
    pub fn raw_catalog_value(&self, catalog: &str, property: &str) -> Option<&str> {
        self.catalogs
            .get(catalog)?
            .get(property)
            .map(ValidatedSessionProperty::raw_value)
    }
    /// Resolve the display policy from the same frozen session input used by
    /// the statement, including commands that do not consume QueryOptions.
    pub fn explain_detail(&self) -> Result<super::super::ExplainDetail, SessionPropertyError> {
        use super::super::ExplainDetail;
        match self.read_override("novarocks_explain_detail") {
            None => Ok(ExplainDetail::default()),
            Some(SessionPropertyValue::Varchar(value)) => ExplainDetail::from_sql_value(value)
                .ok_or(SessionPropertyError::ProjectionInvariant),
            Some(_) => Err(SessionPropertyError::ProjectionInvariant),
        }
    }

    pub fn read_override(&self, name: &str) -> Option<&SessionPropertyValue> {
        self.system.get(name).map(ValidatedSessionProperty::value)
    }

    /// An explicit assignment retains its origin even if the value is unchanged.
    pub fn query_priority(&self) -> Result<QueryPriority, SessionPropertyError> {
        match self.read_override(QUERY_PRIORITY) {
            None => Ok(QueryPriority::DEFAULT),
            Some(SessionPropertyValue::Integer(value)) => Ok(QueryPriority {
                value: *value,
                origin: if self.statement_priority {
                    PriorityOrigin::Statement
                } else {
                    PriorityOrigin::Session
                },
            }),
            Some(_) => Err(SessionPropertyError::ProjectionInvariant),
        }
    }

    pub fn read_catalog_override(
        &self,
        metadata: &CatalogPropertyMetadata,
        property: &str,
    ) -> Option<&SessionPropertyValue> {
        let value = self.catalogs.get(metadata.catalog())?.get(property)?;
        match &value.scope {
            SessionPropertyScope::Catalog { identity, .. }
                if identity.as_ref() == metadata.identity() =>
            {
                Some(value.value())
            }
            _ => None,
        }
    }
    /// Borrow an admitted override using the key of an already selected
    /// Connector binding. A same-name replacement cannot inherit the value.
    pub fn read_catalog_override_for_binding(
        &self,
        binding: &LocalConnectorBindingKey,
        property: &str,
    ) -> Option<&SessionPropertyValue> {
        let value = self.catalogs.get(binding.catalog_name())?.get(property)?;
        match &value.scope {
            SessionPropertyScope::Catalog {
                identity: Some(identity),
                ..
            } if &identity.binding_key == binding => Some(value.value()),
            _ => None,
        }
    }

    /// Project only overrides admitted for this FE control runtime.
    pub fn connector_catalog_overrides(
        &self,
        catalog: &str,
        runtime: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorCatalogSession {
        self.project_connector_overrides(catalog, |identity| identity.control_runtime_id == runtime)
    }

    pub fn connector_catalog_overrides_for_binding(
        &self,
        binding: &LocalConnectorBindingKey,
        runtime: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorCatalogSession {
        self.project_connector_overrides(binding.catalog_name(), |identity| {
            &identity.binding_key == binding && identity.control_runtime_id == runtime
        })
    }

    fn project_connector_overrides(
        &self,
        catalog: &str,
        matches: impl Fn(&CatalogPropertyIdentity) -> bool,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorCatalogSession {
        use novarocks_connector_api::connector::read_stack::SessionPropertyValue as ConnectorValue;
        self.catalogs
            .get(catalog)
            .into_iter()
            .flat_map(|values| values.values())
            .filter_map(|property| {
                let SessionPropertyScope::Catalog {
                    identity: Some(identity),
                    ..
                } = &property.scope
                else {
                    return None;
                };
                if !matches(identity) {
                    return None;
                }
                if property.declaration().support() != SessionPropertySupport::Applied {
                    return None;
                }
                let value = match property.value() {
                    SessionPropertyValue::Boolean(value) => ConnectorValue::Boolean(*value),
                    SessionPropertyValue::Integer(value) => ConnectorValue::Integer(*value),
                    SessionPropertyValue::Bigint(value) => ConnectorValue::BigInt(*value),
                    SessionPropertyValue::Double(value) => ConnectorValue::Double(*value),
                    SessionPropertyValue::Varchar(value) => {
                        ConnectorValue::Varchar(Arc::from(value.as_str()))
                    }
                    SessionPropertyValue::ArrayVarchar(_) => return None,
                };
                Some((Arc::from(property.name()), value))
            })
            .collect()
    }

    pub fn system_overrides(&self) -> impl Iterator<Item = &ValidatedSessionProperty> {
        self.system.values()
    }
    pub fn project_into(&self, state: &mut SessionSqlState) -> Result<(), SessionPropertyError> {
        for value in self.system.values() {
            value.project_into(state)?;
        }
        Ok(())
    }
    pub fn raw_values(&self) -> BTreeMap<String, String> {
        self.system
            .values()
            .chain(self.catalogs.values().flat_map(|values| values.values()))
            .map(|value| (value.qualified_name(), value.raw.clone()))
            .collect()
    }
}
impl SessionPropertyRegistry {
    pub fn visible_properties<'a>(
        &'a self,
        inputs: &'a SessionPropertyInputs,
        catalogs: &'a [Arc<CatalogPropertyMetadata>],
    ) -> impl Iterator<Item = VisibleSessionProperty<'a>> + 'a {
        self.system_declarations()
            .filter(|declaration| !declaration.hidden())
            .map(move |declaration| VisibleSessionProperty {
                catalog: None,
                name: declaration.name(),
                override_value: inputs.raw_system_value(declaration.name()),
                default_value: declaration.default_value(),
                value_type: declaration.value_type(),
                description: declaration.description(),
            })
            .chain(catalogs.iter().flat_map(move |metadata| {
                metadata
                    .declarations()
                    .filter(|declaration| !declaration.hidden())
                    .map(move |declaration| VisibleSessionProperty {
                        catalog: Some(metadata.catalog()),
                        name: declaration.name(),
                        override_value: inputs
                            .read_catalog_override(metadata, declaration.name())
                            .and_then(|_| {
                                inputs.raw_catalog_value(metadata.catalog(), declaration.name())
                            }),
                        default_value: declaration.default_value(),
                        value_type: declaration.value_type(),
                        description: declaration.description(),
                    })
            }))
    }

    pub fn visible_metadata(
        &self,
        inputs: &SessionPropertyInputs,
        catalogs: &[Arc<CatalogPropertyMetadata>],
    ) -> Result<Vec<SessionPropertyMetadata>, SessionPropertyError> {
        let mut values = self
            .visible_properties(inputs, catalogs)
            .map(|property| {
                let default = property
                    .default_value
                    .map(SessionPropertyValue::render)
                    .transpose()?;
                Ok(SessionPropertyMetadata {
                    name: match property.catalog {
                        Some(catalog) => format!("{catalog}.{}", property.name),
                        None => property.name.to_owned(),
                    },
                    value: property
                        .override_value
                        .map(str::to_owned)
                        .or_else(|| default.clone()),
                    default,
                    value_type: property.value_type,
                    description: property.description.to_owned(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        values.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(values)
    }
}
