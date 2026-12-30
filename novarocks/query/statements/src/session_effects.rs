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

//! Typed changes prepared by the statement that actually changed its session.
use std::sync::Arc;

use crate::sql::session::registry::{ResolvedSqlSessionProperty, ValidatedSessionProperty};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SetCatalogSchema {
    /// The catalog written by qualified USE. A schema-only USE keeps the
    /// current catalog and does not issue a catalog response header.
    pub catalog: Option<String>,
    pub schema: String,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PreparedStatementEffect {
    Added { name: String, sql: Arc<str> },
    Removed { name: String },
}

/// The client applies this change to subsequent submissions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AuthorizationChange {
    Set(String),
    Reset,
}

#[derive(Clone, Debug, Default)]
pub struct SessionEffects {
    pub(crate) catalog_schema: Option<SetCatalogSchema>,
    pub(crate) properties: Vec<ValidatedSessionProperty>,
    pub(crate) reset_properties: Vec<ResolvedSqlSessionProperty>,
    prepared_statements: Vec<PreparedStatementEffect>,
    authorization: Option<AuthorizationChange>,
}
impl SessionEffects {
    pub async fn check_access(
        &self,
        access: &novarocks_access_control::StatementAccess,
    ) -> novarocks_access_control::AccessResult {
        for property in &self.properties {
            property.check_access(access).await?;
        }
        Ok(())
    }

    pub fn catalog_schema(&self) -> Option<&SetCatalogSchema> {
        self.catalog_schema.as_ref()
    }
    pub fn set_properties(&self) -> impl Iterator<Item = (String, String)> + '_ {
        self.properties
            .iter()
            .map(|property| (property.qualified_name(), property.render()))
    }
    pub fn reset_properties(&self) -> impl Iterator<Item = String> + '_ {
        self.reset_properties
            .iter()
            .map(ResolvedSqlSessionProperty::qualified_name)
    }
    pub fn is_empty(&self) -> bool {
        self.catalog_schema.is_none()
            && self.properties.is_empty()
            && self.reset_properties.is_empty()
            && self.prepared_statements.is_empty()
            && self.authorization.is_none()
    }
    pub fn set_catalog_schema(catalog: Option<String>, schema: String) -> Self {
        Self {
            catalog_schema: Some(SetCatalogSchema { catalog, schema }),
            ..Self::default()
        }
    }
    pub fn property(value: ValidatedSessionProperty) -> Self {
        Self {
            properties: vec![value],
            ..Self::default()
        }
    }
    pub fn reset_property(property: ResolvedSqlSessionProperty) -> Self {
        Self {
            reset_properties: vec![property],
            ..Self::default()
        }
    }
    pub fn prepare(name: String, sql: Arc<str>) -> Self {
        Self {
            prepared_statements: vec![PreparedStatementEffect::Added { name, sql }],
            ..Self::default()
        }
    }

    pub fn deallocate_prepare(name: String) -> Self {
        Self {
            prepared_statements: vec![PreparedStatementEffect::Removed { name }],
            ..Self::default()
        }
    }

    pub fn prepared_statements(&self) -> impl Iterator<Item = &PreparedStatementEffect> {
        self.prepared_statements.iter()
    }

    pub fn authorization(change: AuthorizationChange) -> Self {
        Self {
            authorization: Some(change),
            ..Self::default()
        }
    }

    pub fn authorization_change(&self) -> Option<&AuthorizationChange> {
        self.authorization.as_ref()
    }

    pub fn append(&mut self, mut effects: Self) {
        if effects.authorization.is_some() {
            self.authorization = effects.authorization;
        }
        self.prepared_statements
            .append(&mut effects.prepared_statements);
        if let Some(mut names) = effects.catalog_schema.take() {
            if names.catalog.is_none() {
                names.catalog = self
                    .catalog_schema
                    .take()
                    .and_then(|current| current.catalog);
            }
            self.catalog_schema = Some(names);
        }
        self.properties.append(&mut effects.properties);
        for property in effects.reset_properties {
            if !self.reset_properties.iter().any(|existing| {
                existing.name() == property.name() && existing.scope() == property.scope()
            }) {
                self.reset_properties.push(property);
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::session::{
        SessionSqlState,
        registry::{SessionPropertyRegistry, SessionPropertyValue},
    };
    #[test]
    fn use_changes_names_without_property_or_clear_effects() {
        let effects = SessionEffects::set_catalog_schema(Some("lake".into()), "analytics".into());
        assert!(effects.reset_properties().next().is_none());
        assert_eq!(effects.set_properties().count(), 0);
        let mut state = SessionSqlState::default();
        state.apply_effects(&effects).unwrap();
        assert_eq!(state.current_catalog(), Some("lake"));
        assert_eq!(state.current_database(), "analytics");
    }

    #[test]
    fn schema_only_use_keeps_the_explicit_local_catalog() {
        use novarocks_catalog_types::naming::DEFAULT_CATALOG;

        let mut state = SessionSqlState::default();
        assert_eq!(state.explicit_catalog(), None);
        let mut effects =
            SessionEffects::set_catalog_schema(Some(DEFAULT_CATALOG.into()), "default".into());
        effects.append(SessionEffects::set_catalog_schema(None, "analytics".into()));
        state.apply_effects(&effects).unwrap();
        assert_eq!(state.explicit_catalog(), Some(DEFAULT_CATALOG));
        assert_eq!(state.current_catalog(), None);
        assert_eq!(state.current_database(), "analytics");

        let schema_only = SessionEffects::set_catalog_schema(None, "sales".into());
        state.apply_effects(&schema_only).unwrap();
        assert_eq!(state.explicit_catalog(), Some(DEFAULT_CATALOG));
        assert_eq!(state.current_database(), "sales");
    }
    #[test]
    fn effects_keep_written_order_and_publish_admitted_inputs() {
        let registry = SessionPropertyRegistry::new().unwrap();
        let mut effects = SessionEffects::property(
            registry
                .prepare_sql("task_concurrency", SessionPropertyValue::Integer(2))
                .unwrap(),
        );
        effects.append(SessionEffects::property(
            registry
                .prepare_sql(
                    "query_max_run_time",
                    SessionPropertyValue::Varchar("7s".into()),
                )
                .unwrap(),
        ));
        effects.append(SessionEffects::property(
            registry
                .prepare_sql(
                    "query_max_run_time",
                    SessionPropertyValue::Varchar("11s".into()),
                )
                .unwrap(),
        ));
        assert_eq!(
            effects.set_properties().collect::<Vec<_>>(),
            [
                ("task_concurrency".into(), "2".into()),
                ("query_max_run_time".into(), "7s".into()),
                ("query_max_run_time".into(), "11s".into())
            ]
        );
        let mut state = SessionSqlState::default();
        state.apply_effects(&effects).unwrap();
        assert_eq!(
            state.render_session_property("task_concurrency").as_deref(),
            Some("2")
        );
        assert_eq!(state.execution_settings().task_concurrency(), Some(2));
        assert_eq!(
            state.execution_settings().query_max_run_time(),
            Some(std::time::Duration::from_secs(11))
        );
    }
}
