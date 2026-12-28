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

//! Validated view creations and replacements.
//!
//! Design: ADR-0176 (docs/adr/ADR-0176-iceberg-rest-request-vocabulary-and-supported-server-floor.md)
//!
//! The semantic checks a server repeats at commit time — dialect retention
//! and the version-history property — run here, before anything is
//! sent: a request refused by the server after send is an unknown
//! outcome, while a local refusal is certain. Both types can only be built by
//! validation, so an owner can receive nothing else. The REST protocol layer
//! only encodes them.
//!
//! A replacement always adds a version carrying the complete target
//! definition and a fresh operation identity, and selects it as the version
//! the commit added. It never names an existing version by number: a server
//! reuses version IDs after history expiry, so a number loaded earlier may
//! denote another definition by send time. The operation identity keeps
//! the server from folding the new version into an equivalent existing one,
//! which would leave nothing for `-1` to select.

use std::collections::{BTreeSet, HashMap};

use novarocks_connector_api::connector::{ConnectorMutationFailure, ConnectorMutationFailureKind};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId};
use novarocks_connector_types::{ConnectorPropertyChange, ConnectorStorageTableIdentifier};
use uuid::Uuid;

use crate::iceberg::spec::Schema;
use crate::iceberg::{NamespaceIdent, TableIdent};
use crate::rest_protocol::mutation::{
    CommitViewRequest, ExistingViewJson, SqlRepresentationWire, ViewRepresentationWire,
    ViewStorageTableWire, ViewUpdateWire, ViewVersionWire,
};
use crate::rest_protocol::view_metadata::{
    StorageTableIdentifier, ViewMetadata, ViewRepresentation,
};

/// The only dialect NovaRocks writes.
pub(crate) const VIEW_DIALECT_TRINO: &str = "trino";
pub(crate) const RUN_AS_OWNER: &str = "trino.run-as-owner";
/// The summary key that prevents Iceberg from folding a distinct write into
/// a retained equivalent version. MV availability ignores this key.
pub(crate) const OPERATION_ID_SUMMARY_KEY: &str = "novarocks.operation-id";
const REPLACE_DROP_DIALECT_ALLOWED: &str = "replace.drop-dialect.allowed";
const VERSION_HISTORY_NUM_ENTRIES: &str = "version.history.num-entries";
const INITIAL_VIEW_VERSION_ID: i32 = 1;

/// The definition a NovaRocks view version states.
#[derive(Clone, Debug)]
pub(crate) struct ViewDefinition {
    pub(crate) schema: Schema,
    pub(crate) sql: String,
    pub(crate) summary: HashMap<String, String>,
    pub(crate) default_catalog: Option<String>,
    pub(crate) default_namespace: NamespaceIdent,
    pub(crate) timestamp_ms: i64,
}

impl ViewDefinition {
    fn version(
        self,
        version_id: i32,
        schema_id: i32,
        storage_table: Option<StorageTableIdentifier>,
    ) -> ViewVersionWire {
        ViewVersionWire {
            version_id,
            schema_id,
            timestamp_ms: self.timestamp_ms,
            summary: self.summary,
            representations: vec![ViewRepresentationWire::Sql(SqlRepresentationWire {
                sql: self.sql,
                dialect: VIEW_DIALECT_TRINO.to_string(),
            })],
            default_catalog: self.default_catalog,
            default_namespace: self.default_namespace,
            storage_table: storage_table.map(ViewStorageTableWire::New),
        }
    }
}

/// A view creation whose properties satisfy the server's constraints.
#[derive(Clone, Debug)]
pub(crate) struct ViewCreate {
    name: String,
    schema: Schema,
    version: ViewVersionWire,
    properties: HashMap<String, String>,
}

impl ViewCreate {
    pub(crate) fn validate(
        name: String,
        definition: ViewDefinition,
        properties: HashMap<String, String>,
        storage_table: Option<StorageTableIdentifier>,
    ) -> Result<Self, String> {
        validate_history_entries(&properties)?;
        let schema = definition.schema.clone();
        let version =
            definition.version(INITIAL_VIEW_VERSION_ID, schema.schema_id(), storage_table);
        Ok(Self {
            name,
            schema,
            version,
            properties,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn is_materialized(&self) -> bool {
        self.version.storage_table.is_some()
    }

    pub(crate) fn into_parts(self) -> (String, Schema, ViewVersionWire, HashMap<String, String>) {
        (self.name, self.schema, self.version, self.properties)
    }
}

/// The schema a replacement's new version uses.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ViewSchema {
    /// A schema the view already holds; it is referenced by ID because the
    /// reference server adds nothing for it, so `-1` would select nothing.
    Existing(i32),
    /// A schema added by the same commit and selected by `-1`.
    New(Box<Schema>),
}

/// A replacement checked against the loaded view metadata.
#[derive(Clone, Debug)]
pub(crate) struct ValidatedViewReplace {
    ident: TableIdent,
    uuid: Uuid,
    schema: ViewSchema,
    version: ViewVersionWire,
    properties: HashMap<String, String>,
    removals: Vec<String>,
    reuse_current_version: bool,
}

impl ValidatedViewReplace {
    /// Validate replacing `current` with `definition`, setting `properties`.
    pub(crate) fn validate(
        ident: TableIdent,
        current: &ViewMetadata,
        definition: ViewDefinition,
        properties: HashMap<String, String>,
        operation_id: ConnectorMutationOperationId,
    ) -> Result<Self, ConnectorMutationFailure> {
        if let Some(storage_table) = current.current_version().storage_table() {
            return Err(materialized_view_already_exists(storage_table));
        }
        Self::prepare(ident, current, definition, properties, None)
            .map(|replacement| replacement.with_write_marker(operation_id))
    }

    pub(crate) fn validate_materialized(
        ident: TableIdent,
        current: &ViewMetadata,
        definition: ViewDefinition,
        properties: HashMap<String, String>,
        storage_table: StorageTableIdentifier,
    ) -> Result<Self, ConnectorMutationFailure> {
        if current.current_version().storage_table() != Some(&storage_table) {
            return Err(invalid_replacement(
                "Iceberg materialized view replacement must keep its current local storage table"
                    .to_owned(),
            ));
        }
        Self::prepare(ident, current, definition, properties, Some(storage_table))
    }

    fn prepare(
        ident: TableIdent,
        current: &ViewMetadata,
        definition: ViewDefinition,
        properties: HashMap<String, String>,
        storage_table: Option<StorageTableIdentifier>,
    ) -> Result<Self, ConnectorMutationFailure> {
        let materialized = storage_table.is_some();
        let mut merged = current.properties().clone();
        merged.extend(properties.clone());
        let removals = if materialized {
            ["comment", "trino.materialized-view.grace-period"]
                .into_iter()
                .filter(|key| !properties.contains_key(*key) && merged.remove(*key).is_some())
                .map(str::to_owned)
                .collect()
        } else if !properties.contains_key(RUN_AS_OWNER) {
            // Another writer can set an owner after our read without changing
            // the UUID. Every INVOKER replacement must remove it atomically.
            merged.remove(RUN_AS_OWNER);
            vec![RUN_AS_OWNER.to_owned()]
        } else {
            Vec::new()
        };
        validate_history_entries(&merged).map_err(invalid_replacement)?;
        let dialect_policy = if materialized {
            current.properties()
        } else {
            &merged
        };
        if !dialect_policy
            .get(REPLACE_DROP_DIALECT_ALLOWED)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            let current_dialects = current
                .current_version()
                .representations()
                .iter()
                .filter_map(ViewRepresentation::as_sql)
                .map(|sql| sql.dialect.to_ascii_lowercase())
                .collect::<BTreeSet<_>>();
            let new_dialects = BTreeSet::from([VIEW_DIALECT_TRINO.to_string()]);
            let dropped = current_dialects
                .difference(&new_dialects)
                .cloned()
                .collect::<Vec<_>>();
            if !dropped.is_empty() {
                let current_dialects = current_dialects.into_iter().collect::<Vec<_>>();
                let new_dialects = new_dialects.into_iter().collect::<Vec<_>>();
                return Err(invalid_replacement(format!(
                    "Iceberg view {ident} replacement would drop SQL dialects {dropped:?}: \
                     the current version has {current_dialects:?} and the new version has \
                     {new_dialects:?}; set {REPLACE_DROP_DIALECT_ALLOWED}=true to allow it"
                )));
            }
        }

        let observed = current.current_version();
        let reuse_current_version = materialized
            && !observed.storage_catalog_present()
            && same_schema(current.current_schema(), &definition.schema)
            && observed.default_catalog() == definition.default_catalog.as_ref()
            && observed.default_namespace() == &definition.default_namespace
            && matches!(observed.representations(), [ViewRepresentation::Sql(sql)]
                if sql.dialect.eq_ignore_ascii_case(VIEW_DIALECT_TRINO) && sql.sql == definition.sql);
        let (schema, schema_id) = replacement_schema(current, &definition.schema)?;
        let version_id = if reuse_current_version {
            observed.version_id()
        } else {
            next_version_id(current, &ident)?
        };
        Ok(Self {
            ident,
            uuid: current.uuid(),
            schema,
            version: definition.version(version_id, schema_id, storage_table),
            properties,
            removals,
            reuse_current_version,
        })
    }

    pub(crate) fn ident(&self) -> &TableIdent {
        &self.ident
    }

    pub(crate) fn uuid(&self) -> Uuid {
        self.uuid
    }

    pub(crate) fn schema(&self) -> &ViewSchema {
        &self.schema
    }

    pub(crate) fn version(&self) -> &ViewVersionWire {
        &self.version
    }

    pub(crate) fn properties(&self) -> &HashMap<String, String> {
        &self.properties
    }

    pub(crate) fn removals(&self) -> &[String] {
        &self.removals
    }

    pub(crate) fn reuse_current_version(&self) -> bool {
        self.reuse_current_version
    }

    pub(crate) fn with_write_marker(mut self, operation: ConnectorMutationOperationId) -> Self {
        set_write_marker(&mut self.version.summary, operation);
        self
    }
}

fn set_write_marker(
    summary: &mut HashMap<String, String>,
    operation: ConnectorMutationOperationId,
) {
    summary.insert(
        OPERATION_ID_SUMMARY_KEY.to_string(),
        Uuid::from_bytes(operation.to_bytes()).to_string(),
    );
}

pub(crate) fn owned_storage_table(
    storage: &ConnectorStorageTableIdentifier,
) -> Result<StorageTableIdentifier, ConnectorMutationFailure> {
    if storage.catalog.is_some()
        || storage.namespace.is_empty()
        || storage.namespace.iter().any(|part| part.is_empty())
        || storage.name.is_empty()
    {
        return Err(invalid_replacement(
            "Iceberg materialized view requires a local storage table identifier".to_owned(),
        ));
    }
    Ok(StorageTableIdentifier {
        namespace: storage.namespace.iter().map(ToString::to_string).collect(),
        name: storage.name.to_string(),
        catalog: None,
    })
}

fn next_version_id(
    current: &ViewMetadata,
    ident: &TableIdent,
) -> Result<i32, ConnectorMutationFailure> {
    current
        .versions()
        .map(|version| version.version_id())
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| {
            invalid_replacement(format!("Iceberg view {ident} version ID space exhausted"))
        })
}

fn replacement_schema(
    current: &ViewMetadata,
    schema: &Schema,
) -> Result<(ViewSchema, i32), ConnectorMutationFailure> {
    if let Some(id) = existing_schema_id(current, schema) {
        return Ok((ViewSchema::Existing(id), id));
    }
    let id = current
        .schemas_iter()
        .map(Schema::schema_id)
        .max()
        .unwrap_or(-1)
        .checked_add(1)
        .ok_or_else(|| invalid_replacement("Iceberg view schema ID space exhausted".to_owned()))?;
    let schema = schema
        .clone()
        .into_builder()
        .with_schema_id(id)
        .build()
        .map_err(|error| {
            invalid_replacement(format!("build replaced Iceberg view schema: {error}"))
        })?;
    Ok((ViewSchema::New(Box::new(schema)), -1))
}

pub(crate) fn property_patch(
    current: &ViewMetadata,
    changes: &[ConnectorPropertyChange],
) -> Result<Vec<ViewUpdateWire>, ConnectorMutationFailure> {
    let mut merged = current.properties().clone();
    let mut updates = HashMap::new();
    let mut removals = Vec::new();
    let mut seen = BTreeSet::new();
    for change in changes {
        let key = match change {
            ConnectorPropertyChange::Set { key, .. }
            | ConnectorPropertyChange::Unset { key, .. } => key.as_ref(),
        };
        if !seen.insert(key) {
            return Err(invalid_replacement(
                "duplicate Iceberg view property change".to_owned(),
            ));
        }
        match change {
            ConnectorPropertyChange::Set { value, .. } => {
                if merged.get(key).map(String::as_str) != Some(value.as_ref()) {
                    merged.insert(key.to_owned(), value.to_string());
                    updates.insert(key.to_owned(), value.to_string());
                }
            }
            ConnectorPropertyChange::Unset { if_exists, .. } => {
                if merged.remove(key).is_some() {
                    removals.push(key.to_owned());
                } else if !if_exists {
                    return Err(invalid_replacement(format!(
                        "Iceberg view property {key} is absent"
                    )));
                }
            }
        }
    }
    validate_history_entries(&merged).map_err(invalid_replacement)?;
    Ok(property_updates(updates, removals))
}

pub(crate) fn property_updates(
    updates: HashMap<String, String>,
    removals: Vec<String>,
) -> Vec<ViewUpdateWire> {
    let mut result = Vec::new();
    if !updates.is_empty() {
        result.push(ViewUpdateWire::SetProperties { updates });
    }
    if !removals.is_empty() {
        result.push(ViewUpdateWire::RemoveProperties { removals });
    }
    result
}

pub(crate) fn column_comment(
    ident: TableIdent,
    current: &ViewMetadata,
    column: &str,
    comment: Option<&str>,
    timestamp_ms: i64,
    operation: ConnectorMutationOperationId,
) -> Result<Option<CommitViewRequest>, ConnectorMutationFailure> {
    use std::sync::Arc;
    let schema = current.current_schema();
    let mut fields = schema.as_struct().fields().to_vec();
    let mut matching = fields
        .iter_mut()
        .filter(|field| field.name.eq_ignore_ascii_case(column));
    let target = matching.next().ok_or_else(|| {
        use novarocks_failure_types::connector_reason::CatalogDdlFailure;
        ConnectorMutationFailure::from_connector(
            ConnectorError::from_domain(
                ConnectorErrorKind::InvalidRequest,
                CatalogDdlFailure::ColumnNotFound(format!("Column does not exist: {column}")),
            )
            .with_public_failure_detail(),
        )
    })?;
    if matching.next().is_some() {
        return Err(invalid_replacement(format!(
            "Iceberg view column {column} is ambiguous"
        )));
    }
    if target.doc.as_deref() == comment {
        return Ok(None);
    }
    Arc::make_mut(target).doc = comment.map(str::to_owned);
    let revised = Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids(schema.identifier_field_ids())
        .build()
        .map_err(|error| {
            invalid_replacement(format!("build Iceberg view column comment: {error}"))
        })?;
    let (schema, schema_id) = replacement_schema(current, &revised)?;
    let version = current.current_version();
    let mut summary = version.summary().clone();
    set_write_marker(&mut summary, operation);
    let mut updates = Vec::new();
    if let ViewSchema::New(schema) = schema {
        updates.push(ViewUpdateWire::AddSchema { schema });
    }
    updates.push(ViewUpdateWire::AddViewVersion {
        view_version: ViewVersionWire {
            version_id: next_version_id(current, &ident)?,
            schema_id,
            timestamp_ms,
            summary,
            representations: version
                .raw_representations()
                .iter()
                .cloned()
                .map(|raw| ViewRepresentationWire::Existing(ExistingViewJson(raw)))
                .collect(),
            default_catalog: version.default_catalog().cloned(),
            default_namespace: version.default_namespace().clone(),
            storage_table: version
                .raw_storage_table()
                .map(|raw| ViewStorageTableWire::Existing(ExistingViewJson(raw.to_owned()))),
        },
    });
    updates.push(ViewUpdateWire::SetCurrentViewVersion {
        view_version_id: -1,
    });
    Ok(Some(CommitViewRequest::patch(
        ident,
        current.uuid(),
        updates,
    )))
}

pub(crate) fn materialized_view_already_exists(
    storage_table: &StorageTableIdentifier,
) -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::AlreadyExists,
        "Iceberg materialized view already exists",
    )
    .with_existing_object(storage_table.materialized_view_kind())
}

fn invalid_replacement(message: String) -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(ConnectorMutationFailureKind::InvalidRequest, message)
}

/// The view's schema the reference server would reuse for `schema`: equal
/// fields and the same identifier field set.
fn existing_schema_id(current: &ViewMetadata, schema: &Schema) -> Option<i32> {
    current
        .schemas_iter()
        .filter(|existing| same_schema(existing, schema))
        .map(|existing| existing.schema_id())
        .min()
}

fn same_schema(left: &Schema, right: &Schema) -> bool {
    left.as_struct() == right.as_struct()
        && left.identifier_field_ids().collect::<BTreeSet<_>>()
            == right.identifier_field_ids().collect::<BTreeSet<_>>()
}

/// `version.history.num-entries`, when present, must be a positive 32-bit
/// decimal integer, as the reference server parses it. Only ASCII digits are
/// accepted; the server also accepts other Unicode digits, so the local rule
/// errs on the strict side.
fn validate_history_entries(properties: &HashMap<String, String>) -> Result<(), String> {
    let Some(value) = properties.get(VERSION_HISTORY_NUM_ENTRIES) else {
        return Ok(());
    };
    let positive = !value.is_empty()
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && value.parse::<i32>().is_ok_and(|entries| entries > 0);
    if positive {
        Ok(())
    } else {
        Err(format!(
            "Iceberg view property {VERSION_HISTORY_NUM_ENTRIES} must be a positive 32-bit \
             integer, got `{value}`"
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::iceberg::spec::{NestedField, PrimitiveType, Type};
    use crate::rest_protocol::view_metadata::decode_test_metadata;

    fn columns(names: &[&str]) -> Schema {
        Schema::builder()
            .with_fields(
                names
                    .iter()
                    .enumerate()
                    .map(|(index, name)| {
                        Arc::new(NestedField::optional(
                            index as i32 + 1,
                            *name,
                            Type::Primitive(PrimitiveType::Long),
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .build()
            .unwrap()
    }

    fn definition(schema: Schema, sql: &str) -> ViewDefinition {
        ViewDefinition {
            schema,
            sql: sql.to_string(),
            summary: HashMap::from([("engine-name".to_string(), "novarocks".to_string())]),
            default_catalog: Some("source_catalog".to_string()),
            default_namespace: NamespaceIdent::new("db".to_string()),
            timestamp_ms: 1_700_000_000_000,
        }
    }

    /// Metadata of view `db.v` whose versions 1..=n all use schema 0 (`a`,
    /// `b`); the current version is n and carries `dialects`.
    fn metadata(versions: i32, dialects: &[&str], properties: serde_json::Value) -> ViewMetadata {
        decode_test_metadata(metadata_json(versions, dialects, properties))
    }

    fn metadata_json(
        versions: i32,
        dialects: &[&str],
        properties: serde_json::Value,
    ) -> serde_json::Value {
        let version = |id: i32, dialects: &[&str]| {
            serde_json::json!({
                "version-id": id,
                "schema-id": 0,
                "timestamp-ms": 1_600_000_000_000i64 + id as i64,
                "summary": {"engine-name": "novarocks"},
                "representations": dialects.iter().map(|dialect| serde_json::json!({
                    "type": "sql", "sql": format!("select {id}"), "dialect": dialect
                })).collect::<Vec<_>>(),
                "default-namespace": ["db"],
            })
        };
        serde_json::json!({
            "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
            "format-version": 1,
            "location": "s3://warehouse/db/v",
            "current-version-id": versions,
            "versions": (1..=versions)
                .map(|id| version(id, if id == versions { dialects } else { &["trino"] }))
                .collect::<Vec<_>>(),
            "version-log": (1..=versions).map(|id| serde_json::json!({
                "version-id": id, "timestamp-ms": 1_600_000_000_000i64 + id as i64
            })).collect::<Vec<_>>(),
            "schemas": [serde_json::to_value(columns(&["a", "b"]).into_builder().with_schema_id(0).build().unwrap()).unwrap()],
            "properties": properties,
        })
    }

    fn ident() -> TableIdent {
        TableIdent::from_strs(["db", "v"]).unwrap()
    }

    fn replace(
        current: &ViewMetadata,
        schema: Schema,
        properties: &[(&str, &str)],
    ) -> Result<ValidatedViewReplace, ConnectorMutationFailure> {
        ValidatedViewReplace::validate(
            ident(),
            current,
            definition(schema, "select a, b from t2"),
            properties
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
        )
    }

    #[test]
    fn an_unchanged_schema_is_referenced_by_its_id() {
        let current = metadata(3, &["trino"], serde_json::json!({}));
        let replace = replace(&current, columns(&["a", "b"]), &[]).unwrap();
        assert_eq!(replace.schema(), &ViewSchema::Existing(0));
        assert_eq!(replace.version().schema_id, 0);
        assert_eq!(replace.uuid(), current.uuid());
    }

    #[test]
    fn a_changed_schema_is_added_and_selected_by_the_commit() {
        let current = metadata(1, &["trino"], serde_json::json!({}));
        let replace = replace(&current, columns(&["a", "c"]), &[]).unwrap();
        let ViewSchema::New(schema) = replace.schema() else {
            panic!("a changed schema must be added");
        };
        assert_eq!(schema.schema_id(), 1);
        assert_eq!(replace.version().schema_id, -1);
    }

    #[test]
    fn ordinary_replacement_validation_refuses_a_current_storage_table() {
        let mut json = metadata_json(1, &["trino"], serde_json::json!({}));
        json["versions"][0]["storage-table"] =
            serde_json::json!({"namespace":["db"], "name":"storage"});
        let error = replace(&decode_test_metadata(json), columns(&["a", "b"]), &[]).unwrap_err();
        assert_eq!(error.kind(), ConnectorMutationFailureKind::AlreadyExists);
        assert!(
            matches!(error.existing_object(), Some(novarocks_connector_types::ConnectorObjectKind::MaterializedView { storage_table }) if storage_table.name.as_ref() == "storage")
        );
    }

    #[test]
    fn identifier_fields_take_part_in_schema_equality() {
        let mut json = metadata_json(1, &["trino"], serde_json::json!({}));
        json["schemas"][0]["fields"][0]["required"] = true.into();
        let current = decode_test_metadata(json);
        let fields = || {
            vec![
                Arc::new(NestedField::required(
                    1,
                    "a",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "b",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ]
        };
        let plain = Schema::builder().with_fields(fields()).build().unwrap();
        assert_eq!(
            replace(&current, plain, &[]).unwrap().schema(),
            &ViewSchema::Existing(0)
        );
        let identified = Schema::builder()
            .with_fields(fields())
            .with_identifier_field_ids([1])
            .build()
            .unwrap();
        assert!(matches!(
            replace(&current, identified, &[]).unwrap().schema(),
            ViewSchema::New(_)
        ));
    }

    #[test]
    fn every_replacement_adds_a_version_with_a_fresh_operation_identity() {
        let current = metadata(4, &["trino"], serde_json::json!({}));
        let prepare = |operation| {
            ValidatedViewReplace::validate(
                ident(),
                &current,
                definition(columns(&["a", "b"]), "select a, b from t2"),
                HashMap::new(),
                operation,
            )
            .unwrap()
        };
        let original = novarocks_connector_types::testkit::connector_mutation_operation_id();
        let first = prepare(original);
        let repeat = prepare(original);
        let second = prepare(novarocks_connector_types::testkit::connector_mutation_operation_id());
        assert_eq!(first.version().version_id, 5);
        let operation = |replace: &ValidatedViewReplace| {
            replace
                .version()
                .summary
                .get(OPERATION_ID_SUMMARY_KEY)
                .cloned()
                .expect("operation identity")
        };
        assert_eq!(
            operation(&first),
            Uuid::from_bytes(original.to_bytes()).to_string()
        );
        assert_eq!(operation(&first), operation(&repeat));
        assert_ne!(operation(&first), operation(&second));
        assert_eq!(
            first
                .version()
                .summary
                .get("engine-name")
                .map(String::as_str),
            Some("novarocks")
        );
        assert_eq!(
            first.version().representations,
            vec![ViewRepresentationWire::Sql(SqlRepresentationWire {
                sql: "select a, b from t2".to_string(),
                dialect: VIEW_DIALECT_TRINO.to_string(),
            })]
        );
    }

    #[test]
    fn dropping_a_dialect_is_refused_unless_allowed() {
        let current = metadata(2, &["trino", "Spark"], serde_json::json!({}));
        let error = replace(&current, columns(&["a", "b"]), &[]).unwrap_err();
        assert!(error.message().contains("[\"spark\"]"), "{error}");
        assert!(
            error.message().contains("[\"spark\", \"trino\"]"),
            "{error}"
        );
        assert!(
            error.message().contains(REPLACE_DROP_DIALECT_ALLOWED),
            "{error}"
        );

        for allowed in ["true", "TRUE", "True"] {
            assert!(
                replace(
                    &current,
                    columns(&["a", "b"]),
                    &[(REPLACE_DROP_DIALECT_ALLOWED, allowed)]
                )
                .is_ok(),
                "{allowed}"
            );
        }
        // The reference server reads only a case-insensitive `true`.
        for not_allowed in ["1", "on", "t", "yes"] {
            assert!(
                replace(
                    &current,
                    columns(&["a", "b"]),
                    &[(REPLACE_DROP_DIALECT_ALLOWED, not_allowed)]
                )
                .is_err(),
                "{not_allowed}"
            );
        }
        // An existing property counts as well as one set by this statement.
        let allowing = metadata(
            2,
            &["trino", "spark"],
            serde_json::json!({REPLACE_DROP_DIALECT_ALLOWED: "true"}),
        );
        assert!(replace(&allowing, columns(&["a", "b"]), &[]).is_ok());
        // Retaining every dialect needs no permission.
        let trino_only = metadata(2, &["TrInO"], serde_json::json!({}));
        assert!(replace(&trino_only, columns(&["a", "b"]), &[]).is_ok());
        let retired_only = metadata(2, &["starrocks"], serde_json::json!({}));
        let error = replace(&retired_only, columns(&["a", "b"]), &[]).unwrap_err();
        assert!(
            error
                .message()
                .contains("would drop SQL dialects [\"starrocks\"]"),
            "{error}"
        );
    }

    #[test]
    fn version_history_entries_must_be_a_positive_32_bit_integer() {
        let current = metadata(1, &["trino"], serde_json::json!({}));
        for invalid in ["0", "-1", "abc", "", "+3", "2147483648", "1.5", "٣"] {
            assert!(
                replace(
                    &current,
                    columns(&["a", "b"]),
                    &[(VERSION_HISTORY_NUM_ENTRIES, invalid)]
                )
                .is_err(),
                "replace {invalid:?}"
            );
            assert!(
                ViewCreate::validate(
                    "v".to_string(),
                    definition(columns(&["a"]), "select 1"),
                    HashMap::from([(VERSION_HISTORY_NUM_ENTRIES.to_string(), invalid.to_string())]),
                    None,
                )
                .is_err(),
                "create {invalid:?}"
            );
        }
        for valid in ["1", "10", "2147483647"] {
            assert!(
                replace(
                    &current,
                    columns(&["a", "b"]),
                    &[(VERSION_HISTORY_NUM_ENTRIES, valid)]
                )
                .is_ok()
            );
        }
        // An invalid value already on the view is refused as well.
        let invalid_on_view = metadata(
            1,
            &["trino"],
            serde_json::json!({VERSION_HISTORY_NUM_ENTRIES: "0"}),
        );
        assert!(replace(&invalid_on_view, columns(&["a", "b"]), &[]).is_err());
    }

    #[test]
    fn a_creation_states_its_first_version() {
        let creation = ViewCreate::validate(
            "v".to_string(),
            definition(columns(&["a"]), "select 1"),
            HashMap::from([("comment".to_string(), "c".to_string())]),
            None,
        )
        .unwrap();
        assert_eq!(creation.name(), "v");
        let (_, schema, version, properties) = creation.into_parts();
        assert_eq!(version.version_id, 1);
        assert_eq!(version.schema_id, schema.schema_id());
        assert!(!version.summary.contains_key(OPERATION_ID_SUMMARY_KEY));
        assert_eq!(properties.get("comment").map(String::as_str), Some("c"));
    }
}
