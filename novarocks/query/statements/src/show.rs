// SPDX-License-Identifier: Apache-2.0

//! SHOW binding and statement-owned candidate rows.
use crate::{
    completion_custody::{PreparedShowQuery, ShowInput},
    system_tables::{
        ListingAccess, RowStage, StatementSystemTableSource, SystemTableError, SystemTableRequest,
        SystemTableSnapshot,
    },
};
use novarocks_connector_api::connector::{DiscoveredRelation, DiscoveryProjection};
use std::sync::{Arc, Mutex};

use crate::planning_cpu::CoordinatorQueryCompilerError;
use crate::preparation::access_checks::wait_for_access;
use crate::statement_error::StatementError;
use crate::system_tables::SystemValueRef;
use crate::{
    sql::{
        session::registry::{
            CatalogPropertyMetadata, SessionCatalogPropertyAdmission, SessionPropertyInputs,
            SessionPropertyValue,
        },
        trino_admission::{ShowAdmitError, TrinoShowAction},
    },
    system_tables::SystemTableLookup,
};
use arrow::datatypes::DataType;
use novarocks_access_control::{CatalogAction, TableName};
use novarocks_catalog_types::naming::{INFORMATION_SCHEMA, SYSTEM_CATALOG};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, DiscoveryColumnProjection, DiscoveryTableColumnsUnavailable,
};
use novarocks_query_results::ResultPayloadBytes;
use novarocks_scalar_types::{CharacterKind, CharacterType, FunctionKind, FunctionValueType};
use novarocks_sql::system_table::{
    StatementSystemRelation, SystemTableBinding, SystemTableColumn, SystemTableDeclaration,
};
use novarocks_sql_parser::{Span, ast};

#[derive(Default)]
pub struct ShowFacts {
    pub schema: Option<(String, String)>,
    pub relation: Option<DiscoveredRelation>,
    rows: Option<ShowRows>,
}

const CATALOG_COLUMNS: &[(&str, &str)] = &[("catalog_name", "Catalog")];
const FUNCTION_COLUMNS: &[(&str, &str)] = &[
    ("function_name", "Function"),
    ("return_type", "Return Type"),
    ("argument_types", "Argument Types"),
    ("function_type", "Function Type"),
    ("deterministic", "Deterministic"),
    ("description", "Description"),
];
const SESSION_COLUMNS: &[(&str, &str)] = &[
    ("property_name", "Name"),
    ("property_value", "Value"),
    ("default_value", "Default"),
    ("property_type", "Type"),
    ("description", "Description"),
];

#[derive(Default)]
enum ShowCell {
    #[default]
    Empty,
    Text(String),
    Boolean(bool),
    Int64(i64),
}

struct ShowRows {
    kind: StatementSystemRelation,
    declaration: Arc<SystemTableDeclaration>,
    rows: Vec<[ShowCell; 6]>,
    _bytes: ResultPayloadBytes,
}

use crate::system_tables::{sql_error, work_error};
fn show_connector_error(error: SystemTableError) -> CoordinatorQueryCompilerError {
    let error = match error {
        SystemTableError::Connector(error) => {
            DiscoveryTableColumnsUnavailable::restore(error).into()
        }
        other => other,
    };
    CoordinatorQueryCompilerError::from_compile(sql_error(error))
}

fn missing_target(kind: &str) -> CoordinatorQueryCompilerError {
    CoordinatorQueryCompilerError::from_compile(
        novarocks_sql::analyze_error::AnalyzeError::table_redirection(format!(
            "Target {kind} does not exist for redirected table"
        ))
        .into(),
    )
}

fn show_error(
    error: ShowAdmitError,
    show: &ShowInput,
    span: Span,
    message: impl Into<String>,
) -> CoordinatorQueryCompilerError {
    CoordinatorQueryCompilerError::Application(error.into_service(&show.source, span, message))
}

fn catalog_in_session(show: &ShowInput, span: Span) -> Result<&str, CoordinatorQueryCompilerError> {
    show.catalog.as_deref().ok_or_else(|| {
        show_error(
            ShowAdmitError::MissingCatalog,
            show,
            span,
            "Catalog must be specified when session catalog is not set",
        )
    })
}

fn schema_in_session(show: &ShowInput, span: Span) -> Result<&str, CoordinatorQueryCompilerError> {
    show.schema.as_deref().ok_or_else(|| {
        show_error(
            ShowAdmitError::MissingSchema,
            show,
            span,
            "Schema must be specified when session schema is not set",
        )
    })
}

fn schema_scope(
    show: &ShowInput,
    name: Option<&ast::ObjectName>,
    span: Span,
) -> Result<(String, String), CoordinatorQueryCompilerError> {
    let parts = name.map_or(&[][..], |name| &name.parts);
    let (catalog, schema) = match parts {
        [] => (
            catalog_in_session(show, span)?,
            schema_in_session(show, span)?,
        ),
        [schema] => (catalog_in_session(show, span)?, schema.value.as_str()),
        [catalog, schema] => (catalog.value.as_str(), schema.value.as_str()),
        _ => {
            return Err(show_error(
                ShowAdmitError::NameTooLong,
                show,
                name.expect("qualified input").span,
                "Schema name has too many parts",
            ));
        }
    };
    Ok((catalog.to_lowercase(), schema.to_ascii_lowercase()))
}

fn table_scope(
    show: &ShowInput,
    name: &ast::ObjectName,
    span: Span,
) -> Result<(String, String, String), CoordinatorQueryCompilerError> {
    let (catalog, schema, table) = match name.parts.as_slice() {
        [table] => {
            let schema = schema_in_session(show, span)?;
            (
                catalog_in_session(show, span)?,
                schema,
                table.value.as_str(),
            )
        }
        [schema, table] => (
            catalog_in_session(show, span)?,
            schema.value.as_str(),
            table.value.as_str(),
        ),
        [catalog, schema, table] => (
            catalog.value.as_str(),
            schema.value.as_str(),
            table.value.as_str(),
        ),
        _ => {
            return Err(show_error(
                ShowAdmitError::NameTooLong,
                show,
                name.span,
                "Table name has too many parts",
            ));
        }
    };
    Ok((
        catalog.to_lowercase(),
        schema.to_ascii_lowercase(),
        table.to_ascii_lowercase(),
    ))
}

pub struct StatementShow<'a> {
    pub source: &'a dyn StatementSystemTableSource,
    pub context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
    pub capacity: &'a crate::admitted_query_context::QueryResultCapacityBinding,
    pub system_relations: &'a crate::system_tables::SystemTableRegistry,
    pub show: &'a Mutex<Option<ShowFacts>>,
}
impl StatementShow<'_> {
    pub async fn prepare_show_query(
        &self,
        show: ShowInput,
        functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        inputs: &SessionPropertyInputs,
    ) -> Result<PreparedShowQuery, CoordinatorQueryCompilerError> {
        let mut names = self.source.catalog_names().map_err(show_connector_error)?;
        let access = self.source.access().map_err(show_connector_error)?;
        let context = self.context;
        let mut facts = ShowFacts::default();
        let (query, private_relation) = match &show.action {
            TrinoShowAction::Schemas(node) => {
                let catalog = match &node.catalog {
                    Some(ident) => ident.value.to_ascii_lowercase(),
                    None => catalog_in_session(&show, node.span)?.to_ascii_lowercase(),
                };
                self.require_show_catalog(&names, &show, node.span, &catalog)?;
                wait_for_access(
                    context.stop(),
                    node.span,
                    access.check_catalog(&catalog, CatalogAction::ShowSchemas),
                )
                .await
                .map_err(CoordinatorQueryCompilerError::from_compile)?;
                if catalog != SYSTEM_CATALOG
                    && !self
                        .source
                        .supports_discovery(&catalog)
                        .map_err(show_connector_error)?
                {
                    // The addressed catalog authors its own capability refusal.
                    self.source
                        .schema_names(&catalog, context)
                        .await
                        .map_err(show_connector_error)?;
                }
                (
                    QueryShape::new(node.span)
                        .select(&[("schema_name", "Schema")])
                        .like(
                            "schema_name",
                            node.like_pattern.as_deref(),
                            node.escape.as_deref(),
                        )
                        .order(&["schema_name"])
                        .finish(&[&catalog, INFORMATION_SCHEMA, "schemata"]),
                    None,
                )
            }
            TrinoShowAction::Tables(node) => {
                let (catalog, schema) = schema_scope(&show, node.schema.as_ref(), node.span)?;
                self.require_show_catalog(&names, &show, node.span, &catalog)?;
                wait_for_access(
                    context.stop(),
                    node.span,
                    access.check_catalog(&catalog, CatalogAction::ShowTables(schema.clone())),
                )
                .await
                .map_err(CoordinatorQueryCompilerError::from_compile)?;
                self.require_show_schema(&show, node.span, &catalog, &schema, false)
                    .await?;
                facts.schema = Some((catalog.clone(), schema.clone()));
                (
                    QueryShape::new(node.span)
                        .select(&[("table_name", "Table")])
                        .equal("table_schema", &schema)
                        .like(
                            "table_name",
                            node.like_pattern.as_deref(),
                            node.escape.as_deref(),
                        )
                        .order(&["table_name"])
                        .finish(&[&catalog, INFORMATION_SCHEMA, "tables"]),
                    None,
                )
            }
            TrinoShowAction::Columns(node) => {
                let (catalog, schema, table) = table_scope(&show, &node.table, node.span)?;
                self.require_show_catalog(&names, &show, node.span, &catalog)?;
                self.require_show_schema(&show, node.span, &catalog, &schema, false)
                    .await?;
                let target = self
                    .source
                    .redirected_catalog(&catalog, &schema, &table)
                    .await
                    .map_err(CoordinatorQueryCompilerError::from_compile)?;
                let redirected = target.is_some();
                let catalog = target.unwrap_or(catalog);
                // Defer discovery errors until the caller has passed the
                // privilege check. Spelling alone cannot confer base access.
                let observed = if catalog != SYSTEM_CATALOG
                    && schema != INFORMATION_SCHEMA
                    && self
                        .source
                        .may_inherit_column_permissions(&catalog, &table)
                        .map_err(show_connector_error)?
                {
                    Some(self.discover_show_columns(&catalog, &schema, &table).await)
                } else {
                    None
                };
                let source = match &observed {
                    Some(Ok(Some(relation))) => relation.connector_column_source.as_deref(),
                    _ => None,
                };
                wait_for_access(
                    context.stop(),
                    node.span,
                    access.check_catalog(
                        &catalog,
                        CatalogAction::ShowColumns(TableName::for_column_access(
                            &schema, &table, source,
                        )),
                    ),
                )
                .await
                .map_err(CoordinatorQueryCompilerError::from_compile)?;
                if redirected {
                    self.require_show_schema(&show, node.span, &catalog, &schema, true)
                        .await?;
                }
                let registry = self.system_relations;
                if catalog == SYSTEM_CATALOG || schema == INFORMATION_SCHEMA {
                    let binding = show_binding(&catalog);
                    if !matches!(
                        registry.declare(&binding, &schema, &table),
                        SystemTableLookup::Declared(_)
                    ) {
                        return Err(missing_table(&show, node.span, &catalog, &schema, &table));
                    }
                } else {
                    facts.relation = Some(
                        match observed {
                            Some(result) => result?,
                            None => {
                                self.discover_show_columns(&catalog, &schema, &table)
                                    .await?
                            }
                        }
                        .ok_or_else(|| {
                            if redirected {
                                missing_target("table")
                            } else {
                                missing_table(&show, node.span, &catalog, &schema, &table)
                            }
                        })?,
                    );
                }
                facts.schema = Some((catalog.clone(), schema.clone()));
                (
                    QueryShape::new(node.span)
                        .select(&[("column_name", "Column"), ("data_type", "Type")])
                        .select_non_null("extra_info", "Extra")
                        .select_non_null("comment", "Comment")
                        .equal("table_schema", &schema)
                        .equal("table_name", &table)
                        .like(
                            "column_name",
                            node.like_pattern.as_deref(),
                            node.escape.as_deref(),
                        )
                        .order(&["ordinal_position"])
                        .finish(&[&catalog, INFORMATION_SCHEMA, "columns"]),
                    None,
                )
            }
            TrinoShowAction::Catalogs(node) => {
                let visible = ListingAccess::new(&access, context)
                    .catalogs(names.iter().cloned().collect())
                    .await
                    .map_err(show_connector_error)?;
                names.retain_visible(&visible);
                let kind = StatementSystemRelation::ShowCatalogs;
                let mut builder = ShowRowsBuilder::new(self, kind, names.len())?;
                for name in &names {
                    self.check_show_progress()?;
                    builder.text_row(&[name])?;
                }
                let rows = builder.finish(CATALOG_COLUMNS, names.is_empty())?;
                let declaration = Arc::clone(&rows.declaration);
                facts.rows = Some(rows);
                (
                    QueryShape::new(node.span)
                        .select(CATALOG_COLUMNS)
                        .like(
                            "catalog_name",
                            node.like_pattern.as_deref(),
                            node.escape.as_deref(),
                        )
                        .order(&["catalog_name"])
                        .finish(&["show_catalogs"]),
                    Some((kind, declaration)),
                )
            }
            TrinoShowAction::Functions(node) => {
                let kind = StatementSystemRelation::ShowFunctions;
                let global = node.schema.is_none();
                let builtin_scope = match &node.schema {
                    None => false,
                    Some(name) => {
                        let (catalog, schema) = schema_scope(&show, Some(name), node.span)?;
                        catalog == SYSTEM_CATALOG && schema == "builtin"
                    }
                };
                // Trino lists global scalars/aggregates/windows separately
                // from schema-scoped table functions.
                let published =
                    novarocks_sql::StatementFunctions::try_new(&functions).map_err(|message| {
                        show_connector_error(SystemTableError::Internal(message.into()))
                    })?;
                let overloads = || {
                    published.overloads().filter(|entry| {
                        global || (builtin_scope && entry.kind == FunctionKind::Table)
                    })
                };
                let count = overloads().count();
                let mut builder = ShowRowsBuilder::new(self, kind, count)?;
                for entry in overloads() {
                    self.check_show_progress()?;
                    let label = match entry.kind {
                        FunctionKind::Scalar => "scalar",
                        FunctionKind::Aggregate => "aggregate",
                        FunctionKind::Window => "window",
                        FunctionKind::Table => "table",
                    };
                    builder.function_row(
                        [
                            entry.name,
                            entry.return_type,
                            entry.argument_types,
                            label,
                            entry.description,
                        ],
                        entry.deterministic,
                    )?;
                }
                let rows = builder.finish(FUNCTION_COLUMNS, count == 0)?;
                let declaration = Arc::clone(&rows.declaration);
                facts.rows = Some(rows);
                (
                    QueryShape::new(node.span)
                        .select(FUNCTION_COLUMNS)
                        .like(
                            "function_name",
                            if count == 0 {
                                None
                            } else {
                                node.like_pattern.as_deref()
                            },
                            node.escape.as_deref(),
                        )
                        .order(&[
                            "function_name",
                            "return_type",
                            "argument_types",
                            "function_type",
                        ])
                        .finish(&["show_functions"]),
                    Some((kind, declaration)),
                )
            }
            TrinoShowAction::Session(node) => {
                let visible = ListingAccess::new(&access, context)
                    .catalogs(names.iter().cloned().collect())
                    .await
                    .map_err(show_connector_error)?;
                names.retain_visible(&visible);
                let kind = StatementSystemRelation::ShowSession;
                let mut catalogs: Vec<Arc<CatalogPropertyMetadata>> = Vec::new();
                for name in &names {
                    self.check_show_progress()?;
                    match show
                        .catalogs
                        .session_property_catalog(name)
                        .map_err(CoordinatorQueryCompilerError::Application)?
                    {
                        SessionCatalogPropertyAdmission::Ready(metadata) => catalogs.push(metadata),
                        SessionCatalogPropertyAdmission::Absent => {}
                        SessionCatalogPropertyAdmission::Unavailable(error) => {
                            return Err(CoordinatorQueryCompilerError::Application(error));
                        }
                    }
                }
                let count = show
                    .properties
                    .visible_properties(inputs, &catalogs)
                    .count();
                let mut builder = ShowRowsBuilder::new(self, kind, count)?;
                for property in show.properties.visible_properties(inputs, &catalogs) {
                    self.check_show_progress()?;
                    builder.session_row(
                        property.catalog,
                        property.name,
                        property.override_value,
                        property.default_value,
                        property.value_type.sql_name(),
                        property.description,
                    )?;
                }
                let rows = builder.finish(SESSION_COLUMNS, false)?;
                let declaration = Arc::clone(&rows.declaration);
                facts.rows = Some(rows);
                (
                    QueryShape::new(node.span)
                        .select(SESSION_COLUMNS)
                        .like(
                            "property_name",
                            node.like_pattern.as_deref(),
                            node.escape.as_deref(),
                        )
                        .order(&["display_order"])
                        .finish(&["show_session"]),
                    Some((kind, declaration)),
                )
            }
        };
        let mut output = self
            .show
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if output.is_some() {
            return Err(CoordinatorQueryCompilerError::Engine(
                "SHOW facts already installed for this statement".into(),
            ));
        }
        *output = Some(facts);
        Ok(PreparedShowQuery {
            query,
            private_relation,
        })
    }

    pub async fn discover_show_columns(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<DiscoveredRelation>, CoordinatorQueryCompilerError> {
        if novarocks_connector_api::connector::is_private_mv_table_name(table)
            && self
                .source
                .has_public_iceberg_views(catalog)
                .map_err(show_connector_error)?
        {
            return Ok(None);
        }
        self.source
            .discover_relation(
                catalog,
                schema,
                table,
                None,
                DiscoveryProjection {
                    columns: Some(DiscoveryColumnProjection {
                        data_type: true,
                        comment: true,
                        default_expression: false,
                    }),
                    view_definition: false,
                },
            )
            .await
            .map_err(show_connector_error)
    }

    fn check_show_progress(&self) -> Result<(), CoordinatorQueryCompilerError> {
        self.context
            .original_operation_control()
            .check_active()
            .map_err(|error| show_connector_error(error.into()))
    }

    fn require_show_catalog(
        &self,
        names: &[String],
        show: &ShowInput,
        span: Span,
        catalog: &str,
    ) -> Result<(), CoordinatorQueryCompilerError> {
        if !names.iter().any(|name| name == catalog) {
            return Err(show_error(
                ShowAdmitError::CatalogNotFound,
                show,
                span,
                format!("Catalog '{catalog}' not found"),
            ));
        }
        Ok(())
    }

    async fn require_show_schema(
        &self,
        show: &ShowInput,
        span: Span,
        catalog: &str,
        schema: &str,
        redirected: bool,
    ) -> Result<(), CoordinatorQueryCompilerError> {
        let exists = if schema == INFORMATION_SCHEMA {
            true
        } else if catalog == SYSTEM_CATALOG {
            self.system_relations
                .schemas(&show_binding(catalog))
                .iter()
                .any(|name| name == schema)
        } else {
            self.source
                .schema_exists(catalog, schema, self.context)
                .await
                .map_err(show_connector_error)?
        };
        if !exists {
            if redirected {
                return Err(missing_target("schema"));
            }
            return Err(show_error(
                ShowAdmitError::SchemaNotFound,
                show,
                span,
                format!("Schema '{schema}' does not exist"),
            ));
        }
        Ok(())
    }

    pub async fn snapshot_show(
        &self,
        kind: StatementSystemRelation,
        request: &SystemTableRequest<'_>,
    ) -> Result<SystemTableSnapshot, SystemTableError> {
        let rows = self
            .show
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_mut()
            .and_then(|facts| facts.rows.take())
            .ok_or_else(|| {
                SystemTableError::InvalidRequest("SHOW has no original candidates".into())
            })?;
        if rows.kind != kind || rows.declaration != request.declaration {
            return Err(SystemTableError::Internal(
                "SHOW candidate declaration differs".into(),
            ));
        }
        self.source
            .begin_snapshot(Arc::clone(&request.declaration), &request.required_columns)?;
        let columns = request.declaration.columns.len();
        let mut batch_rows = 0;
        if !request.key_constraint.is_none() {
            for row in &rows.rows {
                request
                    .context
                    .original_operation_control()
                    .check_active()?;
                let values = row.each_ref().map(|value| match value {
                    ShowCell::Empty => SystemValueRef::Utf8(""),
                    ShowCell::Text(value) => SystemValueRef::Utf8(value),
                    ShowCell::Boolean(value) => SystemValueRef::Boolean(*value),
                    ShowCell::Int64(value) => SystemValueRef::Int64(*value),
                });
                if self.source.stage_row(&values[..columns])? == RowStage::FlushRequired {
                    self.source.materialize_batch().await?;
                    if self.source.stage_row(&values[..columns])? != RowStage::Staged {
                        return Err(SystemTableError::Internal(
                            "SHOW row does not fit its empty snapshot batch".into(),
                        ));
                    }
                    batch_rows = 0;
                }
                batch_rows += 1;
                if batch_rows == request.batch_target_rows {
                    self.source.materialize_batch().await?;
                    batch_rows = 0;
                }
            }
        }
        drop(rows);
        if batch_rows != 0 {
            self.source.materialize_batch().await?;
        }
        self.source.finish_snapshot().await
    }
}

fn missing_table(
    show: &ShowInput,
    span: Span,
    catalog: &str,
    schema: &str,
    table: &str,
) -> CoordinatorQueryCompilerError {
    show_error(
        ShowAdmitError::TableNotFound,
        show,
        span,
        format!("Table '{catalog}.{schema}.{table}' does not exist"),
    )
}

fn show_binding(catalog: &str) -> SystemTableBinding {
    if catalog == SYSTEM_CATALOG {
        SystemTableBinding::System
    } else {
        SystemTableBinding::Catalog(catalog.to_owned())
    }
}

struct ShowRowsBuilder {
    kind: StatementSystemRelation,
    rows: Vec<[ShowCell; 6]>,
    widths: [usize; 6],
    bytes: ResultPayloadBytes,
}

fn overflow() -> CoordinatorQueryCompilerError {
    show_connector_error(work_error(StatementError::ArithmeticOverflow))
}

impl ShowRowsBuilder {
    fn new(
        source: &StatementShow<'_>,
        kind: StatementSystemRelation,
        count: usize,
    ) -> Result<Self, CoordinatorQueryCompilerError> {
        let layout = std::alloc::Layout::array::<[ShowCell; 6]>(count).map_err(|_| overflow())?;
        let bytes = source
            .capacity
            .try_window_alias()
            .and_then(|window| {
                window
                    .track_payload_bytes(
                        u64::try_from(layout.size())
                            .map_err(|_| StatementError::ArithmeticOverflow)?,
                    )
                    .map_err(StatementError::from)
            })
            .map_err(|error| show_connector_error(work_error(error)))?;
        Ok(Self {
            kind,
            rows: Vec::with_capacity(count),
            widths: [0; 6],
            bytes,
        })
    }

    fn append(&mut self, row: [ShowCell; 6]) -> Result<(), CoordinatorQueryCompilerError> {
        if self.rows.len() == self.rows.capacity() {
            return Err(CoordinatorQueryCompilerError::Engine(
                "SHOW candidate cardinality changed after capture".into(),
            ));
        }
        self.rows.push(row);
        Ok(())
    }

    fn copy(
        &mut self,
        ordinal: usize,
        value: &str,
    ) -> Result<ShowCell, CoordinatorQueryCompilerError> {
        self.widths[ordinal] = self.widths[ordinal].max(value.chars().count());
        self.reserve_text(value.len())?;
        Ok(ShowCell::Text(value.to_owned()))
    }

    fn reserve_text(&mut self, bytes: usize) -> Result<(), CoordinatorQueryCompilerError> {
        self.bytes
            .try_grow(u64::try_from(bytes).map_err(|_| overflow())?)
            .map_err(|error| show_connector_error(work_error(error.into())))
    }

    fn text_row(&mut self, values: &[&str]) -> Result<(), CoordinatorQueryCompilerError> {
        let mut row = std::array::from_fn(|_| ShowCell::Empty);
        for (ordinal, value) in values.iter().enumerate() {
            row[ordinal] = self.copy(ordinal, value)?;
        }
        self.append(row)
    }

    fn function_row(
        &mut self,
        values: [&str; 5],
        deterministic: bool,
    ) -> Result<(), CoordinatorQueryCompilerError> {
        let [name, result, arguments, kind, description] = values;
        let row = [
            self.copy(0, name)?,
            self.copy(1, result)?,
            self.copy(2, arguments)?,
            self.copy(3, kind)?,
            ShowCell::Boolean(deterministic),
            self.copy(5, description)?,
        ];
        self.append(row)
    }

    fn session_row(
        &mut self,
        catalog: Option<&str>,
        name: &str,
        override_value: Option<&str>,
        default_value: Option<&SessionPropertyValue>,
        input_type: &str,
        description: &str,
    ) -> Result<(), CoordinatorQueryCompilerError> {
        let name = if let Some(catalog) = catalog {
            let len = catalog
                .len()
                .checked_add(name.len())
                .and_then(|len| len.checked_add(1))
                .ok_or_else(overflow)?;
            self.reserve_text(len)?;
            let mut qualified = String::with_capacity(len);
            qualified.push_str(catalog);
            qualified.push('.');
            qualified.push_str(name);
            self.widths[0] = self.widths[0].max(qualified.chars().count());
            ShowCell::Text(qualified)
        } else {
            self.copy(0, name)?
        };
        let default = match default_value {
            Some(SessionPropertyValue::Varchar(text)) => std::borrow::Cow::Borrowed(text.as_str()),
            Some(value) => std::borrow::Cow::Owned(
                value
                    .render()
                    .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?,
            ),
            None => std::borrow::Cow::Borrowed(""),
        };
        let row = [
            name,
            self.copy(1, override_value.unwrap_or(default.as_ref()))?,
            self.copy(2, default.as_ref())?,
            self.copy(3, input_type)?,
            self.copy(4, description)?,
            ShowCell::Int64(i64::try_from(self.rows.len()).map_err(|_| overflow())?),
        ];
        self.append(row)
    }

    fn finish(
        self,
        columns: &[(&str, &str)],
        unbounded: bool,
    ) -> Result<ShowRows, CoordinatorQueryCompilerError> {
        let mut declaration = Vec::with_capacity(
            columns.len() + usize::from(self.kind == StatementSystemRelation::ShowSession),
        );
        for (ordinal, (name, _)) in columns.iter().enumerate() {
            let value_type = if self.kind == StatementSystemRelation::ShowFunctions && ordinal == 4
            {
                FunctionValueType::new(DataType::Boolean, false)
            } else if unbounded {
                FunctionValueType::new(DataType::Utf8View, false)
            } else {
                bounded_text(self.widths[ordinal])?
            };
            declaration.push(SystemTableColumn {
                name: (*name).into(),
                value_type,
                hidden: false,
            });
        }
        if self.kind == StatementSystemRelation::ShowSession {
            declaration.push(SystemTableColumn {
                name: "display_order".into(),
                value_type: FunctionValueType::new(DataType::Int64, false),
                hidden: true,
            });
        }
        let table = match self.kind {
            StatementSystemRelation::ShowCatalogs => "show_catalogs",
            StatementSystemRelation::ShowFunctions => "show_functions",
            StatementSystemRelation::ShowSession => "show_session",
        };
        Ok(ShowRows {
            kind: self.kind,
            declaration: Arc::new(SystemTableDeclaration {
                binding: SystemTableBinding::System,
                schema: "metadata".into(),
                table: table.into(),
                columns: declaration.into(),
                key_columns: Arc::from([]),
            }),
            rows: self.rows,
            _bytes: self.bytes,
        })
    }
}

fn bounded_text(width: usize) -> Result<FunctionValueType, CoordinatorQueryCompilerError> {
    use novarocks_scalar_types::{ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime};
    let character = u32::try_from(width)
        .ok()
        .and_then(|width| CharacterType::new(CharacterKind::Varchar, width))
        .ok_or_else(overflow)?;
    let storage = ValueTypeStorageLifetime::pure();
    let semantic = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(character),
        false,
        storage.clone(),
    )
    .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
    let layout = ValueLayout::try_new(&DataType::Utf8View, storage)
        .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
    FunctionValueType::try_from_value(semantic, layout)
        .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))
}

struct QueryShape {
    span: Span,
    projections: Vec<ast::SelectItem>,
    predicates: Vec<ast::Expr>,
    order: Vec<ast::SortItem>,
}

impl QueryShape {
    fn new(span: Span) -> Self {
        Self {
            span,
            projections: Vec::new(),
            predicates: Vec::new(),
            order: Vec::new(),
        }
    }

    fn select(mut self, columns: &[(&str, &str)]) -> Self {
        for (name, alias) in columns {
            self.projections.push(self.output(self.column(name), alias));
        }
        self
    }

    fn select_non_null(mut self, name: &str, alias: &str) -> Self {
        let expression = ast::Expr::Coalesce(ast::AstBox::new(ast::CoalesceExpr {
            operands: vec![self.column(name), self.text("")].into(),
            span: self.span,
        }));
        self.projections.push(self.output(expression, alias));
        self
    }

    fn equal(mut self, column: &str, value: &str) -> Self {
        self.predicates.push(ast::Expr::Predicated(ast::AstBox::new(
            ast::PredicatedExpr {
                value: self.column(column),
                predicate: ast::Predicate::Comparison(ast::ComparisonPredicate {
                    operator: ast::ComparisonOperator::Equal,
                    right: self.text(value),
                    span: self.span,
                }),
                span: self.span,
            },
        )));
        self
    }

    fn like(mut self, column: &str, pattern: Option<&str>, escape: Option<&str>) -> Self {
        if let Some(pattern) = pattern {
            self.predicates.push(ast::Expr::Predicated(ast::AstBox::new(
                ast::PredicatedExpr {
                    value: self.column(column),
                    predicate: ast::Predicate::Like(ast::LikePredicate {
                        negated: false,
                        pattern: self.text(pattern),
                        escape: escape.map(|escape| self.text(escape)),
                        span: self.span,
                    }),
                    span: self.span,
                },
            )));
        }
        self
    }

    fn order(mut self, columns: &[&str]) -> Self {
        self.order = columns
            .iter()
            .map(|column| ast::SortItem {
                sort_key: self.column(column),
                ordering: ast::SortOrdering::Ascending,
                null_ordering: ast::NullOrdering::Undefined,
                span: self.span,
            })
            .collect();
        self
    }

    fn ident(&self, name: &str) -> ast::Ident {
        ast::Ident {
            value: name.to_owned(),
            quoted: true,
            span: self.span,
        }
    }

    fn column(&self, name: &str) -> ast::Expr {
        ast::Expr::Identifier(self.ident(name))
    }

    fn text(&self, value: &str) -> ast::Expr {
        ast::Expr::Literal(ast::Literal {
            kind: ast::LiteralKind::String(value.to_owned()),
            span: self.span,
        })
    }

    fn output(&self, expression: ast::Expr, alias: &str) -> ast::SelectItem {
        ast::SelectItem::SingleColumn(ast::AstBox::new(ast::SingleColumn {
            expression,
            alias: Some(self.ident(alias)),
            span: self.span,
        }))
    }

    fn finish(self, relation: &[&str]) -> Box<ast::Query> {
        let name = ast::ObjectName {
            parts: relation.iter().map(|part| self.ident(part)).collect(),
            span: self.span,
        };
        let selection = match self.predicates.len() {
            0 => None,
            1 => self.predicates.into_iter().next(),
            _ => Some(ast::Expr::Logical(ast::LogicalExpr {
                operator: ast::LogicalOperator::And,
                terms: self.predicates.into(),
                span: self.span,
            })),
        };
        Box::new(ast::Query {
            session_properties: Default::default(),
            functions: Default::default(),
            with: None,
            body: ast::AstBox::new(ast::SetExpr::Select(ast::AstBox::new(ast::Select {
                distinct: false,
                projection: self.projections.into(),
                from: Some(ast::Relation::Table(ast::AstBox::new(ast::Table {
                    name,
                    query_period: None,
                    branch: None,
                    span: self.span,
                }))),
                selection,
                group_by: None,
                having: None,
                windows: Default::default(),
                modifiers: ast::QueryModifiers {
                    order_by: Some(ast::OrderBy {
                        items: self.order.into(),
                        span: self.span,
                    }),
                    ..Default::default()
                },
                span: self.span,
            }))),
            modifiers: ast::QueryModifiers::default(),
            span: self.span,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_scalar_types::ValueKind;

    #[test]
    fn show_metadata_widths_count_unicode_and_keep_declaration_for_filtered_rows() {
        let (_control, _root, capacity, _auth) = crate::test_support::admitted_internal_fixture();
        let window = capacity.window_alias();
        let before = window.retained_payload_bytes();
        let mut builder = ShowRowsBuilder {
            kind: StatementSystemRelation::ShowCatalogs,
            rows: Vec::with_capacity(2),
            widths: [0; 6],
            bytes: window.track_payload_bytes(0).unwrap(),
        };
        builder.text_row(&["👩‍💻é"]).unwrap();
        builder.text_row(&["a"]).unwrap();
        let mut rows = builder.finish(CATALOG_COLUMNS, false).unwrap();
        let value_type = &rows.declaration.columns[0].value_type;
        let ValueKind::BoundedCharacter(character) = value_type.value_type().kind() else {
            panic!("catalog name must be a bounded varchar");
        };
        assert_eq!(character.length(), 4);
        // Whether the subsequent LIKE retains all, some or zero rows does not
        // change the declaration authored from the visible candidate set.
        rows.rows.clear();
        assert_eq!(character.length(), 4);
        assert!(window.retained_payload_bytes() > before);
        drop(rows);
        assert_eq!(window.retained_payload_bytes(), before);

        let ValueKind::BoundedCharacter(empty) =
            bounded_text(0).unwrap().value_type().kind().clone()
        else {
            panic!("an empty non-function candidate set has a bounded varchar");
        };
        assert_eq!(empty.length(), 0);
    }
}
