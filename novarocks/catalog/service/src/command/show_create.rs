// SPDX-License-Identifier: Apache-2.0

// Design: ADR-0501 (docs/adr/ADR-0501-display-the-resolved-table-and-the-requested-schema.md)

//! A SHOW command binds the object before checking its display privilege.
//! The rendering job consumes only the generation and definition selected here.
use super::CatalogCommandExecutor;
use crate::{
    connector::schema_creation::load_coordinator_table_async,
    create_table_ddl::{render_schema, render_table},
    query_materializer::redirected_show_pin,
};
use novarocks_access_control::{CatalogAction, StatementAccess, SystemAccessControl, TableName};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorNamespaceRequest, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorTableResolution,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorNamespaceIdentity,
    ConnectorTableIdentity, OperationIdentity,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError, CommandErrorKind, CommandFuture},
    command_result::{local_command_producer, procedure_command_error},
    cpu::DispatchExecutor,
    preparation::request::context_for_planning_pin_typed,
    protocol_delivery::QuerySessionOutput as StatementResult,
    service::product_command::{SynchronousCommandFailure, run_product_command},
    sql::trino_admission::ShowAdmitError as Show,
};
use novarocks_sql::{compiler::SqlCompileError, semantic::ObjectName};
use std::sync::Arc;

pub(crate) enum Target {
    Table(ObjectName),
    Schema(ObjectName),
}

type Result<T> = std::result::Result<T, CommandError>;

fn connector(error: ConnectorError) -> CommandError {
    CommandError::from_failure_cause(SharedFailureCause::new(error))
}

fn schema_name(parts: &[String], current: Option<&str>) -> Result<(String, String)> {
    let (catalog, schema) = match parts {
        [schema] => (
            current
                .ok_or_else(|| Show::MissingCatalog.into_command("Catalog must be specified"))?,
            schema,
        ),
        [catalog, schema] => (catalog.as_str(), schema),
        _ => return Err(Show::NameTooLong.into_command("Schema name has too many parts")),
    };
    Ok((catalog.to_lowercase(), schema.to_ascii_lowercase()))
}
fn table_name(name: &ObjectName, current: Option<&str>, database: &str) -> Result<TableIdentity> {
    let Some((table, scope)) = name.parts.split_last() else {
        return Err(Show::TableNotFound.into_command("Table name must be specified"));
    };
    let (catalog, namespace) = if scope.is_empty() {
        let catalog = current
            .ok_or_else(|| Show::MissingCatalog.into_command("Catalog must be specified"))?;
        if database.is_empty() {
            return Err(Show::MissingSchema.into_command("Schema must be specified"));
        }
        (catalog.to_lowercase(), database.to_ascii_lowercase())
    } else {
        schema_name(scope, current)?
    };
    Ok(TableIdentity {
        catalog,
        namespace,
        table: table.to_ascii_lowercase(),
    })
}

fn pin(
    executor: &CatalogCommandExecutor,
    name: &str,
    missing: impl FnOnce() -> CommandError,
) -> Result<ConnectorControlPlanningPin> {
    let name = CatalogName::parse(name).map_err(|e| e.to_string())?;
    executor.acquire_command_binding(&name)?.ok_or_else(missing)
}

async fn authorize(access: &StatementAccess, catalog: &str, action: CatalogAction) -> Result<()> {
    access
        .check_catalog(catalog, action)
        .await
        .map_err(|e| SqlCompileError::access(e, novarocks_sql_parser::SYNTHETIC).into())
}

type Render = Box<dyn FnOnce() -> Result<String> + Send>;

async fn schema(
    executor: &CatalogCommandExecutor,
    access: &StatementAccess,
    context: &ConnectorRequestContext,
    catalog: String,
    name: String,
) -> Result<Render> {
    let missing =
        || Show::SchemaNotFound.into_command(format!("Schema '{catalog}.{name}' does not exist"));
    crate::resolver::require_external_target(&catalog, &name)?;
    let pin = pin(executor, &catalog, missing)?;
    let request = ConnectorNamespaceRequest {
        namespace: ConnectorNamespaceIdentity {
            catalog_name: pin.binding().descriptor().catalog_name.clone(),
            namespace: Arc::from(name.as_str()),
        },
        context: context_for_planning_pin_typed(&pin, context.clone()).map_err(connector)?,
    };
    let metadata = pin.binding().metadata();
    if !metadata
        .namespace_exists_async(request.clone())
        .await
        .map_err(connector)?
    {
        return Err(missing());
    }
    authorize(
        access,
        &catalog,
        CatalogAction::ShowCreateSchema(name.clone()),
    )
    .await?;
    let definition = metadata.schema_definition(request).await.map_err(|error| {
        if error.kind() == ConnectorErrorKind::NotFound {
            missing()
        } else {
            connector(error)
        }
    })?;
    Ok(Box::new(move || {
        render_schema(&catalog, &name, definition).map_err(Into::into)
    }))
}

async fn table(
    executor: &CatalogCommandExecutor,
    access: &StatementAccess,
    context: &ConnectorRequestContext,
    name: TableIdentity,
) -> Result<Render> {
    crate::resolver::require_external_target(&name.catalog, &name.namespace)?;
    let initial = pin(executor, &name.catalog, || {
        Show::TableNotFound.into_command(format!(
            "Table '{}.{}.{}' does not exist",
            name.catalog, name.namespace, name.table
        ))
    })?;
    let app = executor
        .catalog_application
        .as_deref()
        .ok_or_else(|| CommandError::new(CommandErrorKind::Failed, "Missing catalog service"))?;
    let target = redirected_show_pin(
        app,
        executor.connector_control.as_ref(),
        context,
        &initial,
        &name,
    )
    .await?;
    let redirected = target.is_some();
    let pin = target.unwrap_or(initial);
    let catalog = pin.binding().descriptor().catalog_name.clone();
    let identity = ConnectorTableIdentity {
        catalog_name: catalog.clone(),
        namespace: Arc::from(name.namespace.as_str()),
        table: Arc::from(name.table.as_str()),
    };
    let context = context_for_planning_pin_typed(&pin, context.clone()).map_err(connector)?;
    let loaded = load_coordinator_table_async(
        pin.binding().metadata().as_ref(),
        ConnectorTableRequest {
            table: identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        },
    )
    .await
    .map_err(|error| match error.kind() {
        ConnectorErrorKind::NotFound if redirected => {
            CommandError::from(crate::query_materializer::redirection::missing(
                novarocks_sql::compiler::CatalogRelationMissingKind::Table,
            ))
        }
        ConnectorErrorKind::NotFound => Show::TableNotFound.into_command(format!(
            "Table '{}.{}.{}' does not exist",
            name.catalog, name.namespace, name.table
        )),
        _ => connector(error),
    })?;
    if loaded.identity != identity || loaded.table.owner() != &catalog {
        return Err(CommandError::new(
            CommandErrorKind::Failed,
            "SHOW CREATE TABLE received metadata for another table",
        ));
    }
    authorize(
        access,
        catalog.as_str(),
        CatalogAction::ShowCreateTable(TableName::new(name.namespace, name.table)),
    )
    .await?;
    Ok(Box::new(move || {
        let definition = pin
            .binding()
            .metadata()
            .table_declaration(&loaded, &context)
            .map_err(connector)?;
        render_table(&loaded, definition).map_err(Into::into)
    }))
}

pub(crate) fn execute(
    target: Target,
    catalog: CatalogCommandExecutor,
    executor: DispatchExecutor,
    policy: Arc<dyn SystemAccessControl>,
    request: RequestContext,
    command: CommandContext,
) -> CommandFuture {
    Box::pin(async move {
        let context = command.connector_context();
        let OperationIdentity::Statement(subject) = context.identity() else {
            return Err(CommandError::new(
                CommandErrorKind::Failed,
                "SHOW CREATE requires a statement identity",
            ));
        };
        let access = StatementAccess {
            subject: subject.clone(),
            policy,
        };
        let session = request.session();
        let current = session.current_catalog();
        let cancellation = request.execution().cancellation().clone();
        let (label, render) = tokio::select! {
            biased;
            _=cancellation.cancelled()=>return Err(CommandError::new(CommandErrorKind::Cancelled,"SHOW CREATE was cancelled")),
            result=async{
                match target{
                    Target::Schema(name)=>{
                        let (catalog_name,schema_name)=schema_name(&name.parts,current)?;
                        schema(&catalog,&access,context,catalog_name,schema_name).await.map(|render|("Create Schema",render))
                    }
                    Target::Table(name)=>{
                        let name=table_name(&name,current,session.current_database())?;
                        table(&catalog,&access,context,name).await.map(|render|("Create Table",render))
                    }
                }
            }=>result?,
        };
        run_product_command(
            executor,
            request,
            command,
            move |request, _| -> Result<StatementResult> {
                let sql = render()?;
                let output = local_command_producer(request)
                    .map_err(procedure_command_error)?
                    .text_row(&[(label, &sql)])
                    .map_err(procedure_command_error)?;
                Ok(StatementResult::Local(output, None))
            },
        )
        .await
        .map_err(SynchronousCommandFailure::into_command_error)
    })
}
