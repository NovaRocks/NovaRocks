// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Table property and LIKE declaration preparation on the original planning CPU.

use super::table_mutation_action::PreparedTableMutationInput;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationRequest, ConnectorTableMetadata,
};
use novarocks_connector_types::{ConnectorMutationOperationId, LocalConnectorBindingKey};
use novarocks_connector_types::{CreatePolicy, DdlPropertyValue};
use novarocks_query::preparation::property_cpu_context::PropertyCpuContext;
use novarocks_query::{
    api::{CatalogTablePropertyBinding, CommandContext},
    session_error::{QueryServiceError, QueryServiceErrorKind},
    sql::property_evaluation::table::{
        prepare_trino_create_table, prepare_trino_set_table_properties,
    },
};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use novarocks_sql::{
    compiler::SqlCompileControl,
    semantic::{TableColumnDef, command::CreateTableSqlCommand},
};
use novarocks_sql_parser::ast::{AstVec, StatementProperty, TrinoCreateTable};
use std::sync::Arc;

pub(crate) enum TrinoTablePropertySyntax {
    Create(TrinoCreateTable),
    Set(AstVec<StatementProperty>),
}

pub(crate) struct TrinoTablePropertyCpuInput {
    pub(crate) replacement: Option<novarocks_connector_api::connector::ConnectorReplacementTarget>,
    pub(crate) source: Arc<str>,
    pub(crate) syntax: TrinoTablePropertySyntax,
    pub(crate) binding: CatalogTablePropertyBinding,
    pub(crate) command: CommandContext,
    pub(crate) context: PropertyCpuContext,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Move the prepared mutation from the boxed CPU result into the original table action without another allocation."
)]
pub(crate) enum TrinoTablePropertyOutput {
    Mutation(PreparedTableMutationInput),
    Like(Box<PreparedTrinoTableLike>),
}

pub(crate) struct PreparedTrinoTableLike {
    replacement: Option<novarocks_connector_api::connector::ConnectorReplacementTarget>,
    pub(crate) table: CreateTableSqlCommand,
    expanded: Vec<Vec<TableColumnDef>>,
    binding: CatalogTablePropertyBinding,
    command: CommandContext,
}

impl PreparedTrinoTableLike {
    pub(crate) fn next(&self) -> &novarocks_sql::semantic::command::LikeSource {
        &self.table.likes[self.expanded.len()]
    }

    pub(crate) fn append(
        mut self: Box<Self>,
        columns: Vec<TableColumnDef>,
        inherited: Vec<(String, DdlPropertyValue)>,
    ) -> Result<TrinoTablePropertyOutput, QueryServiceError> {
        if self.next().including_properties {
            merge_like_properties(
                &mut self.table.properties,
                &self.table.specified_properties,
                inherited,
            );
        }
        self.expanded.push(columns);
        if self.expanded.len() < self.table.likes.len() {
            return Ok(TrinoTablePropertyOutput::Like(self));
        }
        let explicit = crate::statement::lower_semantic_create_table_columns(&self.table.columns)
            .map_err(column_lowering_error)?;
        let mut explicit = explicit.into_iter();
        let mut previous = 0;
        let mut columns = Vec::new();
        for (source, group) in self.table.likes.iter().zip(self.expanded) {
            columns.extend(explicit.by_ref().take(source.after_columns - previous));
            columns.extend(group);
            previous = source.after_columns;
        }
        columns.extend(explicit);
        let mut names = std::collections::BTreeSet::new();
        for column in &columns {
            if !names.insert(column.name.to_lowercase()) {
                let error = novarocks_sql::analyze_error::AnalyzeError::duplicate_column_name(
                    format!("Column name '{}' specified more than once", column.name),
                    None,
                );
                return Err(QueryServiceError::from_user_error(
                    error.to_user_error(None),
                ));
            }
        }
        freeze_create(
            self.binding,
            self.command,
            self.table,
            columns,
            self.replacement,
        )
        .map(TrinoTablePropertyOutput::Mutation)
    }
}

// Trino evaluates target defaults first. Only an explicitly named, non-null
// target value overrides a public source property, including for DEFAULT.
fn merge_like_properties(
    properties: &mut Vec<(String, DdlPropertyValue)>,
    specified: &std::collections::BTreeSet<String>,
    inherited: Vec<(String, DdlPropertyValue)>,
) {
    for (name, value) in inherited {
        if let Some((_, target)) = properties.iter_mut().find(|(key, _)| key == &name) {
            if !specified.contains(&name) || matches!(target, DdlPropertyValue::Null) {
                *target = value;
            }
        } else {
            properties.push((name, value));
        }
    }
}

impl TrinoTablePropertyCpuInput {
    pub(crate) fn run(self) -> Result<TrinoTablePropertyOutput, QueryServiceError> {
        let Self {
            source,
            replacement,
            syntax,
            binding,
            command,
            context,
        } = self;
        verify_original_scope(&context, &command)?;
        let mut constants = context.constant_port();
        match syntax {
            TrinoTablePropertySyntax::Create(statement) => {
                let table = prepare_trino_create_table(
                    &source,
                    &statement,
                    binding.mutation(),
                    &mut constants,
                    &context.control,
                )?;
                if binding.mutation().direct_ddl()
                    && table
                        .columns
                        .iter()
                        .any(|c| c.comment.is_some() || c.default.is_some())
                {
                    return Err(QueryServiceError::new(
                        QueryServiceErrorKind::Unsupported,
                        "MySQL CREATE TABLE does not support column comments or defaults",
                    ));
                }
                if !table.likes.is_empty() {
                    return Ok(TrinoTablePropertyOutput::Like(Box::new(
                        PreparedTrinoTableLike {
                            replacement,
                            expanded: Vec::new(),
                            table,
                            binding,
                            command,
                        },
                    )));
                }
                let columns = crate::statement::lower_semantic_create_table_columns(&table.columns)
                    .map_err(column_lowering_error)?;
                freeze_create(binding, command, table, columns, replacement)
                    .map(TrinoTablePropertyOutput::Mutation)
            }
            TrinoTablePropertySyntax::Set(properties) => {
                let operation = prepare_trino_set_table_properties(
                    &source,
                    &properties,
                    &binding,
                    &mut constants,
                    &context.control,
                )?;
                freeze_mutation(binding, command, operation).map(TrinoTablePropertyOutput::Mutation)
            }
        }
    }
}

fn verify_original_scope(
    context: &PropertyCpuContext,
    command: &CommandContext,
) -> Result<(), QueryServiceError> {
    let command_window = command
        .result_window_alias()
        .ok_or_else(|| internal("table property CPU has no original command window"))?;
    if !context.window.belongs_to(context.scope.results())
        || !context.window.belongs_to(command.scope().results())
        || !context.window.shares_capacity_with(&command_window)
    {
        return Err(internal(
            "table property CPU differs from its original command Root/window",
        ));
    }
    Ok(())
}

fn freeze_create(
    binding: CatalogTablePropertyBinding,
    command: CommandContext,
    prepared: CreateTableSqlCommand,
    columns: Vec<TableColumnDef>,
    replacement: Option<novarocks_connector_api::connector::ConnectorReplacementTarget>,
) -> Result<PreparedTableMutationInput, QueryServiceError> {
    let columns = columns
        .iter()
        .map(crate::statement::connector_column)
        .collect::<Result<Vec<_>, _>>()
        .map_err(column_lowering_error)?;
    let operation = ConnectorCatalogMutationOperation::CreateTable {
        table: binding.table().clone(),
        columns,
        comment: prepared.comment.map(Arc::from),
        properties: prepared
            .properties
            .into_iter()
            .map(|(name, value)| (Arc::from(name), value))
            .collect(),
        policy: match prepared.policy {
            novarocks_connector_types::CreateOrReplacePolicy::NoOpIfExists => {
                CreatePolicy::NoOpIfExists
            }
            novarocks_connector_types::CreateOrReplacePolicy::FailIfExists => {
                CreatePolicy::FailIfExists
            }
            novarocks_connector_types::CreateOrReplacePolicy::ReplaceIfExists => {
                if replacement.is_none() {
                    return Err(internal("Replacement requires a bound target"));
                }
                CreatePolicy::FailIfExists
            }
        },
        replacement,
    };
    freeze_mutation(binding, command, operation)
}

fn freeze_mutation(
    binding: CatalogTablePropertyBinding,
    command: CommandContext,
    operation: ConnectorCatalogMutationOperation,
) -> Result<PreparedTableMutationInput, QueryServiceError> {
    let request = ConnectorCatalogMutationRequest {
        operation_id: ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes()),
        target: LocalConnectorBindingKey {
            catalog_name: binding.mutation().descriptor().catalog_name.clone(),
            incarnation: binding.planning().binding().incarnation(),
        },
        operation,
        context: command.connector_context().clone(),
    };
    // Keep the execution copy on the actual planning CPU.
    PreparedTableMutationInput::try_new(binding, request)
        .map_err(novarocks_query::command_result::product_command_service_error)
}

pub(crate) struct LikeColumnsCpuInput {
    pub(crate) metadata: ConnectorTableMetadata,
    pub(crate) control: SqlCompileControl,
}
impl LikeColumnsCpuInput {
    pub(crate) fn run(self) -> Result<Vec<TableColumnDef>, QueryServiceError> {
        self.control
            .checkpoint(CompilePhase::Validate, 1)
            .map_err(QueryServiceError::from_compile_control)?;
        let source = crate::connector::sql_columns_from_connector_metadata(&self.metadata)
            .map_err(column_lowering_error)?;
        let comments = self
            .metadata
            .definition_facts
            .columns()
            .iter()
            .filter_map(|column| {
                let name = self
                    .metadata
                    .schema()
                    .field(column.field_ordinal() as usize)
                    .name();
                column.comment().map(|comment| (name.as_str(), comment))
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut columns = Vec::with_capacity(source.len());
        for column in &source {
            self.control
                .checkpoint(CompilePhase::Validate, 1)
                .map_err(QueryServiceError::from_compile_control)?;
            let mut copied =
                crate::command::create_like_column(column).map_err(column_lowering_error)?;
            copied.comment = comments
                .get(column.name.as_str())
                .map(|value| (*value).to_owned());
            columns.push(copied);
        }
        Ok(columns)
    }
}
fn internal(message: &'static str) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message)
}
fn column_lowering_error(error: String) -> QueryServiceError {
    // Preserve the old column/default author's actual command presentation.
    novarocks_query::command_result::product_command_service_error(error.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_catalog_types::schema::SqlType;
    use novarocks_sql::semantic::command::TableColumnSqlCommand;
    use novarocks_sql::semantic::{DefaultLiteral, command::CommandLiteral};

    #[test]
    fn like_inherits_unspecified_and_null_defaults_but_respects_explicit_values() {
        use DdlPropertyValue::{Integer, Null, Varchar};
        let mut properties = vec![
            ("format".into(), Varchar("PARQUET".into())),
            ("location".into(), Null),
            ("format_version".into(), Integer(2)),
        ];
        let specified = ["location".into(), "format_version".into()].into();
        merge_like_properties(
            &mut properties,
            &specified,
            vec![
                ("format".into(), Varchar("ORC".into())),
                ("location".into(), Varchar("s3://example/source".into())),
                ("format_version".into(), Integer(3)),
            ],
        );
        assert_eq!(properties[0].1, Varchar("ORC".into()));
        assert_eq!(properties[1].1, Varchar("s3://example/source".into()));
        assert_eq!(properties[2].1, Integer(2));
    }

    #[test]
    fn ordinary_port_keeps_real_default_type_value_and_declared_nullability() {
        let columns = [
            TableColumnSqlCommand {
                name: "id".into(),
                data_type: SqlType::BigInt,
                nullable: Some(false),
                default: Some(CommandLiteral::Number("7".into())),
                comment: None,
            },
            TableColumnSqlCommand {
                name: "amount".into(),
                data_type: SqlType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                nullable: None,
                default: Some(CommandLiteral::String("12.30".into())),
                comment: None,
            },
        ];
        let prepared = crate::statement::lower_semantic_create_table_columns(&columns).unwrap();
        assert_eq!(
            prepared,
            vec![
                TableColumnDef {
                    comment: None,
                    name: "id".into(),
                    data_type: SqlType::BigInt,
                    nullable: false,
                    default: Some(DefaultLiteral::Int(7))
                },
                TableColumnDef {
                    comment: None,
                    name: "amount".into(),
                    data_type: SqlType::Decimal {
                        precision: 10,
                        scale: 2
                    },
                    nullable: true,
                    default: Some(DefaultLiteral::Decimal {
                        unscaled: 1230,
                        scale: 2
                    })
                },
            ]
        );
    }
    #[test]
    fn failed_original_default_does_not_publish_a_partial_column_vector() {
        let columns = [
            TableColumnSqlCommand {
                name: "valid".into(),
                data_type: SqlType::BigInt,
                nullable: Some(false),
                default: Some(CommandLiteral::Number("3".into())),
                comment: None,
            },
            TableColumnSqlCommand {
                name: "bad".into(),
                data_type: SqlType::Int,
                nullable: Some(false),
                default: Some(CommandLiteral::String("bad".into())),
                comment: None,
            },
        ];
        let actual = crate::statement::lower_semantic_create_table_columns(&columns)
            .map_err(column_lowering_error)
            .unwrap_err();
        assert_eq!(actual.kind(), QueryServiceErrorKind::Internal);
        assert!(
            actual
                .message()
                .starts_with("invalid integer DEFAULT `bad`:")
        );
    }
}
