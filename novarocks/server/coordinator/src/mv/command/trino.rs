// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationSession, ConnectorControlPlanningPin,
};
use novarocks_connector_types::{ConnectorError, ConnectorProviderBindingKey};
use novarocks_failure_types::SharedFailureCause;
use novarocks_mv::repository::InitialMvRefreshConfiguration;
use novarocks_query::{
    session_error::{QueryServiceError, QueryServiceErrorKind},
    sql::{
        property_admit::DdlPropertyScope,
        property_evaluation::{
            DdlPropertyAssignment, DdlPropertyAssignmentValue, DdlPropertyConstantPort,
            DdlPropertyEvaluationMode, DdlPropertyNamePolicy, EvaluatedDdlProperty,
            evaluate_ddl_properties_with_name_policy,
        },
        trino_admission::unsupported_statement,
    },
};
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::ast::{ObjectName, StatementProperty, TrinoCreateMaterializedView};

use crate::mv::domain::application::MvCreateStorage;
use crate::mv::domain::refresh::target::{IcebergMvTarget, resolve_refresh_target};

pub(crate) struct TrinoMvPropertyPreparation<'a> {
    pub(crate) source: &'a str,
    pub(crate) current_catalog: Option<&'a str>,
    pub(crate) current_database: &'a str,
    pub(crate) planning: &'a ConnectorControlPlanningPin,
    pub(crate) port: &'a mut dyn DdlPropertyConstantPort,
    pub(crate) control: &'a dyn PureCompileControl,
}

impl TrinoMvPropertyPreparation<'_> {
    pub(crate) fn create(
        &mut self,
        statement: TrinoCreateMaterializedView,
        policy: novarocks_query::sql::trino_admission::TrinoMvPolicy,
    ) -> Result<MvCreateStatement, QueryServiceError> {
        let (_, target, binding) = self.target(&statement.name)?;
        let storage = self.evaluate(&statement.properties, DdlPropertyEvaluationMode::Create)?;
        let properties = storage
            .into_iter()
            .map(|property| {
                let value = match property.change {
                    DdlPropertyChange::Set(value) | DdlPropertyChange::Reset(value) => value,
                };
                (Arc::from(property.name), value)
            })
            .collect::<Vec<_>>();
        let select_sql = create_query_source(self.source, &statement)?.to_owned();
        Ok(MvCreateStatement {
            if_not_exists: statement.not_exists,
            replace: statement.replace,
            comment: statement.comment,
            policy,
            refresh: InitialMvRefreshConfiguration::default(),
            select_sql,
            select_query: statement.query,
            storage: MvCreateStorage {
                target,
                binding,
                properties: properties.into(),
            },
        })
    }

    pub(crate) fn alter(
        &mut self,
        name: ObjectName,
        properties: novarocks_sql_parser::ast::AstVec<StatementProperty>,
    ) -> Result<(novarocks_sql::planning::mv::SqlMvTarget, MvAlterStatement), QueryServiceError>
    {
        let (name_parts, target, owner) = self.target(&name)?;
        let storage = self.evaluate(&properties, DdlPropertyEvaluationMode::Alter)?;
        let action = MvAlterAction::Storage {
            owner,
            properties: frozen_storage_changes(storage),
        };
        let target = novarocks_sql::planning::mv::SqlMvTarget {
            catalog: Some(target.catalog),
            database: target.namespace,
            name: target.table,
        };
        Ok((target, MvAlterStatement { name_parts, action }))
    }

    fn target(
        &self,
        name: &ObjectName,
    ) -> Result<(Vec<String>, IcebergMvTarget, ConnectorProviderBindingKey), QueryServiceError>
    {
        let (parts, target) =
            resolve_trino_target(name, self.current_catalog, self.current_database)?;
        let binding = self.planning.binding();
        if binding.descriptor().instance_id.as_str() != target.catalog {
            return Err(invariant(
                "Materialized view property scope names a different catalog",
            ));
        }
        if binding.descriptor().provider_id.as_str() != "iceberg" {
            return Err(unsupported_statement(
                self.source,
                name.span,
                "Materialized view storage in this catalog",
            ));
        }
        let owner = ConnectorProviderBindingKey {
            instance_id: binding.descriptor().instance_id.clone(),
            incarnation: binding.incarnation(),
        };
        Ok((parts, target, owner))
    }

    fn evaluate(
        &mut self,
        properties: &[StatementProperty],
        mode: DdlPropertyEvaluationMode,
    ) -> Result<Vec<EvaluatedDdlProperty>, QueryServiceError> {
        let mutation = self
            .planning
            .derive_mutation_lease()
            .map_err(provider_error)?;
        let declarations = match mode {
            DdlPropertyEvaluationMode::Create => self
                .planning
                .derive_staged_create_lease()
                .and_then(|staged| staged.mv_storage_property_declarations()),
            DdlPropertyEvaluationMode::Alter => mutation.table_property_declarations(),
        }
        .map_err(provider_error)?;
        let assignments = properties
            .iter()
            .map(|property| DdlPropertyAssignment {
                name: &property.name.value,
                name_span: property.name.span,
                span: property.span,
                value: match &property.value {
                    Some(value) => DdlPropertyAssignmentValue::Expression(value),
                    None => DdlPropertyAssignmentValue::Default {
                        span: property.span,
                    },
                },
            })
            .collect::<Vec<_>>();
        let evaluated = evaluate_ddl_properties_with_name_policy(
            DdlPropertyScope::MaterializedView,
            mode,
            self.source,
            &declarations,
            &assignments,
            self.port,
            self.control,
            &mut StoragePropertyPolicy(&mutation),
        )?;
        Ok(evaluated.into_properties())
    }
}

pub(crate) fn create_query_source<'a>(
    source: &'a str,
    statement: &TrinoCreateMaterializedView,
) -> Result<&'a str, QueryServiceError> {
    source
        .get(statement.query.span.start()..statement.query.span.end())
        .ok_or_else(|| {
            invariant("Materialized view definition span does not belong to its SQL source")
        })
}

pub(crate) fn resolve_trino_target(
    name: &ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<(Vec<String>, IcebergMvTarget), QueryServiceError> {
    if name.parts.is_empty() {
        return Err(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "materialized view name must not be empty",
        ));
    }
    let parts: Vec<_> = name.parts.iter().map(|part| part.value.clone()).collect();
    let (catalog, local_parts) = match parts.as_slice() {
        [catalog, _, _] => (Some(catalog.as_str()), &parts[1..]),
        _ => (current_catalog, parts.as_slice()),
    };
    let target = resolve_refresh_target(catalog, current_database, local_parts)
        .map_err(|error| QueryServiceError::new(QueryServiceErrorKind::InvalidValue, error))?;
    Ok((parts, target))
}

fn frozen_storage_changes(
    properties: Vec<EvaluatedDdlProperty>,
) -> Arc<[(Arc<str>, DdlPropertyChange)]> {
    properties
        .into_iter()
        .map(|property| (Arc::from(property.name), property.change))
        .collect()
}

struct StoragePropertyPolicy<'a>(&'a ConnectorCatalogMutationSession);
impl DdlPropertyNamePolicy for StoragePropertyPolicy<'_> {
    fn check_unknown_property(&mut self, canonical: &str) -> Result<(), QueryServiceError> {
        self.0
            .check_table_property_name(canonical)
            .map_err(provider_error)
    }
}

fn invariant(message: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message)
}

fn provider_error(error: ConnectorError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(SharedFailureCause::new(error))
}
