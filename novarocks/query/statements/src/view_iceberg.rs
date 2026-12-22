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

use std::error::Error;

use crate::api::{CommandError, StatementExternalEffectDisposition};
use crate::sql::dml_admission::DmlAdmissionError;
use crate::view::{
    CreateExternalViewRequest, PreparedViewTransfer, ViewEngine, ViewRequestContext, ViewTarget,
    errors::{already_exists, invoker_transfer, missing_view, view_conflict},
};
use novarocks_connector_api::connector::{
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorObjectKind, DropPolicy};
use novarocks_sql_parser::{Span, ast::TrinoDropView};

pub(crate) fn publish_external_view(
    engine: &dyn ViewEngine,
    request: CreateExternalViewRequest,
    source: &str,
    span: novarocks_sql_parser::Span,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), crate::api::CommandError> {
    let name = request.target.qualified_name();
    let operation = if request.or_replace {
        ViewMutation::Replace
    } else {
        ViewMutation::Create
    };
    engine
        .create_external_view(request, context)
        .map_err(|error| present_view_mutation_error(error, operation, &name, source, span))
}

pub(crate) fn publish_transfer(
    engine: &dyn ViewEngine,
    prepared: PreparedViewTransfer,
    source: &str,
    context: &ConnectorRequestContext,
) -> Result<(), CommandError> {
    engine
        .set_view_owner(
            &prepared.target,
            prepared.expected_uuid,
            &prepared.owner,
            context,
        )
        .map_err(|error| {
            present_view_mutation_error(
                error,
                ViewMutation::Transfer,
                &prepared.target.qualified_name(),
                source,
                prepared.span,
            )
        })
}

pub(crate) fn drop_external_view(
    engine: &dyn ViewEngine,
    target: &ViewTarget,
    source: &str,
    statement: &TrinoDropView,
    context: ViewRequestContext<'_>,
) -> Result<(), crate::api::CommandError> {
    let connector_context = context
        .connector_context
        .ok_or_else(|| "external view mutation requires connector request context".to_string())?;
    engine
        .drop_external_view(
            target,
            connector_context,
            if statement.exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
        )
        .map_err(|error| {
            present_view_mutation_error(
                error,
                ViewMutation::Drop,
                &target.qualified_name(),
                source,
                statement.span,
            )
        })
}

enum ViewMutation {
    Create,
    Replace,
    Drop,
    Transfer,
}

fn present_view_mutation_error(
    error: CommandError,
    operation: ViewMutation,
    name: &str,
    source: &str,
    span: Span,
) -> CommandError {
    let disposition = error.external_effect_disposition();
    if disposition != Some(StatementExternalEffectDisposition::KnownUncommitted) {
        return error;
    }
    let Some(cause) = error.failure_cause() else {
        return error;
    };
    let mut source_error: &(dyn Error + 'static) = cause;
    let failure = loop {
        if let Some(failure) = source_error.downcast_ref::<ConnectorMutationFailure>() {
            break failure;
        }
        let Some(next) = source_error.source() else {
            return error;
        };
        source_error = next;
    };
    let user = match (operation, failure.kind(), failure.existing_object()) {
        (ViewMutation::Create | ViewMutation::Replace, ConnectorMutationFailureKind::AlreadyExists, Some(kind)) => {
            let label = match kind {
                ConnectorObjectKind::Table => "Table",
                ConnectorObjectKind::View => "View",
                ConnectorObjectKind::MaterializedView { .. } => "Materialized view",
            };
            already_exists(name, label, source, span)
        }
        (
            ViewMutation::Drop,
            ConnectorMutationFailureKind::InvalidRequest,
            Some(ConnectorObjectKind::MaterializedView { .. }),
        ) => DmlAdmissionError::MaterializedViewTarget.to_user_error(source, span, format!(
                "View '{name}' does not exist, but a materialized view with that name exists. Did you mean DROP MATERIALIZED VIEW {name}?"
            )),
        (ViewMutation::Transfer, ConnectorMutationFailureKind::Unsupported, _) => invoker_transfer(source, span),
        (ViewMutation::Transfer, ConnectorMutationFailureKind::NotFound, _) => missing_view(name, source, span),
        (ViewMutation::Transfer | ViewMutation::Replace, ConnectorMutationFailureKind::Conflict, _) => {
            return view_conflict(name, Some(cause.clone()))
                .with_compile_control(error.compile_control_error())
                .with_external_effect_disposition(disposition);
        }
        _ => return error,
    };
    CommandError::from_user_error_with_cause(user, cause.clone())
        .with_compile_control(error.compile_control_error())
        .with_external_effect_disposition(disposition)
}
