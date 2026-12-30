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

use super::{
    MaintenanceCommandExecutor, PreparedTableExecute,
    table_execute::{project_maintenance, session_minimum},
};
use crate::{
    MaintenanceTarget, execution::MaintenanceRequestContext,
    metadata_action::prepare_metadata_action,
};
use novarocks_query::{
    command_result::procedure_command_error,
    service::{
        command_worker::CommandWork,
        table_operation::{BoundCall, MaintenanceProcedures, ProcedureResult},
    },
};
impl MaintenanceProcedures for MaintenanceCommandExecutor {
    fn rollback(
        &self,
        selection: novarocks_query::service::table_operation::ProcedureTarget,
        snapshot_id: i64,
        request: &novarocks_query::admitted_query_context::RequestContext,
        command: &novarocks_query::api::CommandContext,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::api::CommandError,
    > {
        let session = request.session();
        let family = session
            .presentation()
            .copied()
            .ok_or("CALL requires an explicit presentation".to_owned())?;
        let target = selection.target;
        prepare_metadata_action(request, command, family, None, || {
            self.prepare_bound_metadata(
                MaintenanceRequestContext {
                    current_catalog: session.current_catalog(),
                    current_database: session.current_database(),
                },
                request.execution(),
                command.connector_context(),
                MaintenanceTarget {
                    catalog: target.catalog,
                    namespace: target.namespace,
                    table: target.table,
                },
                selection.planning,
                crate::statement::ParsedMaintenanceAction::RollbackToSnapshot {
                    snapshot_id,
                    command: true,
                },
                crate::metadata_maintenance::MetadataMaintenanceIntent::RollbackToSnapshot {
                    snapshot_id,
                },
                None,
            )
        })
    }

    fn prepare(&self, call: BoundCall<'_>) -> ProcedureResult {
        let request = call.request;
        let command = call.command;
        let selection = &call.selection;
        let family = call.family;
        let execution = request.execution();
        let mut procedure = project_maintenance(
            call.source,
            call.statement.span,
            call.bound,
            call.statement_started_at,
            call.control,
            |property| session_minimum(execution, &selection.planning, property),
        )
        .map_err(procedure_command_error)?;
        if let super::BoundMaintenanceProcedure::Optimize { options, .. } = &mut procedure
            && let Some(selection) = &call.statement.selection
        {
            options.filters = novarocks_query::sql::rewrite_filter::lower(call.source, selection)
                .map_err(procedure_command_error)?;
        }
        let context = MaintenanceRequestContext {
            current_catalog: request.session().current_catalog(),
            current_database: request.session().current_database(),
        };
        let connector = command.connector_context();

        let target = call.selection.target;
        let planning = call.selection.planning;
        #[cfg(novarocks_dev_controls)]
        let observation = call.observation;
        let target = MaintenanceTarget {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
        };
        let prepared = self.prepare_bound_maintenance(
            context,
            execution,
            connector,
            target,
            planning,
            procedure,
            family,
            None,
            #[cfg(novarocks_dev_controls)]
            observation,
        )?;
        let action = match prepared {
            PreparedTableExecute::Action(action) => action,
            PreparedTableExecute::Metadata(call) => {
                prepare_metadata_action(request, command, family, None, || Ok(*call))?
            }
        };
        Ok(Box::new(move |_| Ok(CommandWork::Action(action))))
    }
}
