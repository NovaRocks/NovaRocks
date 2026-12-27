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

//! Retain the original input until the operation is accepted or withdrawn.
use super::ConnectorBlockingIoResponsibility;
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query::statement_error::StatementError;
use novarocks_query_results::ResultWindowAlias;

pub(crate) struct ConnectorBlockingIoAdmission {
    statement: StatementContext,
    window: Option<ResultWindowAlias>,
}

impl ConnectorBlockingIoResponsibility {
    pub(crate) fn request(
        scope: &StatementContext,
        window: &ResultWindowAlias,
    ) -> Result<ConnectorBlockingIoAdmission, StatementError> {
        if !window.belongs_to(scope.results()) {
            return Err(StatementError::Conflict);
        }
        Ok(ConnectorBlockingIoAdmission {
            statement: scope.clone(),
            window: Some(window.clone()),
        })
    }
}

impl ConnectorBlockingIoAdmission {
    pub(crate) fn take(&mut self) -> Result<ConnectorBlockingIoResponsibility, StatementError> {
        let window = self.window.take().ok_or(StatementError::Released)?;
        ConnectorBlockingIoResponsibility::admit(&self.statement, &window)
    }
}
