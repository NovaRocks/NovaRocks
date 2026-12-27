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
use crate::cancellation::deadlines::StatementContext;
use crate::statement_error::StatementError;
use novarocks_query_results::ResultWindowAlias;
use std::sync::Arc;

pub struct ConnectorBlockingIoAdmission {
    statement: StatementContext,
    window: Option<ResultWindowAlias>,
}

impl ConnectorBlockingIoResponsibility {
    pub fn request(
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
    pub fn take(&mut self) -> Result<ConnectorBlockingIoResponsibility, StatementError> {
        let window = self.window.take().ok_or(StatementError::Released)?;
        ConnectorBlockingIoResponsibility::admit(&self.statement, &window)
    }
}

/// A retained I/O input keeps its exact statement and window through the
/// original worker exit, even when its caller has stopped waiting.
pub struct ConnectorBlockingIoResponsibility(Arc<ResponsibilityCell>);

struct ResponsibilityCell {
    statement: StatementContext,
    window: ResultWindowAlias,
}

impl ConnectorBlockingIoResponsibility {
    pub fn admit(
        scope: &StatementContext,
        window: &ResultWindowAlias,
    ) -> Result<Self, StatementError> {
        if !window.belongs_to(scope.results()) {
            return Err(StatementError::Conflict);
        }
        scope.check()?;
        Ok(Self(Arc::new(ResponsibilityCell {
            statement: scope.clone(),
            window: window.clone(),
        })))
    }

    pub fn scope(&self) -> Result<StatementContext, StatementError> {
        Ok(self.0.statement.clone())
    }
    pub fn window(&self) -> Result<ResultWindowAlias, StatementError> {
        Ok(self.0.window.clone())
    }
    /// Fixed backing alias, retained after all other fields of an enclosing
    /// source/result have been destroyed. It cannot authorize another job.
    pub fn retain_backing(&self) -> ConnectorBlockingIoBacking {
        ConnectorBlockingIoBacking(Arc::clone(&self.0))
    }

    pub fn join_pin(&self) -> ConnectorBlockingIoJoinPin {
        ConnectorBlockingIoJoinPin(self.0.clone())
    }
}

#[derive(Clone)]
pub struct ConnectorBlockingIoBacking(Arc<ResponsibilityCell>);
impl ConnectorBlockingIoBacking {
    pub fn check(&self) -> Result<(), StatementError> {
        self.0.statement.check()
    }
}

/// Held in the stable job header until the original join or withdrawal.
pub struct ConnectorBlockingIoJoinPin(Arc<ResponsibilityCell>);
impl ConnectorBlockingIoJoinPin {
    pub fn retain_backing(&self) -> ConnectorBlockingIoBacking {
        ConnectorBlockingIoBacking(Arc::clone(&self.0))
    }
    pub fn joined(self) {
        drop(self.0)
    }
}
