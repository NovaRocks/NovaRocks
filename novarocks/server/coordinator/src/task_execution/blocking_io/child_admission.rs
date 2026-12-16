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

//! A scan or metadata operation creates its child only when it starts.
use super::ConnectorBlockingIoResponsibility;
use novarocks_workload_control::{ResultWindowAlias, WorkError, WorkScope};

pub(crate) struct ConnectorBlockingIoAdmission {
    parent: WorkScope,
    window: Option<ResultWindowAlias>,
}

impl ConnectorBlockingIoResponsibility {
    pub(crate) fn request(
        scope: &WorkScope,
        window: &ResultWindowAlias,
    ) -> Result<ConnectorBlockingIoAdmission, WorkError> {
        if !window.is_for_scope(scope) {
            return Err(WorkError::Conflict);
        }
        Ok(ConnectorBlockingIoAdmission {
            parent: scope.clone(),
            window: Some(window.try_clone()?),
        })
    }
}

impl ConnectorBlockingIoAdmission {
    pub(crate) fn take(&mut self) -> Result<ConnectorBlockingIoResponsibility, WorkError> {
        let window = self.window.take().ok_or(WorkError::Released)?;
        ConnectorBlockingIoResponsibility::admit(&self.parent, &window)
    }
}
