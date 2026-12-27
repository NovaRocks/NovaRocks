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

use crate::planning_cpu::ReadRewriteInput;
use std::sync::Arc;
pub struct MvRewriteStatementTarget {
    actual_statement: crate::session_control::StatementToken,
    nominated_statement: crate::session_control::StatementToken,
    run_token: String,
}

impl MvRewriteStatementTarget {
    pub fn actual(&self) -> crate::session_control::StatementToken {
        self.actual_statement
    }
    pub fn nominated(&self) -> crate::session_control::StatementToken {
        self.nominated_statement
    }
    pub fn run_token(&self) -> &str {
        &self.run_token
    }
    pub fn new(
        actual_statement: crate::session_control::StatementToken,
        nominated_statement: crate::session_control::StatementToken,
        run_token: String,
    ) -> Result<Self, String> {
        if actual_statement != nominated_statement || run_token.is_empty() {
            return Err(
                "MV rewrite nomination does not match the actual statement generation".into(),
            );
        }
        Ok(Self {
            actual_statement,
            nominated_statement,
            run_token,
        })
    }
}

pub trait RewriteObserver: Send + Sync {
    fn observe(
        self: Arc<Self>,
        catalog: Option<String>,
        database: String,
        query: novarocks_sql_parser::ast::Query,
        target: MvRewriteStatementTarget,
        cancellation: crate::cancellation::QueryCancellationView,
    ) -> Arc<dyn ReadRewriteInput>;
}
