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

use novarocks_execution_types::{OperatorStats, TaskOutputFacts, TaskResourceFacts};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TerminalIntent {
    SuccessfulProduction {
        completed_output: Option<TaskOutputFacts>,
    },
    FinishExistingTermination {
        output: Option<TaskOutputFacts>,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalStatistics {
    pub statistics: Vec<OperatorStats>,
    pub truncated: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionOutcome {
    pub intent: TerminalIntent,
    /// The actual receiver author validated every frozen stream's close rule.
    /// A terminal status alone does not establish stream closure.
    pub normal_close_validated: bool,
    /// Positive output-responsibility exit, independent of physical runtime exit.
    pub output_released: bool,
    pub final_statistics: Option<TerminalStatistics>,
    pub final_split_progress: novarocks_execution_types::SplitProgressSnapshot,
    pub final_memory: Option<TaskResourceFacts>,
}
