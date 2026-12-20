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

//! The first observation of each required Task fact for an original statement.

use super::{
    MAX_BINDING_BYTES, StatementExecutionBinding, invalid, publish_private_record,
    read_private_record,
};
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_execution_types::{StageId, TaskId, TaskState};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskObservationKind {
    HeaderApplied,
    HeaderIdempotent,
    TerminalRetained,
    AbortApplied,
    StreamRecovered,
}

impl TaskObservationKind {
    fn path(self, binding_path: &Path) -> PathBuf {
        binding_path.with_extension(match self {
            Self::HeaderApplied => "header-applied.json",
            Self::HeaderIdempotent => "header-idempotent.json",
            Self::TerminalRetained => "terminal-retained.json",
            Self::AbortApplied => "abort-applied.json",
            Self::StreamRecovered => "stream-recovered.json",
        })
    }

    pub fn read_private(self, binding_path: &Path) -> io::Result<TaskObservationRecord> {
        let record: TaskObservationRecord =
            serde_json::from_slice(&read_private_record(&self.path(binding_path))?)
                .map_err(|_| invalid("invalid private Task observation"))?;
        record.validate()?;
        if record.fact.kind() != self {
            return Err(invalid("Task observation names another event"));
        }
        Ok(record)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskObservationFact {
    HeaderApplied {
        coordinator: String,
    },
    HeaderIdempotent {
        coordinator: String,
    },
    TerminalRetained {
        stage: u32,
        task: u32,
        state: String,
    },
    AbortApplied {
        coordinator: String,
    },
    StreamRecovered {
        coordinator: String,
        dropped_generation: u64,
        generation: u64,
    },
}

impl TaskObservationFact {
    pub fn kind(&self) -> TaskObservationKind {
        match self {
            Self::HeaderApplied { .. } => TaskObservationKind::HeaderApplied,
            Self::HeaderIdempotent { .. } => TaskObservationKind::HeaderIdempotent,
            Self::TerminalRetained { .. } => TaskObservationKind::TerminalRetained,
            Self::AbortApplied { .. } => TaskObservationKind::AbortApplied,
            Self::StreamRecovered { .. } => TaskObservationKind::StreamRecovered,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskObservationRecord {
    pub binding: StatementExecutionBinding,
    pub grant_id: String,
    pub launch_id: String,
    pub fact: TaskObservationFact,
}

impl TaskObservationRecord {
    fn validate(&self) -> io::Result<()> {
        use TaskObservationFact::*;
        self.binding.validate()?;
        if self.grant_id.is_empty() || self.launch_id.is_empty() {
            return Err(invalid("Task observation lacks its grant or launch"));
        }
        let coordinator = match &self.fact {
            TerminalRetained { stage, task, state } => {
                StageId::new(*stage).map_err(|_| invalid("invalid observed stage"))?;
                TaskId::new(*task).map_err(|_| invalid("invalid observed Task"))?;
                if ![
                    TaskState::Finished,
                    TaskState::Canceled,
                    TaskState::Failed,
                    TaskState::Aborted,
                ]
                .iter()
                .any(|terminal| terminal.as_str() == state.as_str())
                {
                    return Err(invalid("retained Task observation must be terminal"));
                }
                return Ok(());
            }
            StreamRecovered {
                coordinator,
                dropped_generation,
                generation,
            } => {
                if *dropped_generation == 0 || generation <= dropped_generation {
                    return Err(invalid("status recovery requires a successor generation"));
                }
                coordinator
            }
            HeaderApplied { coordinator }
            | HeaderIdempotent { coordinator }
            | AbortApplied { coordinator } => coordinator,
        };
        coordinator
            .parse::<CoordinatorProcessId>()
            .map_err(|_| invalid("invalid Task observation coordinator"))?;
        Ok(())
    }

    pub fn write_private(&self, binding_path: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| invalid("encode Task observation"))?;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(invalid(
                "Task observation exceeds private record byte bound",
            ));
        }
        publish_private_record(&self.fact.kind().path(binding_path), &bytes)
    }
}
