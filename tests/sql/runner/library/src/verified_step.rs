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

use crate::golden::execution::render_row;
use crate::types::SqlExecutionOutcome;
use anyhow::{Context, Result, ensure};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::str::FromStr;
use std::sync::Mutex;

#[derive(Clone, Debug)]
pub(crate) struct StepSelector {
    pub(crate) suite: String,
    pub(crate) case: String,
    step: usize,
}

impl FromStr for StepSelector {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let mut parts = value.split('/');
        let (Some(suite), Some(case), Some(step), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            anyhow::bail!("expected SUITE/CASE/STEP");
        };
        ensure!(
            !suite.is_empty() && !case.is_empty(),
            "expected SUITE/CASE/STEP"
        );
        Ok(Self {
            suite: suite.into(),
            case: case.into(),
            step: step.parse().context("STEP must be a query number")?,
        })
    }
}

pub(crate) struct VerifiedStepOutput {
    selector: StepSelector,
    file: Mutex<Option<File>>,
}

impl VerifiedStepOutput {
    pub(crate) fn create(selector: StepSelector, path: &Path) -> Result<Self> {
        let mut open = OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        let file = open
            .open(path)
            .with_context(|| format!("create verified-step output {}", path.display()))?;
        Ok(Self::from_file(selector, file))
    }

    pub(super) fn from_file(selector: StepSelector, file: File) -> Self {
        Self {
            selector,
            file: Mutex::new(Some(file)),
        }
    }

    /// Called only after a complete typed golden comparison succeeds.
    pub(crate) fn notify(
        &self,
        suite: &str,
        case: &str,
        step: usize,
        outcome: Option<&SqlExecutionOutcome>,
        preview_lines: usize,
    ) -> Result<()> {
        if self.selector.suite != suite || self.selector.case != case || self.selector.step != step
        {
            return Ok(());
        }
        // A step may contain multiple statements or a runner control. Neither
        // supplies one original query identity for the whole golden comparison.
        let outcome = outcome.context("selected step has no native SQL outcome")?;
        let attempt = outcome
            .3
            .last()
            .context("selected step has no native SQL attempt")?;
        let [statement] = attempt.statements.as_slice() else {
            anyhow::bail!("selected step must have one native SQL statement");
        };
        ensure!(
            outcome.0 && attempt.succeeded && attempt.statement_count == 1 && statement.completed,
            "selected statement has no successful terminal outcome"
        );
        let result = statement
            .result
            .as_ref()
            .context("selected statement has no terminal result")?;
        ensure!(
            result.is_result_set()
                && !result.query_id.is_empty()
                && statement.query_id.as_deref() == Some(result.query_id.as_str()),
            "selected statement has no identified native result set"
        );
        let rows = result
            .rows
            .iter()
            .take(preview_lines)
            .map(|row| render_row(&result.columns, row))
            .collect::<Result<Vec<_>>>()?;
        let event = serde_json::json!({
            "kind": "verified_step", "suite": suite, "case": case, "step": step,
            "query_id": result.query_id, "row_count": result.rows.len(),
            "columns": result.columns.iter().map(|column| &column.name).collect::<Vec<_>>(),
            "column_types": result.columns.iter().map(|column| &column.type_name).collect::<Vec<_>>(),
            "rows": rows,
        });
        let mut line = serde_json::to_vec(&event)?;
        line.push(b'\n');
        let Some(mut file) = self.file.lock().expect("verified-step output lock").take() else {
            return Ok(());
        };
        file.write_all(&line)
            .context("write verified-step JSON Lines record")?;
        file.flush()
            .context("flush verified-step JSON Lines record")
    }
}
