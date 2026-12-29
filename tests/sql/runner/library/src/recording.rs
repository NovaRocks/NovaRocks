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

//! Collects the rows one case may write and replaces its result file once.
//!
//! Rows come from the statements that ran for the comparison. Nothing is sent
//! again for the file. Until every row is known and the finished file reads
//! back, the original file stays as it is.

use crate::difference::{Ending, Side, StepObservation};
use crate::execution_plan::{Engine, StepPolicy, row_owner};
use crate::fixture_context::{render_expected, render_expected_for_execution};
use crate::golden::legacy::{OldComparePolicy, OldRenderContext};
use crate::golden::{Block, GoldenFile, Section};
use crate::types::{GoldenSection, QueryExecution, ResultSet, SqlCase, SqlStep};
use crate::{SuiteRunContext, golden_conversion, results};
use anyhow::{Context, Result, bail, ensure};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

/// What happened to the result file of one case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case", tag = "status")]
pub(crate) enum Publication {
    Written {
        path: PathBuf,
        steps: Vec<usize>,
        created: bool,
    },
    /// The new answers are the ones the file already holds.
    Unchanged { path: PathBuf },
}

/// The names one engine used for the objects of the case.
struct Names {
    case: SqlCase,
    run_id: String,
    /// Physical name and the spelling the script uses for it, longest first.
    spellings: Vec<(String, String)>,
    /// The original file read with these names. Only a conversion needs it.
    expected: BTreeMap<usize, ResultSet>,
}

impl Names {
    fn new(ctx: &SuiteRunContext, case: &SqlCase, script: &str) -> Self {
        let run_id = &ctx.run_id;
        let mut spellings = case
            .expected_variables
            .iter()
            .filter(|(name, value)| name.as_str() == "mysql_db" || value.contains(run_id.as_str()))
            .map(|(name, value)| (value.clone(), format!("${{{name}}}")))
            // A name the script never uses would only fit by accident.
            .filter(|(_, spelling)| script.contains(spelling))
            .chain(
                case.namespace_rewrites
                    .iter()
                    .map(|(name, value)| (value.clone(), name.clone())),
            )
            .collect::<Vec<_>>();
        spellings.sort_by(|(left, left_name), (right, right_name)| {
            (right.len(), left, left_name).cmp(&(left.len(), right, right_name))
        });
        Self {
            case: case.clone(),
            run_id: run_id.clone(),
            spellings,
            expected: BTreeMap::new(),
        }
    }

    fn template(&self, actual: &Section) -> Result<Section> {
        let mut source = actual.clone();
        for block in &mut source.blocks {
            let Block::Typed { names, rows, .. } = block else {
                bail!("only relations are recorded");
            };
            for text in names.iter_mut().chain(rows.iter_mut().flatten()) {
                for (physical, spelling) in &self.spellings {
                    *text = text.replace(physical, spelling);
                }
                ensure!(
                    !text.contains(&self.run_id),
                    "the result contains a name of this run that the script does not spell: {text}"
                );
            }
        }
        Ok(source)
    }
}

struct RecordedStep {
    owner: Engine,
    sql: String,
    /// The statements that returned the blocks, as their engine received them.
    statements: Vec<String>,
    golden: GoldenSection,
}

/// The candidate result file of one case.
pub(crate) struct Recording {
    path: PathBuf,
    original: Option<String>,
    names: BTreeMap<Engine, Names>,
    /// Steps whose rows this run may write, with the engine that decides them.
    writable: BTreeMap<usize, Engine>,
    conversion: Option<Conversion>,
    steps: BTreeMap<usize, RecordedStep>,
    discarded: Option<String>,
}

/// How the blocks being converted were rendered and compared.
struct Conversion {
    context: OldRenderContext,
    order_sensitive_default: bool,
    float_epsilon_default: Option<f64>,
}

impl Recording {
    /// `sides` are the engines of this run, each with its own names.
    pub(crate) fn open(sides: &[(&SuiteRunContext, &SqlCase)]) -> Result<Self> {
        let (ctx, case) = *sides.first().context("no engine runs this case")?;
        let directory = ctx
            .result_dir
            .as_ref()
            .context("the suite has no result directory")?;
        let split = results::find_legacy_result_paths(directory, &case.case_id)?;
        ensure!(
            split.is_empty(),
            "legacy split result files are no longer supported: {split:?}"
        );
        let path = results::case_result_path(directory, &case.case_id);
        let original = path
            .exists()
            .then(|| fs::read_to_string(&path))
            .transpose()
            .with_context(|| format!("read golden {}", path.display()))?;
        ensure!(
            original.is_none() || ctx.update_expected || ctx.convert_legacy,
            "expected file exists ({}); rerun with --update-expected",
            path.display()
        );
        ensure!(
            original.is_some() || !ctx.convert_legacy,
            "conversion requires an existing golden file: {}",
            path.display()
        );
        let script = fs::read_to_string(&case.source_file)
            .with_context(|| format!("read SQL case {}", case.source_file.display()))?;
        let script = crate::parser::engine_source(&script)?;
        let mut names = BTreeMap::new();
        for (ctx, case) in sides {
            let mut side = Names::new(ctx, case, &script);
            if ctx.convert_legacy {
                side.expected = crate::load_case_expectation(&path, case)?;
            }
            names.insert(ctx.engine, side);
        }
        let conversion = ctx
            .convert_legacy
            .then(|| {
                anyhow::Ok(Conversion {
                    context: OldRenderContext {
                        variant_offset_seconds: ctx
                            .legacy_variant_offset_seconds
                            .context("conversion requires the offset of the old baseline")?,
                    },
                    order_sensitive_default: ctx.order_sensitive_default,
                    float_epsilon_default: ctx.float_epsilon,
                })
            })
            .transpose()?;
        let writable = case
            .steps
            .iter()
            .filter_map(|step| Some((step.query_number, row_owner(&step.sql, &step.meta)?)))
            .filter(|(_, owner)| names.contains_key(owner))
            .collect();
        let mut recording = Self {
            path,
            original,
            names,
            writable,
            conversion,
            steps: BTreeMap::new(),
            discarded: None,
        };
        // An unreadable file cannot keep the steps this run does not write.
        let (source, _) = recording.original_views()?;
        if recording.conversion.is_some() {
            // An old section is converted even where the step only asserts text.
            for step in case
                .steps
                .iter()
                .filter(|step| step.meta.mysql_native.is_none())
            {
                let owner = StepPolicy::from_meta(&step.meta).owner;
                let legacy = source.sections.iter().any(|section| {
                    section.step == step.query_number
                        && section
                            .blocks
                            .iter()
                            .any(|block| matches!(block, Block::Legacy { .. }))
                });
                if legacy && recording.names.contains_key(&owner) {
                    recording.writable.insert(step.query_number, owner);
                }
            }
        }
        Ok(recording)
    }

    /// Gives up the whole candidate. The first reason is the one to report.
    pub(crate) fn discard(&mut self, reason: impl Into<String>) {
        self.steps.clear();
        self.discarded.get_or_insert_with(|| reason.into());
    }

    /// Takes the rows of one finished step from the engine that owns them.
    pub(crate) fn accept(&mut self, step: &SqlStep, observation: &StepObservation) -> Result<()> {
        if self.discarded.is_some() {
            return Ok(());
        }
        if let Some(recorded) = self.rows(step, observation)? {
            self.steps.insert(step.query_number, recorded);
        }
        Ok(())
    }

    /// Why a conversion cannot use what the target answered yet.
    pub(crate) fn target_mismatch(
        &self,
        step: &SqlStep,
        observation: &StepObservation,
    ) -> Option<String> {
        let owned = self.writable.get(&step.query_number) == Some(&Engine::NovaRocks);
        if self.conversion.is_none() || !owned {
            return None;
        }
        self.rows(step, observation)
            .err()
            .map(|error| format!("{error:#}"))
    }

    fn rows(&self, step: &SqlStep, observation: &StepObservation) -> Result<Option<RecordedStep>> {
        let Some(owner) = self.writable.get(&step.query_number).copied() else {
            return Ok(None);
        };
        ensure!(
            !observation.statements.is_empty(),
            "{owner} owns the rows and ran no statement: {}",
            observation
                .reference_absence
                .as_deref()
                .unwrap_or("the step ended first")
        );
        let mut statements = Vec::new();
        let mut typed_results = Vec::new();
        for statement in &observation.statements {
            let (side, submitted) = match owner {
                Engine::NovaRocks => (&statement.target, &statement.original),
                Engine::Trino => (
                    &statement.reference,
                    statement
                        .reference_sql
                        .as_ref()
                        .unwrap_or(&statement.original),
                ),
            };
            match side {
                Side::Omitted => {}
                Side::NotRun(reason) => bail!("{owner} owns the rows and did not run: {reason}"),
                Side::Ran(facts, _) => match Ending::of(facts) {
                    Ending::Completed(result) => {
                        if result.is_result_set() {
                            statements.push(submitted.clone());
                            typed_results.push(result.clone());
                        }
                    }
                    Ending::Refused(error) => {
                        bail!(
                            "{owner} refused statement {}: {},{}",
                            statement.ordinal + 1,
                            error.error_name,
                            error.error_type
                        )
                    }
                    Ending::Unanswered(reason) => bail!("{owner} did not answer: {reason}"),
                },
            }
        }
        let execution = QueryExecution {
            result_statements: statements.clone(),
            shell_result: None,
            typed_results,
            header: Vec::new(),
            rows: Vec::new(),
            text_output: String::new(),
            elapsed: Default::default(),
        };
        let golden = match &self.conversion {
            Some(conversion) => self.converted(conversion, owner, step, &execution)?,
            None => {
                let expanded = results::execution_golden(step, &execution)?.expanded;
                GoldenSection {
                    source: self.names[&owner].template(&expanded)?,
                    expanded,
                }
            }
        };
        Ok(Some(RecordedStep {
            owner,
            sql: step.sql.clone(),
            statements,
            golden,
        }))
    }

    /// Keeps the recorded answer and proves that the engine still gives it.
    fn converted(
        &self,
        conversion: &Conversion,
        owner: Engine,
        step: &SqlStep,
        execution: &QueryExecution,
    ) -> Result<GoldenSection> {
        let names = &self.names[&owner];
        let mut expected = names
            .expected
            .get(&step.query_number)
            .cloned()
            .context("conversion requires an existing golden section")?;
        render_expected_for_execution(
            &step.sql,
            &mut expected,
            &names.case.expected_variables,
            &names.case.namespace_rewrites,
            &execution.result_statements,
        )?;
        golden_conversion::record_result(
            step,
            execution,
            &expected,
            &conversion.context,
            &OldComparePolicy {
                order_sensitive: step
                    .meta
                    .order_sensitive
                    .unwrap_or(conversion.order_sensitive_default),
                float_epsilon: crate::query_float_epsilon(step, conversion.float_epsilon_default),
            },
        )
        .context("the recorded answer was not proven")?
        .golden
        .context("the converted section has no blocks")
    }

    /// The original file as written and as read with the names of one engine.
    fn original_views(&self) -> Result<(GoldenFile, GoldenFile)> {
        let Some(source) = &self.original else {
            return Ok(Default::default());
        };
        let names = self.names.values().next().expect("a side names the case");
        let expanded = render_expected(source, &names.case.expected_variables);
        let template = GoldenFile::parse_template(source, &expanded)
            .with_context(|| format!("failed to load expected result {}", self.path.display()))?;
        Ok((template.source().clone(), template.expanded().clone()))
    }

    /// Replaces the file, or leaves it untouched and says why.
    pub(crate) fn publish(self) -> Result<Publication> {
        if let Some(reason) = &self.discarded {
            bail!("{reason}");
        }
        for (step, owner) in &self.writable {
            ensure!(
                self.steps.contains_key(step),
                "step {step} has no rows from {owner}"
            );
        }
        let (mut source, mut expanded) = self.original_views()?;
        for step in self.steps.values() {
            merge(&mut source, step.golden.source.clone());
            merge(&mut expanded, step.golden.expanded.clone());
        }
        let text = source.render_template(&expanded)?;
        // No file and no rows is no change either.
        if self.original.as_deref().unwrap_or_default() == text {
            return Ok(Publication::Unchanged { path: self.path });
        }
        let directory = self.path.parent().context("result file has no directory")?;
        fs::create_dir_all(directory)?;
        // The file keeps its mode. A new one gets what the umask allows.
        let existing = fs::metadata(&self.path).ok().map(|file| file.permissions());
        // Dropping the candidate deletes it.
        let mut candidate = tempfile::Builder::new()
            .prefix(".recording-")
            .suffix(".tmp")
            .permissions(fs::Permissions::from_mode(0o666))
            .tempfile_in(directory)
            .with_context(|| format!("create a candidate in {}", directory.display()))?;
        candidate.write_all(text.as_bytes())?;
        candidate.flush()?;
        if let Some(permissions) = existing {
            fs::set_permissions(candidate.path(), permissions)?;
        }
        self.read_back(candidate.path())?;
        candidate
            .persist(&self.path)
            .with_context(|| format!("replace {}", self.path.display()))?;
        Ok(Publication::Written {
            path: self.path,
            steps: self.steps.into_keys().collect(),
            created: self.original.is_none(),
        })
    }

    /// The next verification must find the very answers this run received.
    fn read_back(&self, candidate: &Path) -> Result<()> {
        for (engine, names) in &self.names {
            let mut sections = crate::load_case_expectation(candidate, &names.case)
                .context("the candidate does not read back")?;
            for (number, step) in self.steps.iter().filter(|(_, step)| step.owner == *engine) {
                let mut section = sections
                    .remove(number)
                    .with_context(|| format!("the candidate lost step {number}"))?;
                render_expected_for_execution(
                    &step.sql,
                    &mut section,
                    &names.case.expected_variables,
                    &names.case.namespace_rewrites,
                    &step.statements,
                )?;
                ensure!(
                    section
                        .golden
                        .is_some_and(|golden| golden.expanded == step.golden.expanded),
                    "step {number} contains a name the result file cannot express"
                );
            }
        }
        Ok(())
    }
}

fn merge(file: &mut GoldenFile, section: Section) {
    match file
        .sections
        .binary_search_by_key(&section.step, |existing| existing.step)
    {
        Ok(position) => file.sections[position] = section,
        Err(position) => file.sections.insert(position, section),
    }
}

#[cfg(test)]
pub(crate) mod tests;
