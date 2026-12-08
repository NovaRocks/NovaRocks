// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, Result, bail, ensure};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementStatsScope {
    Query,
    Stage,
}

impl StatementStatsScope {
    pub fn directive_name(self) -> &'static str {
        match self {
            Self::Query => "statement_stats",
            Self::Stage => "statement_stage_exists",
        }
    }

    pub(crate) fn from_directive_name(name: &str) -> Option<Self> {
        match name {
            "statement_stats" => Some(Self::Query),
            "statement_stage_exists" => Some(Self::Stage),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementStatsComparison {
    Equal,
    AtLeast,
    GreaterThan,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementStatsExpected {
    Integer(StatementStatsComparison, u64),
    Boolean(bool),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementStatsPredicate {
    pub field: &'static str,
    pub expected: StatementStatsExpected,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementStatsDirective {
    pub scope: StatementStatsScope,
    pub expression: String,
    pub predicates: Vec<StatementStatsPredicate>,
    pub source_line: Option<usize>,
    minimum_backends: Option<usize>,
}

impl StatementStatsDirective {
    pub(crate) fn parse(
        scope: StatementStatsScope,
        expression: String,
        source_line: Option<usize>,
    ) -> Result<Self> {
        let predicates = expression
            .split(',')
            .map(|predicate| parse_predicate(scope, predicate.trim()))
            .collect::<Result<Vec<_>>>()
            .with_context(|| format!("invalid @{}={expression}", scope.directive_name()))?;
        let mut minimum_backends = None;
        for predicate in &predicates {
            if let StatementStatsPredicate {
                field: "nodes",
                expected: StatementStatsExpected::Integer(comparison, count),
            } = *predicate
            {
                let count = usize::try_from(count)
                    .ok()
                    .and_then(|count| {
                        count.checked_add(usize::from(
                            comparison == StatementStatsComparison::GreaterThan,
                        ))
                    })
                    .with_context(|| {
                        format!(
                            "@{}={expression} requires a nodes bound representable in the actual topology",
                            scope.directive_name()
                        )
                    })?;
                if count > 0 {
                    minimum_backends = minimum_backends.max(Some(count));
                }
            }
        }
        Ok(Self {
            scope,
            expression,
            predicates,
            source_line,
            minimum_backends,
        })
    }

    pub(crate) fn minimum_backends(&self) -> Option<usize> {
        self.minimum_backends
    }
}

fn parse_predicate(scope: StatementStatsScope, predicate: &str) -> Result<StatementStatsPredicate> {
    ensure!(
        !predicate.is_empty(),
        "empty statement statistics predicate"
    );
    let operator_start = predicate
        .find(['=', '>'])
        .with_context(|| format!("expected =, >=, or > in {predicate:?}"))?;
    let (field, remainder) = predicate.split_at(operator_start);
    let field = field.trim();
    let (comparison, value) = if let Some(value) = remainder.strip_prefix(">=") {
        (StatementStatsComparison::AtLeast, value)
    } else if let Some(value) = remainder.strip_prefix('>') {
        (StatementStatsComparison::GreaterThan, value)
    } else {
        (StatementStatsComparison::Equal, &remainder[1..])
    };
    let value = value.trim();
    let (field, boolean) = match (scope, field) {
        (_, "nodes") => ("nodes", false),
        (_, "totalSplits") => ("totalSplits", false),
        (_, "queuedSplits") => ("queuedSplits", false),
        (_, "runningSplits") => ("runningSplits", false),
        (_, "completedSplits") => ("completedSplits", false),
        (_, "processedRows") => ("processedRows", false),
        (_, "processedBytes") => ("processedBytes", false),
        (_, "physicalInputBytes") => ("physicalInputBytes", false),
        (StatementStatsScope::Query, "internalNetworkInputBytes") => {
            ("internalNetworkInputBytes", false)
        }
        (StatementStatsScope::Query, "physicalWrittenBytes") => ("physicalWrittenBytes", false),
        (StatementStatsScope::Query, "scheduled") => ("scheduled", true),
        (StatementStatsScope::Stage, "failedTasks") => ("failedTasks", false),
        (StatementStatsScope::Stage, "done") => ("done", true),
        _ => bail!("unknown field {field:?} for @{}", scope.directive_name()),
    };
    let expected = if boolean {
        ensure!(
            comparison == StatementStatsComparison::Equal,
            "boolean field {field} requires =true or =false"
        );
        let value = value
            .parse()
            .with_context(|| format!("boolean field {field} requires true or false"))?;
        StatementStatsExpected::Boolean(value)
    } else {
        ensure!(
            !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
            "field {field} requires a nonnegative decimal integer, got {value:?}"
        );
        let value = value
            .parse()
            .with_context(|| format!("field {field} has an out-of-range integer {value:?}"))?;
        StatementStatsExpected::Integer(comparison, value)
    };
    Ok(StatementStatsPredicate { field, expected })
}
