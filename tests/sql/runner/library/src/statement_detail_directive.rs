// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, Result, bail, ensure};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Scope {
    Output,
    Analyzed,
    All,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Node {
    Scan,
    MulticastSink,
    PartitionedJoinProbe,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Reduction {
    Sum,
    DistinctBe,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Comparison {
    Equal,
    Greater,
    AtLeast,
}

impl Comparison {
    pub(crate) fn matches(self, actual: u128, expected: u128) -> bool {
        match self {
            Self::Equal => actual == expected,
            Self::Greater => actual > expected,
            Self::AtLeast => actual >= expected,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementDetailDirective {
    pub(crate) scope: Scope,
    pub(crate) node: Node,
    pub(crate) relation: Option<String>,
    pub(crate) metric: String,
    pub(crate) reduction: Reduction,
    pub(crate) comparison: Comparison,
    pub(crate) expected: u64,
    pub(crate) source_line: Option<usize>,
    pub(crate) expression: String,
    minimum_backends: Option<usize>,
}

impl StatementDetailDirective {
    pub(crate) const NAME: &str = "statement_detail";

    pub(crate) fn parse(expression: String, source_line: Option<usize>) -> Result<Self> {
        let mut scope = None;
        let mut node = None;
        let mut relation = None;
        let mut metric = None;
        let mut predicate = None;
        for part in expression.split(',') {
            let part = part.trim();
            let operator = part
                .find(['=', '>'])
                .context("expected a field or comparison")?;
            let (key, rest) = part.split_at(operator);
            let (comparison, value) = if let Some(value) = rest.strip_prefix(">=") {
                (Comparison::AtLeast, value.trim())
            } else if let Some(value) = rest.strip_prefix('>') {
                (Comparison::Greater, value.trim())
            } else {
                (Comparison::Equal, rest[1..].trim())
            };
            let key = key.trim();
            ensure!(!value.is_empty(), "empty statement detail value for {key}");
            match key {
                "scope" | "node" | "relation" | "metric" => {
                    ensure!(comparison == Comparison::Equal, "{key} requires =");
                    match key {
                        "scope" => {
                            let value = match value {
                                "output" => Scope::Output,
                                "analyzed" => Scope::Analyzed,
                                "all" => Scope::All,
                                _ => bail!("unknown statement detail scope {value:?}"),
                            };
                            ensure!(scope.replace(value).is_none(), "duplicate scope");
                        }
                        "node" => {
                            let value = match value {
                                "scan" => Node::Scan,
                                "multicastSink" => Node::MulticastSink,
                                "partitionedJoin.probeInput" => Node::PartitionedJoinProbe,
                                _ => bail!("unknown statement detail node selector {value:?}"),
                            };
                            ensure!(node.replace(value).is_none(), "duplicate node");
                        }
                        "relation" => {
                            ensure!(
                                value.contains('.')
                                    && value.split('.').all(|part| !part.is_empty()),
                                "statement detail relation must be qualified"
                            );
                            ensure!(
                                relation.replace(value.to_owned()).is_none(),
                                "duplicate relation"
                            );
                        }
                        _ => {
                            ensure!(
                                value
                                    .bytes()
                                    .all(|byte| byte.is_ascii_alphanumeric()
                                        || b"._-".contains(&byte)),
                                "invalid statement detail metric name {value:?}"
                            );
                            ensure!(
                                metric.replace(value.to_owned()).is_none(),
                                "duplicate metric"
                            );
                        }
                    }
                }
                "sum" | "distinctBe" => {
                    let reduction = if key == "sum" {
                        Reduction::Sum
                    } else {
                        Reduction::DistinctBe
                    };
                    ensure!(
                        value.bytes().all(|byte| byte.is_ascii_digit()),
                        "statement detail comparison requires a nonnegative integer"
                    );
                    let expected = value
                        .parse::<u64>()
                        .context("statement detail comparison exceeds u64")?;
                    ensure!(
                        predicate
                            .replace((reduction, comparison, expected))
                            .is_none(),
                        "more than one statement detail comparison"
                    );
                }
                _ => bail!("unknown statement detail key {key:?}"),
            }
        }
        let node = node.context("statement detail requires node")?;
        ensure!(
            relation.is_none() || node == Node::Scan,
            "relation is only valid with node=scan"
        );
        let (reduction, comparison, expected) =
            predicate.context("statement detail requires a comparison")?;
        let minimum_backends = if reduction == Reduction::DistinctBe {
            let count = match comparison {
                Comparison::Greater => expected
                    .checked_add(1)
                    .context("statement detail backend lower bound exceeds u64")?,
                _ => expected,
            };
            let count = usize::try_from(count)
                .context("statement detail backend lower bound exceeds platform topology")?;
            (count > 0).then_some(count)
        } else {
            None
        };
        Ok(Self {
            scope: scope.context("statement detail requires scope")?,
            node,
            relation,
            metric: metric.context("statement detail requires metric")?,
            reduction,
            comparison,
            expected,
            source_line,
            expression,
            minimum_backends,
        })
    }

    pub(crate) fn minimum_backends(&self) -> Option<usize> {
        self.minimum_backends
    }
}
