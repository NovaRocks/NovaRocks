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

//! Typed result construction and the comparison of whole result blocks.
use std::fmt;

use anyhow::{Context, Result, ensure};
use novarocks_test_trino_client::{Column, StatementResult, TrinoValue};
use serde::Serialize;

use super::comparison::{Comparison, Relation, Rules, compare_relations};
use super::{Block, parse_cell, parse_text, parse_type, render_cell};

pub(crate) fn render_row(columns: &[Column], row: &[TrinoValue]) -> Result<Vec<String>> {
    ensure!(
        row.len() == columns.len(),
        "Trino result width differs from its columns"
    );
    row.iter()
        .zip(columns)
        .map(|(value, column)| render_cell(&column.type_signature, value))
        .collect()
}

pub(crate) fn checked_columns(columns: &[Column]) -> Result<Vec<Column>> {
    let mut columns = columns.to_vec();
    for column in &mut columns {
        let parsed = parse_type(&column.type_name)?;
        // Trino 484 ProtocolUtil sends NUMBER as a bare varchar signature
        // for clients without NUMBER. Use the same unbounded type as goldens.
        if column.type_name == "varchar"
            && column.type_signature.raw_type == "varchar"
            && column.type_signature.arguments.is_empty()
        {
            column.type_signature = parsed;
            continue;
        }
        ensure!(
            parsed == column.type_signature,
            "Trino column type text differs from its signature: {}",
            column.type_name
        );
    }
    Ok(columns)
}

pub fn blocks_from_results(results: &[StatementResult]) -> Result<Vec<Block>> {
    results
        .iter()
        .filter(|result| result.is_result_set())
        .map(|result| {
            let columns = checked_columns(&result.columns)?;
            let rows = result
                .rows
                .iter()
                .map(|row| render_row(&columns, row))
                .collect::<Result<Vec<_>>>()?;
            Ok(Block::Typed {
                types: result
                    .columns
                    .iter()
                    .map(|column| column.type_name.clone())
                    .collect(),
                names: result
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                rows,
            })
        })
        .collect()
}

/// Input is the exact combined exit-code/newline/stdout text from the shell owner.
pub fn shell_block(text: &str) -> Block {
    let (exit, output) = text.split_once('\n').unwrap_or((text, ""));
    Block::Shell {
        exit: exit.to_string(),
        lines: output.split_terminator('\n').map(str::to_string).collect(),
    }
}

/// Text assertions see string contents and otherwise the canonical typed text.
pub fn blocks_text(blocks: &[Block]) -> Result<String> {
    let mut lines = Vec::new();
    for block in blocks {
        match block {
            Block::Typed { types, names, rows } => {
                ensure!(
                    types.len() == names.len(),
                    "golden type and name widths differ"
                );
                let signatures = types
                    .iter()
                    .map(|ty| parse_type(ty))
                    .collect::<Result<Vec<_>>>()?;
                lines.push(names.join("\t"));
                for row in rows {
                    ensure!(
                        row.len() == types.len(),
                        "golden data width differs from its types"
                    );
                    let cells = row
                        .iter()
                        .zip(&signatures)
                        .map(|(text, signature)| {
                            Ok(match parse_cell(signature, text)? {
                                TrinoValue::Text(value) => value,
                                TrinoValue::Binary(_) => parse_text(text)?,
                                _ => text.clone(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    lines.push(cells.join("\t"));
                }
            }
            Block::Shell {
                exit,
                lines: output,
            } => {
                lines.push(exit.clone());
                lines.extend(output.iter().cloned());
            }
            Block::Legacy { names, rows } => {
                lines.push(
                    names
                        .iter()
                        .map(|text| crate::results::unescape_cell(text))
                        .collect::<Vec<_>>()
                        .join("\t"),
                );
                lines.extend(rows.iter().map(|row| {
                    row.iter()
                        .map(|text| crate::results::unescape_cell(text))
                        .collect::<Vec<_>>()
                        .join("\t")
                }));
            }
        }
    }
    Ok(lines.join("\n"))
}

/// Why the blocks of one step do not match its expectation.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlocksDifference {
    LegacyExpectation,
    BlockCount { expected: usize, actual: usize },
    Blocks { blocks: Vec<BlockDifference> },
}

/// `block` counts from one within its step.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BlockDifference {
    pub block: usize,
    pub difference: BlockContentDifference,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlockContentDifference {
    BlockKind,
    /// One side is not a canonical typed relation.
    Unreadable {
        reason: String,
    },
    Relation(Comparison),
    Shell {
        expected_exit: String,
        expected_lines: Vec<String>,
        actual_exit: String,
        actual_lines: Vec<String>,
    },
}

/// Compare the expected blocks of one step with its actual blocks.
///
/// `rules` holds one entry per actual block, resolved from the statement that
/// produced it. Shell blocks are always compared strictly.
///
/// # Panics
///
/// Panics when `rules` does not cover the actual blocks one by one.
pub fn compare_result_blocks(
    expected: &[Block],
    actual: &[Block],
    rules: &[Rules],
) -> std::result::Result<(), BlocksDifference> {
    if expected
        .iter()
        .any(|block| matches!(block, Block::Legacy { .. }))
    {
        return Err(BlocksDifference::LegacyExpectation);
    }
    if expected.len() != actual.len() {
        return Err(BlocksDifference::BlockCount {
            expected: expected.len(),
            actual: actual.len(),
        });
    }
    assert_eq!(rules.len(), actual.len(), "one rule set per result block");
    let blocks = expected
        .iter()
        .zip(actual)
        .zip(rules)
        .enumerate()
        .filter_map(|(index, ((expected, actual), rules))| {
            Some(BlockDifference {
                block: index + 1,
                difference: block_difference(expected, actual, rules)?,
            })
        })
        .collect::<Vec<_>>();
    if blocks.is_empty() {
        Ok(())
    } else {
        Err(BlocksDifference::Blocks { blocks })
    }
}

fn block_difference(
    expected: &Block,
    actual: &Block,
    rules: &Rules,
) -> Option<BlockContentDifference> {
    match (expected, actual) {
        (Block::Typed { .. }, Block::Typed { .. }) => {
            let read = |side: &str, block: &Block| {
                Relation::from_block(block).with_context(|| format!("{side} block"))
            };
            let comparison = read("expected", expected).and_then(|expected| {
                let actual = read("actual", actual)?;
                Ok(compare_relations(&expected, &actual, rules))
            });
            match comparison {
                Ok(comparison) if comparison.is_equal() => None,
                Ok(comparison) => Some(BlockContentDifference::Relation(comparison)),
                Err(error) => Some(BlockContentDifference::Unreadable {
                    reason: format!("{error:#}"),
                }),
            }
        }
        (
            Block::Shell {
                exit: expected_exit,
                lines: expected_lines,
            },
            Block::Shell {
                exit: actual_exit,
                lines: actual_lines,
            },
        ) => (expected != actual).then(|| BlockContentDifference::Shell {
            expected_exit: expected_exit.clone(),
            expected_lines: expected_lines.clone(),
            actual_exit: actual_exit.clone(),
            actual_lines: actual_lines.clone(),
        }),
        _ => Some(BlockContentDifference::BlockKind),
    }
}

impl fmt::Display for BlocksDifference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LegacyExpectation => f.write_str("legacy expectation pending conversion"),
            Self::BlockCount { expected, actual } => write!(
                f,
                "block count mismatch (actual={actual}, expected={expected})"
            ),
            Self::Blocks { blocks } => {
                for (index, block) in blocks.iter().enumerate() {
                    if index > 0 {
                        f.write_str("\n")?;
                    }
                    write!(f, "block {}: {}", block.block, block.difference)?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Display for BlockContentDifference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BlockKind => f.write_str("result block kind mismatch"),
            Self::Unreadable { reason } => write!(f, "result block is unreadable: {reason}"),
            Self::Relation(comparison) => comparison.fmt(f),
            Self::Shell {
                expected_exit,
                expected_lines,
                actual_exit,
                actual_lines,
            } => write!(
                f,
                "shell result mismatch (actual={actual_exit:?}/{actual_lines:?}, expected={expected_exit:?}/{expected_lines:?})"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_test_trino_client::{Column, StatementResult, TrinoValue as V};

    fn result(ty: &str, rows: Vec<Vec<V>>) -> StatementResult {
        StatementResult {
            terminal_stats: None,
            columns: vec![Column {
                name: "v".into(),
                type_name: ty.into(),
                type_signature: parse_type(ty).unwrap(),
            }],
            rows,
            query_id: "query".into(),
            pages: 1,
            update_type: None,
            update_count: None,
        }
    }

    #[test]
    fn bare_varchar_signature_matches_only_unbounded_varchar() {
        let mut wire = result("varchar", vec![vec![V::Text("12.01".into())]]);
        wire.columns[0].type_signature.arguments.clear();
        let blocks = blocks_from_results(std::slice::from_ref(&wire)).unwrap();
        assert_eq!(
            Relation::from_result(&wire).unwrap(),
            Relation::from_block(&blocks[0]).unwrap()
        );
        wire.columns[0].type_name = "varchar(5)".into();
        assert!(Relation::from_result(&wire).is_err());
        wire.columns[0].type_name = "varchar".into();
        wire.columns[0].type_signature = parse_type("varchar(5)").unwrap();
        assert!(Relation::from_result(&wire).is_err());
    }

    #[test]
    fn results_preserve_statement_blocks_and_reject_conflicting_metadata() {
        let mut inputs = vec![
            result("boolean", vec![vec![V::Boolean(true)]]),
            result("varchar", vec![vec![V::Text("NULL".into())]]),
        ];
        let blocks = blocks_from_results(&inputs).unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks_text(&blocks).unwrap(), "v\ntrue\nv\nNULL");
        inputs[0].columns[0].type_signature = parse_type("bigint").unwrap();
        assert!(blocks_from_results(&inputs).is_err());
    }

    #[test]
    fn shell_empty_lines_and_carriage_returns_are_not_filtered() {
        assert_eq!(
            shell_block("0\n\nx\n\n"),
            Block::Shell {
                exit: "0".into(),
                lines: vec!["".into(), "x".into(), "".into()],
            }
        );
        assert_eq!(
            blocks_text(&[shell_block("0\n\nx\n\n")]).unwrap(),
            "0\n\nx\n"
        );
        assert_eq!(
            shell_block("0"),
            Block::Shell {
                exit: "0".into(),
                lines: vec![]
            }
        );
        assert_eq!(
            shell_block("0\nx\r\n"),
            Block::Shell {
                exit: "0".into(),
                lines: vec!["x\r".into()]
            }
        );
    }

    #[test]
    fn text_assertions_decode_strings_but_keep_variant_json_and_numeric_spelling() {
        let blocks = blocks_from_results(&[
            result(
                "varchar",
                vec![vec![V::Text("a\tb".into())], vec![V::Text("".into())]],
            ),
            result("variant", vec![vec![V::Variant("\"x\"".into())]]),
            result("double", vec![vec![V::Double(2.0)]]),
        ])
        .unwrap();
        assert_eq!(blocks_text(&blocks).unwrap(), "v\na\tb\n\nv\n\"x\"\nv\n2.0");
    }
    #[test]
    fn command_count_rows_never_create_query_golden_blocks() {
        let before = result("bigint", vec![vec![V::Integer(1)]]);
        let after = result("bigint", vec![vec![V::Integer(2)]]);
        let mut counted = result("bigint", vec![vec![V::Integer(0)]]);
        counted.columns[0].name = "rows".into();
        counted.update_type = Some("INSERT".into());
        counted.update_count = Some(0);
        let mut unknown = result("bigint", vec![vec![V::Null]]);
        unknown.update_type = Some("ANALYZE".into());
        let expected = blocks_from_results(&[before.clone(), after.clone()]).unwrap();
        let actual = blocks_from_results(&[before, counted, unknown, after]).unwrap();
        assert_eq!(actual, expected);
    }
}
