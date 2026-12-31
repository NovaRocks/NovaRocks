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

//! Pattern and navigation text shared by every EXPLAIN form.

use std::fmt::{self, Display};

use novarocks_scalar_types::{
    RowPattern, RowPatternExtent, RowPatternFold, RowPatternLabel, RowPatternOutput,
    RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};

/// `(A (B | C)+?)` with the grouping of the written pattern.
pub(crate) fn pattern_text<S: AsRef<str>>(pattern: &RowPattern, labels: &[S]) -> String {
    let mut parts = Vec::<String>::new();
    for term in pattern.terms() {
        let start = parts.len() - term.operands() as usize;
        let mut operands = parts.split_off(start);
        parts.push(match term {
            RowPatternTerm::Label(label) => labels[label.index()].as_ref().to_owned(),
            RowPatternTerm::Empty => "()".to_owned(),
            RowPatternTerm::PartitionStart => "^".to_owned(),
            RowPatternTerm::PartitionEnd => "$".to_owned(),
            RowPatternTerm::Concatenation(_) => format!("({})", operands.join(" ")),
            RowPatternTerm::Alternation(_) => format!("({})", operands.join(" | ")),
            RowPatternTerm::Permutation(_) => format!("PERMUTE({})", operands.join(", ")),
            RowPatternTerm::Quantified(quantifier) => {
                let mut text = operands.pop().unwrap_or_default();
                match (quantifier.at_least, quantifier.at_most) {
                    (0, None) => text.push('*'),
                    (1, None) => text.push('+'),
                    (0, Some(1)) => text.push('?'),
                    (least, most) => {
                        let most = most.map(|most| most.to_string()).unwrap_or_default();
                        text.push_str(&format!("{{{least},{most}}}"));
                    }
                }
                if !quantifier.greedy {
                    text.push('?');
                }
                text
            }
            RowPatternTerm::Excluded => format!("{{- {} -}}", operands.pop().unwrap_or_default()),
        });
    }
    let grouped = matches!(
        pattern.terms().last(),
        Some(RowPatternTerm::Concatenation(_) | RowPatternTerm::Alternation(_))
    );
    match parts.pop() {
        Some(part) if grouped => part,
        part => format!("({})", part.unwrap_or_default()),
    }
}

pub(crate) const fn output_text(output: RowPatternOutput) -> &'static str {
    match output {
        RowPatternOutput::OneRow => "ONE ROW PER MATCH",
        RowPatternOutput::AllRows => "ALL ROWS PER MATCH OMIT EMPTY MATCHES",
        RowPatternOutput::AllRowsShowEmpty => "ALL ROWS PER MATCH SHOW EMPTY MATCHES",
        RowPatternOutput::AllRowsWithUnmatched => "ALL ROWS PER MATCH WITH UNMATCHED ROWS",
    }
}

/// The written clause. Labels of a subset are listed one by one.
pub(crate) fn skip_text<S: AsRef<str>>(skip: &RowPatternSkip, labels: &[S]) -> String {
    let (target, names) = match skip {
        RowPatternSkip::PastLastRow => return "AFTER MATCH SKIP PAST LAST ROW".to_owned(),
        RowPatternSkip::ToNextRow => return "AFTER MATCH SKIP TO NEXT ROW".to_owned(),
        RowPatternSkip::ToFirst(names) => ("FIRST", names),
        RowPatternSkip::ToLast(names) => ("LAST", names),
    };
    let names = names.iter().map(|label| labels[label.index()].as_ref());
    let names = names.collect::<Vec<_>>().join("|");
    format!("AFTER MATCH SKIP TO {target} {names}")
}

/// `PREV(LAST(B.price, 2), 1)`: which row a value is read from. The last field
/// names the input column.
pub(crate) struct ReadText<'a, S, I, O, V>(
    pub &'a RowPatternRead<I, O>,
    pub &'a [S],
    pub Option<V>,
);

impl<S: AsRef<str>, I, O, V: Display> Display for ReadText<'_, S, I, O, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(read, names, input) = self;
        let navigation = &read.navigation;
        if matches!(read.source, RowPatternSource::MatchNumber) {
            return f.write_str("MATCH_NUMBER()");
        }
        f.write_str(match navigation.shift {
            0 => "",
            1.. => "NEXT(",
            _ => "PREV(",
        })?;
        f.write_str(if navigation.whole_match { "FINAL " } else { "" })?;
        f.write_str(if navigation.from_first {
            "FIRST("
        } else {
            "LAST("
        })?;
        let labels = LabelsText(&navigation.labels, names);
        match input {
            Some(input) if navigation.labels.is_empty() => write!(f, "{input}")?,
            Some(input) => write!(f, "{labels}.{input}")?,
            None => write!(f, "CLASSIFIER({labels})")?,
        }
        if navigation.skipped > 0 {
            write!(f, ", {}", navigation.skipped)?;
        }
        f.write_str(")")?;
        match navigation.shift {
            0 => Ok(()),
            shift => write!(f, ", {})", shift.unsigned_abs()),
        }
    }
}

struct LabelsText<'a, S>(&'a [RowPatternLabel], &'a [S]);

impl<S: AsRef<str>> Display for LabelsText<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, label) in self.0.iter().enumerate() {
            f.write_str(if index == 0 { "" } else { "|" })?;
            f.write_str(self.1[label.index()].as_ref())?;
        }
        Ok(())
    }
}

/// `FINAL sum(v7) OVER ROWS OF A|B`: an aggregate over the rows of some variables. The last
/// field is the call.
pub(crate) struct FoldText<'a, S, C>(pub &'a RowPatternFold, pub &'a [S], pub C);

impl<S: AsRef<str>, C: Display> Display for FoldText<'_, S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(fold, names, call) = self;
        let extent = match fold.extent {
            RowPatternExtent::Attempt | RowPatternExtent::Running => "RUNNING",
            RowPatternExtent::Whole => "FINAL",
        };
        write!(f, "{extent} {call}")?;
        if fold.labels.is_empty() {
            return Ok(());
        }
        write!(f, " OVER ROWS OF {}", LabelsText(&fold.labels, names))
    }
}
