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

use novarocks_scalar_types::{RowPattern, RowPatternNavigation, RowPatternSkip, RowPatternTerm};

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

/// `LAST(B.price)`: which matched row a value is read from.
pub(crate) struct NavigationText<'a, S, V>(pub &'a RowPatternNavigation, pub &'a [S], pub V);

impl<S: AsRef<str>, V: Display> Display for NavigationText<'_, S, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(navigation, names, value) = self;
        f.write_str("LAST(")?;
        for (index, label) in navigation.labels.iter().enumerate() {
            f.write_str(if index == 0 { "" } else { "|" })?;
            f.write_str(names[label.index()].as_ref())?;
        }
        write!(
            f,
            "{}{value})",
            if navigation.is_current() { "" } else { "." }
        )
    }
}
