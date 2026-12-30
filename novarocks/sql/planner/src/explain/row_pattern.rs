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

use novarocks_scalar_types::{RowPattern, RowPatternNavigation, RowPatternTerm};

/// `(A (B C))` with the grouping of the written pattern.
pub(crate) fn pattern_text<S: AsRef<str>>(pattern: &RowPattern, labels: &[S]) -> String {
    let mut parts = Vec::<String>::new();
    for term in pattern.terms() {
        let part = match term {
            RowPatternTerm::Label(label) => labels[label.index()].as_ref().to_owned(),
            RowPatternTerm::Concatenation(count) => {
                let start = parts.len() - *count as usize;
                format!("({})", parts.drain(start..).collect::<Vec<_>>().join(" "))
            }
        };
        parts.push(part);
    }
    match parts.pop() {
        Some(part) if part.starts_with('(') => part,
        part => format!("({})", part.unwrap_or_default()),
    }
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
