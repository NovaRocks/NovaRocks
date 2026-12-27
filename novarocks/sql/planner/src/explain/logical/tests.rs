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

//! Observe borrowing and early writer refusal in expression formatting.

use super::*;

struct SourceProbe {
    remaining: usize,
    calls: usize,
    borrowed: Option<(*const u8, usize)>,
    saw_borrowed: bool,
}

impl fmt::Write for SourceProbe {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.calls += 1;
        if self.borrowed == Some((value.as_ptr(), value.len())) {
            self.saw_borrowed = true;
        }
        self.remaining = self.remaining.checked_sub(value.len()).ok_or(fmt::Error)?;
        Ok(())
    }
}

#[test]
fn over_bound_literal_is_borrowed_and_binary_emission_stops_without_whole_value_encoding() {
    let text = "literal".repeat(4096);
    let pointer = (text.as_ptr(), text.len());
    let literal = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(text)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    };
    let mut probe = SourceProbe {
        remaining: 8,
        calls: 0,
        borrowed: Some(pointer),
        saw_borrowed: false,
    };
    assert!(write!(&mut probe, "{}", Expression(&literal, None)).is_err());
    assert!(
        probe.saw_borrowed,
        "the source literal must reach the writer without an owned rendering"
    );
    assert!(
        probe.calls <= 3,
        "refusal must stop before emitting trailing fragments"
    );
    let binary = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Binary(vec![0xab; 4096])),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Binary, false),
    };
    let mut probe = SourceProbe {
        remaining: 8,
        calls: 0,
        borrowed: None,
        saw_borrowed: false,
    };
    assert!(write!(&mut probe, "{}", Expression(&binary, None)).is_err());
    assert!(
        probe.calls < 16,
        "the binary source must stop after a finite emitted prefix"
    );
}
