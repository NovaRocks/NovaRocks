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

//! Exercise column naming on internal schema fields.

use super::*;
use crate::analyze_error::AnalyzeErrorKind as K;
use novarocks_sql_parser::Span;

fn field(name: Option<&str>, internal: bool) -> AnalyzedOutputField {
    AnalyzedOutputField {
        column_id: ColumnId(1),
        name: "label".into(),
        field_name: name.map(str::to_owned),
        aliased: false,
        value_type: FunctionValueType::new(arrow::datatypes::DataType::Int32, false),
        is_internal: internal,
    }
}

#[test]
fn definition_names_validate_first_offending_occurrence() {
    let span = Span::new(0, 1);
    for (fields, kind) in [
        (
            vec![
                field(Some("a"), false),
                field(Some("A"), false),
                field(None, false),
            ],
            K::DuplicateColumnName,
        ),
        (
            vec![
                field(None, false),
                field(Some("a"), false),
                field(Some("a"), false),
            ],
            K::MissingColumnName,
        ),
    ] {
        let error = validate_definition_column_names(&fields, span).unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.span(), Some(span));
    }
}

#[test]
fn relation_aliases_still_name_visible_fields_without_touching_hidden_fields() {
    let span = Span::new(0, 1);
    let fields = vec![
        field(None, false),
        field(Some("lineage"), true),
        field(None, false),
    ];
    let aliases = ["a", "B"].map(|value| novarocks_sql_parser::ast::Ident {
        value: value.into(),
        quoted: false,
        span,
    });
    assert_eq!(
        apply_column_aliases(&mut fields.clone(), &aliases[..1], span)
            .unwrap_err()
            .kind(),
        K::MismatchedColumnAliases
    );
    let mut renamed = fields;
    apply_column_aliases(&mut renamed, &aliases, span).unwrap();
    assert_eq!(renamed[0].field_name.as_deref(), Some("a"));
    assert_eq!(renamed[1].field_name.as_deref(), Some("lineage"));
    assert_eq!(renamed[2].field_name.as_deref(), Some("B"));
}
