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

use core::convert::Infallible;

use novarocks_sql_parser::{Span, json_path::*};

fn parse(text: &str) -> Result<Path, SyntaxError> {
    parse_observed(text, || Ok::<_, Infallible>(())).map_err(|error| match error {
        ParseFailure::Syntax(error) => error,
        ParseFailure::Control(error) => match error {},
    })
}

#[test]
fn json_path_keeps_the_anchored_484_grammar_and_source_order() {
    let source = r#"strict $."A""B"[*]?((exists(@..child) && !(@.Value < 1.5e0)) || @.name starts with $Prefix)[0,1 to last - 1].length"#;
    let path = parse(source).unwrap();
    assert_eq!(path.mode(), PathMode::Strict);
    let nodes = path.nodes();
    assert_eq!(nodes[0].step, Step::Context);
    let Step::Member {
        name: Some(name), ..
    } = nodes[1].step
    else {
        panic!("expected quoted member");
    };
    assert_eq!(
        decode_path_string_observed(source, name.span, || Ok::<_, Infallible>(())).unwrap(),
        "A\"B"
    );
    assert!(
        nodes
            .iter()
            .any(|node| matches!(node.step, Step::StartsWith { .. }))
    );
    assert!(nodes.iter().any(|node| matches!(node.step, Step::And(..))));
    assert!(nodes.iter().any(|node| matches!(node.step, Step::Or(..))));
    assert!(nodes.iter().any(|node| matches!(node.step, Step::Not(..))));
    let root = nodes.last().unwrap();
    assert_eq!(root.subtree_start, 0);
    assert_eq!(&source[root.span.start()..root.span.end()], &source[7..]);
    let Step::Member { base, .. } = root.step else {
        panic!("expected member");
    };
    let Step::Array { ref subscripts, .. } = nodes[base].step else {
        panic!("expected array");
    };
    assert_eq!(subscripts.len(), 2);
    assert!(subscripts[0].end.is_none());
    let end = subscripts[1].end.unwrap();
    assert_eq!(
        nodes[end].step,
        Step::Binary {
            left: end - 2,
            right: end - 1,
            operation: Binary::Subtract,
        }
    );
}

#[test]
fn json_path_keeps_operator_precedence_and_the_signed_literal_production() {
    let path = parse("strict -(1 + 2) * +3 % -4.5").unwrap();
    let nodes = path.nodes();
    let Step::Binary {
        left,
        right,
        operation: Binary::Remainder,
    } = nodes.last().unwrap().step
    else {
        panic!("expected remainder at the root");
    };
    assert!(matches!(
        nodes[left].step,
        Step::Binary {
            operation: Binary::Multiply,
            ..
        }
    ));
    assert!(matches!(
        nodes[right].step,
        Step::Number {
            kind: NumberKind::Decimal,
            negative: true,
            ..
        }
    ));
    assert!(nodes.iter().any(|node| matches!(
        node.step,
        Step::Unary {
            operation: Unary::Plus,
            ..
        }
    )));
    assert!(nodes.iter().any(|node| matches!(
        node.step,
        Step::Unary {
            operation: Unary::Minus,
            ..
        }
    )));
    assert!(parse("lax -2.0.abs()").is_ok());
    assert!(parse("lax -2.abs()").is_err());
    assert!(parse("lax -9223372036854775808").is_ok());
}

#[test]
fn json_path_recognizes_every_item_method_and_retains_template_and_pattern_text() {
    let text = r#"lax ($.*[last].abs().ceiling().floor().double().datetime("YYYY-MM-DD").keyvalue().size().type())?((@ like_regex "\p{Greek}+" flag "im") is unknown)"#;
    let parsed = parse(text).unwrap();
    assert_eq!(parsed.mode(), PathMode::Lax);
    let methods = parsed
        .nodes()
        .iter()
        .filter_map(|node| match node.step {
            Step::Method { method, .. } => Some(method),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(methods.len(), 8);
    let Method::Datetime(Some(template)) = methods[4] else {
        panic!("expected a datetime template");
    };
    assert_eq!(&text[template.start()..template.end()], "\"YYYY-MM-DD\"");
    let Step::LikeRegex {
        pattern,
        flags: Some(flags),
        ..
    } = parsed.nodes()[parsed.nodes().len() - 3].step
    else {
        panic!("expected a pattern and flags");
    };
    assert_eq!(&text[pattern.start()..pattern.end()], r#""\p{Greek}+""#);
    assert_eq!(&text[flags.start()..flags.end()], "\"im\"");
}

#[test]
fn json_path_reports_the_first_relative_error_and_requires_delimited_negations() {
    assert_eq!(parse("StRiCt $").unwrap_err().span, Span::new(0, 6));
    assert_eq!(parse("lax $.").unwrap_err().span, Span::new(6, 6));
    let text = "strict $\"𝄞\"";
    let raw = parse(text).unwrap_err().span;
    assert_eq!(&text[raw.start()..raw.end()], "\"𝄞\"");
    for bad in [
        "strict $?( @ = 1 )",
        "strict $?( !@ == 1 )",
        "strict $?( exists(@.x) is unknown )",
        "strict $?( @ starts with 1 )",
        "strict $?( @ like_regex $Pattern )",
        "strict $[]",
        "lax $..*",
        "lax $.\"",
        "lax $.ABS()",
        "lax $?( 1 == (2 == 2) )",
        "lax $?( 1 == 1 == 1 )",
    ] {
        assert!(parse(bad).is_err(), "accepted {bad}");
    }
    for valid in [
        "lax $.-",
        "lax $?( !exists(@.x) )",
        "strict $?( (!exists(@.x)) is unknown )",
        "strict $?( @ starts with $Prefix )",
        "strict $?( (1) == 1 )",
        "lax $?( 1 != 2 && 1 <> 2 && 1 <= 2 && 2 >= 1 && 2 > 1 )",
        "lax @",
        "lax last",
    ] {
        assert!(parse(valid).is_ok(), "rejected {valid}");
    }
}

#[test]
fn json_path_observes_long_tokens_and_does_not_need_a_nesting_cap() {
    let source = format!("lax \"{}\"", "値".repeat(4096));
    let mut bytes = 0;
    assert_eq!(
        parse_observed(&source, || {
            bytes += 1;
            if bytes == 257 {
                Err("cancelled")
            } else {
                Ok(())
            }
        }),
        Err(ParseFailure::Control("cancelled"))
    );
    let source = format!("lax {}${}", "(".repeat(6000), ")".repeat(6000));
    assert_eq!(parse(&source).unwrap().nodes().len(), 1);
}
