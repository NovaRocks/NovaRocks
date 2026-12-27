// SPDX-License-Identifier: Apache-2.0

use super::*;

/// The private grammar must mark this alias as a construction failure before errors are flattened.
#[test]
fn bare_copartition_alias_is_a_construction_failure() {
    let source = "TABLE(f(TABLE(t) copartition(a,b)))";
    let mut parser = Parser::new(source).unwrap();
    let error = parser.parse_table_function_relation().unwrap_err();
    let ParserError::Construction(crate::ParserError::Parse(crate::ParseError::UnexpectedToken {
        span,
        found,
        ..
    })) = error
    else {
        panic!("expected a construction failure at the alias")
    };
    let start = source.find("copartition").unwrap();
    assert_eq!(span, Span::new(start, start + "copartition".len()));
    assert_eq!(found, "copartition");
}

/// Only committed parameter positions remain in the parser ledger after an alternative rolls back.
#[test]
fn syntax_alternatives_restore_only_their_actual_parameter_events() {
    let mut parser =
        Parser::new("TABLE(f(TABLE(t) PARTITION BY (?) + ? ORDER BY (?) DESC))").unwrap();
    parser.parse_table_function_relation().unwrap();
    parser.finish().unwrap();
    assert_eq!(parser.next_parameter, 3);
    assert_eq!(parser.parameter_events.len(), 3);
    let spans = parser.parameter_events;
    assert!(
        spans
            .windows(2)
            .all(|pair| pair[0].start() < pair[1].start())
    );
}
