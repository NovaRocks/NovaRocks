// SPDX-License-Identifier: Apache-2.0

use novarocks_sql_parser::{
    LexError, ParseError, ParserError, Span, lexer,
    parser::{frame_statements, parse_statement},
};

fn text(sql: &str, span: Span) -> &str {
    &sql[span.start()..span.end()]
}

#[test]
fn actual_routine_productions_own_inner_delimiters_in_create_and_inline_queries() {
    let create = "-- café\r\nCREATE FUNCTION f() RETURNS BIGINT BEGIN RETURN 1; END";
    let inline = "\r\nWITH FUNCTION g() RETURNS BIGINT BEGIN RETURN 2; END SELECT g()";
    let ordinary = "\nSELECT function FROM t /* ; */";
    let sql = format!("{create};{inline};{ordinary}");
    let frames = frame_statements(&sql).unwrap();
    assert_eq!(frames.len(), 3);
    for (frame, expected) in frames.iter().zip([create, inline, ordinary]) {
        let actual = text(&sql, frame.source);
        assert_eq!(actual, expected);
        parse_statement(actual).unwrap();
        assert!(frame.lexical_failure.is_none());
    }
    assert_eq!(text(&sql, frames[0].delimiter.unwrap()), ";");
    assert_eq!(text(&sql, frames[1].delimiter.unwrap()), ";");
    assert!(frames[2].delimiter.is_none());
}

#[test]
fn bounded_lexer_failures_preserve_raw_bytes_and_first_strict_rejection() {
    let first = " /* café ; */ SELECT #, `invalid;name`";
    let second = " SELECT `invalid;name`";
    let sql = format!("{first};{second}; SELECT 1;");
    let frames = frame_statements(&sql).unwrap();
    assert_eq!(frames.len(), 3);
    assert_eq!(text(&sql, frames[0].source), first);
    assert_eq!(text(&sql, frames[1].source), second);
    assert!(matches!(
        frames[0].lexical_failure,
        Some(ParserError::Lex(LexError::UnexpectedCharacter { character: '#', span }))
            if text(&sql, span) == "#"
    ));
    assert!(matches!(
        &frames[1].lexical_failure,
        Some(ParserError::Parse(ParseError::UnexpectedToken { span, .. }))
            if text(&sql, *span) == "`invalid;name`"
    ));
    assert_eq!(frames[0].lexical_failure, lexer::lex(&sql).err());
    assert!(frames[2].lexical_failure.is_none());
}

#[test]
fn an_unterminated_terminal_unit_without_a_possible_delimiter_keeps_its_error() {
    for sql in ["SELECT 'unclosed", "SELECT \"unclosed", "SELECT 1 /* open"] {
        let frames = frame_statements(sql).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(text(sql, frames[0].source), sql);
        assert!(frames[0].delimiter.is_none());
        assert_eq!(frames[0].lexical_failure, lexer::lex(sql).err());
    }
}

#[test]
fn rejects_ambiguous_bodies_without_splitting_them_into_smaller_submissions() {
    for sql in [
        "CREATE FUNCTION f() RETURNS BIGINT BEGIN RETURN 1; SELECT 2;",
        "WITH FUNCTION g() RETURNS BIGINT BEGIN RETURN #; END SELECT g();",
        "SELECT 'unclosed; SELECT 2;",
    ] {
        assert!(frame_statements(sql).is_err(), "{sql}");
    }
}

#[test]
fn ordinary_function_identifier_in_syntax_negative_does_not_own_delimiters() {
    let sql = "SELECT function +; SELECT 1;";
    let frames = frame_statements(sql).unwrap();
    assert_eq!(frames.len(), 2);
    assert_eq!(text(sql, frames[0].source), "SELECT function +");
    assert!(frames[0].lexical_failure.is_none());
}
