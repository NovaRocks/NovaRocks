// SPDX-License-Identifier: Apache-2.0

use novarocks_sql_parser::{SYNTHETIC, Span, ast::*, build};

fn span(start: usize) -> Span {
    Span::new(start, start + 1)
}

fn ident(value: &str, start: usize) -> Ident {
    Ident {
        value: value.to_owned(),
        quoted: false,
        span: span(start),
    }
}

fn number(value: &str, start: usize) -> Expr {
    Expr::Literal(Literal {
        kind: LiteralKind::Long {
            spelling: value.to_owned(),
            parsed_value: (value.to_owned()).parse::<i64>().unwrap(),
        },
        span: span(start),
    })
}

fn sample_expr(start: usize) -> Expr {
    Expr::FunctionCall(AstBox::new(FunctionCall {
        name: ObjectName {
            parts: vec![ident("catalog", start), ident("f", start + 1)],
            span: span(start + 2),
        },
        arguments: vec![
            {
                let mut bridge = build::function(
                    ObjectName {
                        parts: vec![build::ident("json_query", false)],
                        span: SYNTHETIC,
                    },
                    vec![
                        Expr::Dereference(AstBox::new(DereferenceExpr {
                            base: Expr::Identifier(ident("t", start + 3)),
                            field: Some(ident("payload", start + 4)),
                            span: span(start + 5),
                        })),
                        Expr::Literal(Literal {
                            kind: LiteralKind::String("name".to_owned()),
                            span: span(start + 6),
                        }),
                    ],
                );
                let Expr::FunctionCall(call) = &mut bridge else {
                    unreachable!()
                };
                call.span = span(start + 7);
                bridge
            },
            Expr::Literal(Literal {
                kind: LiteralKind::String(",".to_owned()),
                span: span(start + 10),
            }),
        ]
        .into_iter()
        .map(|value| build::call_argument(value, None))
        .collect(),
        processing_mode: None,
        distinct: true,
        order_by: Some(OrderBy {
            items: vec![SortItem {
                sort_key: number("1", start + 8),
                ordering: SortOrdering::Descending,
                null_ordering: NullOrdering::Last,
                span: span(start + 9),
            }]
            .into(),
            span: span(start + 9),
        }),
        filter: Some(Expr::Predicated(AstBox::new(PredicatedExpr {
            value: Expr::Identifier(ident("present", start + 11)),
            predicate: Predicate::IsNull(IsNullPredicate {
                negated: true,
                span: span(start + 12),
            }),
            span: span(start + 12),
        }))),
        null_treatment: Some(NullTreatment::IgnoreNulls),
        window: Some(Window::Specification(AstBox::new(WindowSpecification {
            existing_window_name: Some(ident("base", start + 13)),
            partition_by: vec![Expr::Identifier(ident("k", start + 14))].into(),
            order_by: Some(OrderBy {
                items: vec![SortItem {
                    sort_key: Expr::Identifier(ident("ts", start + 15)),
                    ordering: SortOrdering::Ascending,
                    null_ordering: NullOrdering::Last,
                    span: span(start + 16),
                }]
                .into(),
                span: span(start + 16),
            }),
            window_frame: Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start_bound: WindowFrameBound::Preceding(
                    Some(number("2", start + 17)),
                    span(start + 18),
                ),
                end_bound: Some(WindowFrameBound::CurrentRow(span(start + 19))),
                exclusion: WindowFrameExclusion::Ties,
                measures: AstVec::new(),
                after_match_skip_to: None,
                pattern_search_mode: None,
                pattern: None,
                subsets: AstVec::new(),
                variable_definitions: AstVec::new(),
                span: span(start + 20),
            }),
            span: span(start + 21),
        }))),
        span: span(start + 22),
    }))
}

fn sample_query(start: usize) -> Query {
    Query {
        session_properties: AstVec::new(),
        functions: AstVec::new(),
        with: Some(With {
            recursive: true,
            ctes: (vec![Cte {
                name: ident("seed", start),
                columns: Some(vec![ident("value", start + 1)]),
                query: AstBox::new(Query {
                    session_properties: AstVec::new(),
                    functions: AstVec::new(),
                    with: None,
                    body: AstBox::new(SetExpr::Values(Values {
                        rows: (vec![vec![number("1", start + 2)]])
                            .into_iter()
                            .map(|cells| {
                                Expr::Row(RowExpr {
                                    fields: cells
                                        .into_iter()
                                        .map(|expression| RowField {
                                            name: None,
                                            span: expression.span(),
                                            expression,
                                        })
                                        .collect(),
                                    span: span(start + 3),
                                })
                            })
                            .collect(),
                        span: span(start + 3),
                    })),
                    modifiers: Default::default(),
                    span: span(start + 4),
                }),
                span: span(start + 5),
            }])
            .into(),
            span: span(start + 6),
        }),
        body: AstBox::new(SetExpr::Select(AstBox::new(Select {
            projection: (vec![SelectItem::SingleColumn(AstBox::new(SingleColumn {
                expression: sample_expr(start + 9),
                alias: Some(ident("result", start + 10)),
                span: span(start + 11),
            }))])
            .into(),
            from: None,
            selection: None,
            group_by: Some(GroupBy {
                distinct: false,
                elements: vec![GroupingElement::Simple(SimpleGroupBy {
                    columns: vec![Expr::Identifier(ident("k", start + 12))].into(),
                    span: span(start + 13),
                })]
                .into(),
                span: span(start + 13),
            }),
            having: None,
            windows: AstVec::new(),
            modifiers: QueryModifiers {
                order_by: Some(OrderBy {
                    items: vec![SortItem {
                        sort_key: Expr::Identifier(ident("result", start + 15)),
                        ordering: SortOrdering::Descending,
                        null_ordering: NullOrdering::First,
                        span: span(start + 16),
                    }]
                    .into(),
                    span: span(start + 16),
                }),
                limit: Some(QueryLimit::FetchFirst(FetchFirst {
                    row_count: Some(number("4", start + 20)),
                    with_ties: true,
                    span: span(start + 21),
                })),
                offset: Some(Offset {
                    row_count: number("3", start + 18),
                    span: span(start + 19),
                }),
            },
            span: span(start + 14),
            distinct: true,
        }))),
        modifiers: Default::default(),
        span: span(start + 22),
    }
}

#[test]
fn recursive_comparison_ignores_every_span() {
    let left = sample_query(0);
    let right = sample_query(1_000);

    assert_ne!(left, right);
    assert!(syntax_eq_query(&left, &right));
    assert!(left.syntax_eq(&right));
}

#[test]
fn recursive_comparison_preserves_nested_syntax_facts() {
    let left = sample_query(0);
    let mut right = sample_query(1_000);
    let SetExpr::Select(select) = right.body.as_mut() else {
        panic!("SELECT")
    };
    let Some(QueryLimit::FetchFirst(fetch)) = select.modifiers.limit.as_mut() else {
        panic!("fixture has FETCH FIRST");
    };
    fetch.with_ties = false;

    assert!(!syntax_eq_query(&left, &right));
}

#[test]
fn expression_comparison_distinguishes_non_span_changes() {
    let left = sample_expr(0);
    let mut right = sample_expr(1_000);
    let Expr::FunctionCall(call) = &mut right else {
        panic!("fixture must remain a function call");
    };
    call.null_treatment = Some(NullTreatment::RespectNulls);

    assert!(!syntax_eq_expr(&left, &right));
}
