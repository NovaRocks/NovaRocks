// SPDX-License-Identifier: Apache-2.0

//! Spans and traversal of programmatically constructed SQL syntax trees.

mod control_expr;
mod equivalence;
mod json;
mod name_chain;
mod predicate;
mod routine;
mod special_expr;
mod storage;
mod type_literal;

use novarocks_sql_parser::{Span, ast::*, build};

fn span(start: usize, end: usize) -> Span {
    Span::new(start, end)
}

#[test]
fn every_seed_node_retains_its_source_span() {
    let name = ObjectName {
        parts: vec![Ident {
            value: "catalog".to_owned(),
            quoted: false,
            span: span(0, 7),
        }],
        span: span(0, 7),
    };
    let type_name = TypeName {
        kind: TypeKind::Generic(GenericDataType {
            name: name.parts[0].clone(),
            arguments: AstVec::new(),
        }),
        span: span(0, 7),
    };
    let literal = Literal {
        kind: LiteralKind::Long {
            spelling: "42".to_owned(),
            parsed_value: ("42".to_owned()).parse::<i64>().unwrap(),
        },
        span: span(8, 10),
    };
    let expression = Expr::Literal(literal.clone());
    let statement = TrinoStatement::Commit(span(11, 24));

    assert_eq!(name.span, span(0, 7));
    assert_eq!(type_name.span, span(0, 7));
    assert_eq!(literal.span, span(8, 10));
    assert_eq!(expression.span(), span(8, 10));
    assert_eq!(statement.span(), span(11, 24));
}

#[test]
fn visitor_reaches_every_nested_node() {
    struct CountVisitor(usize);

    impl Visit for CountVisitor {
        fn visit_ident(&mut self, _: &Ident) {
            self.0 += 1;
        }

        fn visit_literal(&mut self, _: &Literal) {
            self.0 += 1;
        }
    }

    let expression = Expr::Binary(BinaryExpr {
        left_operand_span: span(0, 1),
        left: AstBox::new(Expr::Identifier(Ident {
            value: "a".to_owned(),
            quoted: false,
            span: span(0, 1),
        })),
        operator: BinaryOperator::Add,
        right: AstBox::new(Expr::FunctionCall(AstBox::new(FunctionCall {
            name: ObjectName {
                parts: vec![Ident {
                    value: "abs".to_owned(),
                    quoted: false,
                    span: span(4, 7),
                }],
                span: span(4, 7),
            },
            arguments: vec![Expr::Literal(Literal {
                kind: LiteralKind::Long {
                    spelling: "1".to_owned(),
                    parsed_value: ("1".to_owned()).parse::<i64>().unwrap(),
                },
                span: span(8, 9),
            })]
            .into_iter()
            .map(|value| build::call_argument(value, None))
            .collect(),
            processing_mode: None,
            distinct: false,
            order_by: None,
            filter: None,
            null_treatment: None,
            window: None,
            span: span(4, 10),
        }))),
        span: span(0, 10),
    });

    let mut visitor = CountVisitor(0);
    visitor.visit_expr(&expression);
    assert_eq!(visitor.0, 3);
}

#[test]
fn fold_rebuilds_nested_expressions() {
    struct Rename;

    impl Fold for Rename {
        fn fold_ident(&mut self, mut ident: Ident) -> Ident {
            if ident.value == "old" {
                ident.value = "new".to_owned();
            }
            ident
        }
    }

    let expression = Expr::Unary(UnaryExpr {
        operator: UnaryOperator::Not,
        expression: AstBox::new(Expr::Identifier(Ident {
            value: "old".to_owned(),
            quoted: false,
            span: span(1, 4),
        })),
        span: span(0, 5),
    });

    let expression = Rename.fold_expr(expression);
    assert_eq!(
        expression,
        Expr::Unary(UnaryExpr {
            operator: UnaryOperator::Not,
            expression: AstBox::new(Expr::Identifier(Ident {
                value: "new".to_owned(),
                quoted: false,
                span: span(1, 4),
            })),
            span: span(0, 5),
        })
    );
}
