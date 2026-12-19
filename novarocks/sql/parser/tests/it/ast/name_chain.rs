// SPDX-License-Identifier: Apache-2.0

use novarocks_sql_parser::{
    SYNTHETIC, Span,
    ast::{AstBox, DereferenceExpr, Expr, identifier_chain_observed},
    build,
};

#[test]
fn view_borrows_original_identifiers_and_observes_each_real_expression() {
    let source = build::column(
        build::ident_at("table", true, Span::new(1, 8)),
        build::ident_at("column", true, Span::new(9, 17)),
    );
    let mut observed = Vec::new();
    let view = identifier_chain_observed(&source, |node| {
        observed.push(node);
        Ok::<_, ()>(())
    })
    .unwrap()
    .unwrap();
    let Expr::Dereference(node) = &source else {
        unreachable!()
    };
    let Expr::Identifier(first) = &node.base else {
        unreachable!()
    };
    assert_eq!(view.len(), 2);
    assert!(!view.is_empty());
    assert!(std::ptr::eq(view.first(), first));
    assert!(std::ptr::eq(view.last(), node.field.as_ref().unwrap()));
    assert!(std::ptr::eq(observed[0], &source));
    assert!(std::ptr::eq(observed[1], &node.base));
    let values = view
        .iter_rev()
        .map(|id| (id.value.as_str(), id.quoted, id.span))
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            ("column", true, Span::new(9, 17)),
            ("table", true, Span::new(1, 8))
        ]
    );
    let mut visits = Vec::new();
    let marker = String::from("original observer refusal");
    let error = identifier_chain_observed(&source, |node| {
        visits.push(node);
        Err::<(), _>(&marker)
    })
    .err()
    .unwrap();
    assert!(std::ptr::eq(error, &marker));
    assert_eq!(visits.len(), 1);
    assert!(std::ptr::eq(visits[0], &source));
}

#[test]
fn nested_computed_and_absent_fields_are_not_flattened_to_names() {
    let plain = build::identifier(build::ident("base", false));
    let missing = Expr::Dereference(AstBox::new(DereferenceExpr {
        base: plain.clone(),
        field: None,
        span: SYNTHETIC,
    }));
    for source in [missing, build::integer(7)] {
        assert!(
            identifier_chain_observed(&source, |_| Ok::<_, ()>(()))
                .unwrap()
                .is_none()
        );
    }
}
