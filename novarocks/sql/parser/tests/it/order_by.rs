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

use crate::fixtures::DebugSink;
use novarocks_sql_parser::{
    SYNTHETIC, Span, StructuralViolation, ValidateError, ast::*, build, printer,
};
use std::fmt::Write;

fn expression(source: &str) -> Expr {
    novarocks_sql_parser::parser::parse_expression(source).unwrap()
}

fn query(source: &str) -> Query {
    novarocks_sql_parser::parser::parse_query(source).unwrap()
}

fn select(query: &Query) -> &Select {
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("select");
    };
    select
}

#[test]
fn all_three_order_owners_capture_their_real_keyword_and_original_keys() {
    let source = "SELECT x FROM t ORDER /* clause */ BY x, \"Last\" DESC NULLS LAST LIMIT 2";
    let query = query(source);
    assert!(query.modifiers.order_by.is_none());
    let order = select(&query).modifiers.order_by.as_ref().unwrap();
    assert_eq!(
        &source[order.span.start()..order.span.end()],
        "ORDER /* clause */ BY x, \"Last\" DESC NULLS LAST"
    );
    assert_eq!(order.items.len(), 2);
    let (first, last) = (&order.items[0], &order.items[1]);
    assert_eq!(
        (first.ordering, first.null_ordering),
        (SortOrdering::Ascending, NullOrdering::Undefined)
    );
    assert_eq!(
        (last.ordering, last.null_ordering),
        (SortOrdering::Descending, NullOrdering::Last)
    );
    let Expr::Identifier(name) = &last.sort_key else {
        panic!("original quoted key");
    };
    assert_eq!((name.value.as_str(), name.quoted), ("Last", true));
    assert_eq!(&source[name.span.start()..name.span.end()], "\"Last\"");
    assert_eq!(
        &source[last.span.start()..last.span.end()],
        "\"Last\" DESC NULLS LAST"
    );

    for (source, expected, window) in [
        (
            "f(v ORDER /* call */ BY k DESC, b)",
            "ORDER /* call */ BY k DESC, b",
            false,
        ),
        (
            "f(v) OVER (PARTITION BY p ORDER /* window */ BY k NULLS FIRST, b DESC ROWS 1 PRECEDING)",
            "ORDER /* window */ BY k NULLS FIRST, b DESC",
            true,
        ),
    ] {
        let expression = expression(source);
        let Expr::FunctionCall(call) = &expression else {
            panic!("call");
        };
        let order = if window {
            match call.window.as_ref().unwrap() {
                Window::Specification(spec) => spec.order_by.as_ref().unwrap(),
                _ => panic!("specification"),
            }
        } else {
            call.order_by.as_ref().unwrap()
        };
        assert_eq!(&source[order.span.start()..order.span.end()], expected);
        assert_eq!(
            &source[order.items[0].sort_key.span().start()..order.items[0].sort_key.span().end()],
            "k"
        );
        assert_eq!(
            &source[order.items[1].sort_key.span().start()..order.items[1].sort_key.span().end()],
            "b"
        );
    }
}

#[test]
fn sort_defaults_and_shared_hooks_preserve_all_non_span_syntax_facts() {
    let implicit = expression("f(v ORDER BY k, b DESC)");
    let explicit = expression("f(v ORDER BY k ASC, b DESC)");
    assert!(implicit.syntax_eq(&explicit));
    for source in [
        "f(v ORDER BY k NULLS FIRST, b DESC)",
        "f(v ORDER BY k NULLS LAST, b DESC)",
        "f(v ORDER BY b, k DESC)",
        "f(v)",
    ] {
        assert!(!implicit.syntax_eq(&expression(source)), "{source}");
    }
    let Expr::FunctionCall(call) = &implicit else {
        panic!("call");
    };
    let order = call.order_by.as_ref().unwrap();
    // The shared hook observes the original key occurrences, not rebuilt ASTs.
    struct Identities(Vec<*const Expr>);
    impl Visit for Identities {
        fn visit_sort_item(&mut self, item: &SortItem) {
            self.0.push(&item.sort_key);
            walk_sort_item(self, item);
        }
    }
    let mut identities = Identities(Vec::new());
    identities.visit_expr(&implicit);
    assert_eq!(
        identities.0,
        vec![
            &order.items[0].sort_key as *const Expr,
            &order.items[1].sort_key as *const Expr
        ]
    );
    struct Rename;
    impl Fold for Rename {
        fn fold_ident(&mut self, mut ident: Ident) -> Ident {
            ident.value.push_str("_new");
            ident
        }
    }
    let folded = Rename.fold_order_by(order.clone());
    for (original, changed) in order.items.iter().zip(folded.items.iter()) {
        let (Expr::Identifier(before), Expr::Identifier(after)) =
            (&original.sort_key, &changed.sort_key)
        else {
            panic!("identifiers");
        };
        assert_eq!(after.value, format!("{}_new", before.value));
        assert_eq!(
            (
                after.quoted,
                after.span,
                changed.span,
                changed.ordering,
                changed.null_ordering
            ),
            (
                before.quoted,
                before.span,
                original.span,
                original.ordering,
                original.null_ordering
            )
        );
    }
    let mut shifted = order.clone();
    shifted.span = Span::new(1000, 1001);
    for item in &mut shifted.items {
        item.span = Span::new(2000, 2001);
    }
    assert!(order.syntax_eq(&shifted));
    assert!(!order.syntax_eq(&folded));
}

#[test]
fn checked_build_and_public_validation_reject_each_empty_order_owner() {
    assert_eq!(
        build::order_by(Vec::new()).unwrap_err(),
        build::BuildError::EmptyOrderBy
    );
    let key = build::identifier(build::ident_at("key", true, Span::new(3, 8)));
    let item = build::sort_item(key.clone(), SortOrdering::Descending, NullOrdering::First);
    let built = build::order_by(vec![item]).unwrap();
    assert_eq!(built.span, SYNTHETIC);
    assert_eq!(built.items[0].sort_key, key);
    assert_eq!(
        (built.items[0].ordering, built.items[0].null_ordering),
        (SortOrdering::Descending, NullOrdering::First)
    );

    for owner in 0..3 {
        let mut query = query("SELECT f(v) OVER (ORDER BY k)");
        let SetExpr::Select(select) = query.body.as_mut() else {
            panic!("select");
        };
        let empty = OrderBy {
            items: AstVec::new(),
            span: Span::new(41, 49),
        };
        if owner == 0 {
            select.modifiers.order_by = Some(empty);
        } else {
            let SelectItem::SingleColumn(column) = &mut select.projection[0] else {
                panic!("unaliased function call");
            };
            let Expr::FunctionCall(call) = &mut column.expression else {
                panic!("unaliased function call");
            };
            if owner == 1 {
                call.order_by = Some(empty);
            } else {
                let Window::Specification(spec) = call.window.as_mut().unwrap() else {
                    panic!("specification");
                };
                spec.order_by = Some(empty);
            }
        }
        assert_eq!(
            validate_statement(&TrinoStatement::Query(query)),
            Err(ValidateError::InvalidStructure {
                violation: StructuralViolation::EmptyOrderBy,
                span: Span::new(41, 49)
            })
        );
    }
}

#[test]
fn actual_function_order_by_owning_cycle_keeps_deep_traits_move_and_drop() {
    const DEPTH: i64 = 20_000;
    let mut tree = build::integer(7);
    for marker in 1..=DEPTH {
        let ordering = if marker % 2 == 0 {
            SortOrdering::Ascending
        } else {
            SortOrdering::Descending
        };
        let null_ordering = match marker % 3 {
            0 => NullOrdering::First,
            1 => NullOrdering::Last,
            _ => NullOrdering::Undefined,
        };
        let item = build::sort_item(tree, ordering, null_ordering);
        let mut order_by = build::order_by(vec![item]).unwrap();
        order_by.span = Span::new(15, 95);
        let name = build::object_name(vec![build::ident("deep_order", false)]).unwrap();
        tree = build::function(name, Vec::new());
        let Expr::FunctionCall(call) = &mut tree else {
            unreachable!()
        };
        call.order_by = Some(order_by);
        call.span = Span::new(10, 100);
    }
    let mut copy = tree.clone();
    assert_eq!(tree, copy);
    let mut sink = DebugSink::default();
    write!(&mut sink, "{tree:?}").unwrap();
    assert!(sink.bytes > DEPTH as usize);
    let mut cursor = &mut copy;
    for marker in (1..=DEPTH).rev() {
        let Expr::FunctionCall(call) = cursor else {
            panic!("actual call/order-by cycle")
        };
        assert!(call.arguments.is_empty());
        assert!(call.filter.is_none());
        assert!(call.window.is_none());
        assert_eq!(call.name.parts[0].value, "deep_order");
        assert_eq!(call.span, Span::new(10, 100));
        let order_by = call.order_by.as_mut().unwrap();
        assert_eq!(order_by.span, Span::new(15, 95));
        assert_eq!(order_by.items.len(), 1);
        let item = &mut order_by.items[0];
        assert_eq!(
            item.span,
            if marker == 1 {
                SYNTHETIC
            } else {
                Span::new(10, 100)
            }
        );
        assert_eq!(
            item.ordering,
            if marker % 2 == 0 {
                SortOrdering::Ascending
            } else {
                SortOrdering::Descending
            }
        );
        assert_eq!(
            item.null_ordering,
            match marker % 3 {
                0 => NullOrdering::First,
                1 => NullOrdering::Last,
                _ => NullOrdering::Undefined,
            }
        );
        cursor = &mut item.sort_key;
    }
    let Expr::Literal(literal) = cursor else {
        panic!("original terminal sort key")
    };
    assert!(matches!(
        literal.kind,
        LiteralKind::Long {
            parsed_value: 7,
            ..
        }
    ));
    literal.kind = LiteralKind::Long {
        spelling: "8".into(),
        parsed_value: 8,
    };
    assert_ne!(tree, copy);
    drop(copy);
    let Expr::FunctionCall(call) = tree else {
        unreachable!()
    };
    let order_by = call.into_inner().order_by.unwrap();
    assert_eq!(order_by.span, Span::new(15, 95));
    let items = order_by.items.into_inner();
    assert_eq!(items.len(), 1);
    let item = items.into_iter().next().unwrap();
    drop(item.sort_key);
}

#[test]
fn actual_function_order_by_preserves_facts_and_deep_semantic_children() {
    fn call(items: Vec<SortItem>) -> Expr {
        let name = build::object_name(vec![build::ident("deep_order", false)]).unwrap();
        let mut expression = build::function(name, Vec::new());
        let Expr::FunctionCall(call) = &mut expression else {
            unreachable!()
        };
        call.order_by = Some(build::order_by(items).unwrap());
        expression
    }
    assert!(matches!(
        build::order_by(Vec::new()),
        Err(build::BuildError::EmptyOrderBy)
    ));
    let ordered = call(vec![
        build::sort_item(
            build::identifier(build::ident("quoted key", true)),
            SortOrdering::Ascending,
            NullOrdering::Undefined,
        ),
        build::sort_item(
            build::integer(9),
            SortOrdering::Descending,
            NullOrdering::Last,
        ),
    ]);
    let mut absent = ordered.clone();
    let Expr::FunctionCall(node) = &mut absent else {
        unreachable!()
    };
    node.order_by = None;
    assert!(!ordered.syntax_eq(&absent));
    for null_ordering in [NullOrdering::First, NullOrdering::Last] {
        let mut changed = ordered.clone();
        let Expr::FunctionCall(node) = &mut changed else {
            unreachable!()
        };
        node.order_by.as_mut().unwrap().items[0].null_ordering = null_ordering;
        assert!(!ordered.syntax_eq(&changed));
    }
    let mut descending = ordered.clone();
    let Expr::FunctionCall(node) = &mut descending else {
        unreachable!()
    };
    node.order_by.as_mut().unwrap().items[0].ordering = SortOrdering::Descending;
    assert!(!ordered.syntax_eq(&descending));
    let mut reversed = ordered.clone();
    let Expr::FunctionCall(node) = &mut reversed else {
        unreachable!()
    };
    node.order_by.as_mut().unwrap().items.swap(0, 1);
    assert!(!ordered.syntax_eq(&reversed));
    let mut unquoted = ordered.clone();
    let Expr::FunctionCall(node) = &mut unquoted else {
        unreachable!()
    };
    let Expr::Identifier(key) = &mut node.order_by.as_mut().unwrap().items[0].sort_key else {
        unreachable!()
    };
    key.quoted = false;
    assert!(!ordered.syntax_eq(&unquoted));

    #[derive(Clone, Debug, Eq, PartialEq)]
    enum Event {
        Name(String, bool),
        Sort(SortOrdering, NullOrdering),
        Number(i64),
    }
    #[derive(Default)]
    struct Events(Vec<Event>);
    impl Visit for Events {
        fn visit_ident(&mut self, node: &Ident) {
            self.0.push(Event::Name(node.value.clone(), node.quoted));
        }
        fn visit_literal(&mut self, node: &Literal) {
            let LiteralKind::Long {
                spelling,
                parsed_value,
            } = &node.kind
            else {
                panic!("fixture Long")
            };
            assert_eq!(spelling, &parsed_value.to_string());
            self.0.push(Event::Number(*parsed_value));
        }
        fn visit_sort_item(&mut self, node: &SortItem) {
            self.0.push(Event::Sort(node.ordering, node.null_ordering));
            walk_sort_item(self, node);
        }
    }
    const DEPTH: i64 = 20_000;
    const LEAF: i64 = 1_000_000;
    let mut tree = build::integer(LEAF);
    for marker in 1..=DEPTH {
        let ordering = if marker % 2 == 0 {
            SortOrdering::Ascending
        } else {
            SortOrdering::Descending
        };
        let null_ordering = match marker % 3 {
            0 => NullOrdering::First,
            1 => NullOrdering::Last,
            _ => NullOrdering::Undefined,
        };
        tree = call(vec![
            build::sort_item(build::integer(marker), ordering, null_ordering),
            build::sort_item(tree, SortOrdering::Descending, NullOrdering::Last),
        ]);
    }
    let mut expected = Vec::new();
    for marker in (1..=DEPTH).rev() {
        expected.push(Event::Name("deep_order".into(), false));
        expected.push(Event::Sort(
            if marker % 2 == 0 {
                SortOrdering::Ascending
            } else {
                SortOrdering::Descending
            },
            match marker % 3 {
                0 => NullOrdering::First,
                1 => NullOrdering::Last,
                _ => NullOrdering::Undefined,
            },
        ));
        expected.push(Event::Number(marker));
        expected.push(Event::Sort(SortOrdering::Descending, NullOrdering::Last));
    }
    expected.push(Event::Number(LEAF));
    let mut actual = Events::default();
    actual.visit_expr(&tree);
    assert_eq!(actual.0, expected);
    let printed = printer::print_expression(&tree).unwrap();
    assert_eq!(printed.matches("ORDER BY").count(), DEPTH as usize);
    assert_eq!(printed.matches("deep_order(").count(), DEPTH as usize);
    let leaf_text = LEAF.to_string();
    assert_eq!(printed.matches(leaf_text.as_str()).count(), 1);
    struct Relocate;
    impl Fold for Relocate {
        fn fold_function_call(&mut self, node: FunctionCall) -> FunctionCall {
            let mut node = fold_function_call(self, node);
            node.span = Span::new(101, 201);
            node
        }
        fn fold_order_by(&mut self, node: OrderBy) -> OrderBy {
            let mut node = fold_order_by(self, node);
            node.span = Span::new(111, 191);
            node
        }
        fn fold_sort_item(&mut self, node: SortItem) -> SortItem {
            let mut node = fold_sort_item(self, node);
            node.span = Span::new(121, 181);
            node
        }
        fn fold_ident(&mut self, mut node: Ident) -> Ident {
            node.span = Span::new(131, 171);
            node
        }
        fn fold_literal(&mut self, mut node: Literal) -> Literal {
            node.span = Span::new(141, 161);
            node
        }
    }
    let relocated = Relocate.fold_expr(tree.clone());
    assert!(tree.syntax_eq(&relocated));
    assert_ne!(tree, relocated);
    let mut actual = Events::default();
    actual.visit_expr(&relocated);
    assert_eq!(actual.0, expected);
    struct Change;
    impl Fold for Change {
        fn fold_ident(&mut self, mut node: Ident) -> Ident {
            node.value.push('!');
            node
        }
        fn fold_literal(&mut self, mut node: Literal) -> Literal {
            let LiteralKind::Long { parsed_value, .. } = &node.kind else {
                unreachable!()
            };
            let next = *parsed_value + 1;
            node.kind = LiteralKind::Long {
                spelling: next.to_string(),
                parsed_value: next,
            };
            node
        }
        fn fold_sort_item(&mut self, node: SortItem) -> SortItem {
            let mut node = fold_sort_item(self, node);
            node.ordering = match node.ordering {
                SortOrdering::Ascending => SortOrdering::Descending,
                SortOrdering::Descending => SortOrdering::Ascending,
            };
            node.null_ordering = match node.null_ordering {
                NullOrdering::First => NullOrdering::Last,
                NullOrdering::Last => NullOrdering::First,
                NullOrdering::Undefined => NullOrdering::Undefined,
            };
            node
        }
    }
    let changed = Change.fold_expr(relocated);
    assert!(!tree.syntax_eq(&changed));
    let expected_changed = expected
        .into_iter()
        .map(|event| match event {
            Event::Name(mut value, quoted) => {
                value.push('!');
                Event::Name(value, quoted)
            }
            Event::Number(value) => Event::Number(value + 1),
            Event::Sort(ordering, null_ordering) => Event::Sort(
                match ordering {
                    SortOrdering::Ascending => SortOrdering::Descending,
                    SortOrdering::Descending => SortOrdering::Ascending,
                },
                match null_ordering {
                    NullOrdering::First => NullOrdering::Last,
                    NullOrdering::Last => NullOrdering::First,
                    NullOrdering::Undefined => NullOrdering::Undefined,
                },
            ),
        })
        .collect::<Vec<_>>();
    let mut actual = Events::default();
    actual.visit_expr(&changed);
    assert_eq!(actual.0, expected_changed);
    let statement = TrinoStatement::Query(build::query(SetExpr::Select(AstBox::new(
        build::select(vec![build::item(changed, None)], None, None, None).unwrap(),
    ))));
    validate_statement(&statement).unwrap();
    drop(statement);
    drop(tree);
}
