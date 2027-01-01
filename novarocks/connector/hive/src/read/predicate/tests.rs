// SPDX-License-Identifier: Apache-2.0

//! Exercise the private file constraint payload before decoding the footer.
use super::*;

fn root(ordinal: usize, ty: Scalar) -> FieldRead {
    FieldRead {
        name: format!("c{ordinal}"),
        ordinal,
        ty: PhysicalType::File(HiveType::Scalar(ty)),
        paths: vec![],
    }
}

#[test]
fn a_bound_scan_preserves_holes_endpoints_and_nulls_in_projection_order() {
    let typed = [
        (Scalar::Boolean, Value::Boolean(false)),
        (Scalar::Tinyint, Value::TinyInt(-1)),
        (Scalar::Smallint, Value::SmallInt(300)),
        (Scalar::Integer, Value::Integer(48_000)),
        (Scalar::Bigint, Value::BigInt(i64::MIN)),
        (Scalar::Date, Value::Date(-40)),
        (Scalar::String, Value::Varchar("北京".into())),
    ];
    let mut columns = Vec::new();
    let mut by_name = BTreeMap::new();
    for (ordinal, (ty, value)) in typed.into_iter().enumerate() {
        let field = root(ordinal, ty);
        by_name.insert(field.name.clone(), Domain::single_value(value).unwrap());
        columns.push(field);
    }
    let range = Range::try_new(
        Type::Integer,
        Bound::Exclusive(Value::Integer(1)),
        Bound::Inclusive(Value::Integer(5)),
    )
    .unwrap();
    columns.extend([root(7, Scalar::Integer), root(8, Scalar::Bigint)]);
    by_name.insert(
        "c7".into(),
        Domain::new(
            ValueSet::of_ranges(Type::Integer, vec![range, Range::equal(Value::Integer(9))])
                .unwrap(),
            true,
        ),
    );
    by_name.insert("c8".into(), Domain::only_null(Type::BigInt));
    by_name.insert("c9".into(), Domain::not_null(Type::BigInt));
    columns.reverse();
    let summary = TupleDomain::with_column_domains(by_name).unwrap();
    let filters = FileDomains::project(&columns, &summary);
    let bytes = serde_json::to_vec(&filters).unwrap();
    let read: FileDomains = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(read.0.len(), columns.len());
    let id = [42; 16];
    let current = read.intersect(id, TupleDomain::all()).unwrap();
    for c in columns {
        assert_eq!(
            current.domain_for(&Key(id, Some(c.ordinal))),
            summary.domain_for(&c.name)
        );
    }
    for (n, excluded) in [(1, true), (3, false), (5, false), (7, true), (9, false)] {
        let key = Key(id, Some(7));
        let exact = Domain::single_value(Value::Integer(n)).unwrap();
        let dynamic =
            TupleDomain::with_column_domains(BTreeMap::from([(key.clone(), exact.clone())]))
                .unwrap();
        let combined = read.intersect(id, dynamic).unwrap();
        assert_eq!(combined.is_none(), excluded);
        if !excluded {
            assert_eq!(combined.domain_for(&key), Some(&exact));
        }
    }
}

#[test]
fn incomparable_roots_do_not_acquire_a_file_bound() {
    let columns = [
        root(0, Scalar::Bigint),
        root(1, Scalar::Double),
        root(2, Scalar::Timestamp(9)),
        root(3, Scalar::Varchar(3)),
    ];
    let input = TupleDomain::with_column_domains(BTreeMap::from([
        ("c0".into(), Domain::not_null(Type::Integer)),
        ("c1".into(), Domain::not_null(Type::Double)),
        ("c2".into(), Domain::not_null(Type::TimestampNanos)),
        ("c3".into(), Domain::not_null(Type::Varchar)),
    ]))
    .unwrap();
    assert!(FileDomains::project(&columns, &input).0.is_empty());
}

#[test]
fn the_receiver_rejects_invalid_ranges_and_duplicate_columns() {
    let column = || Column {
        ordinal: 1,
        scalar: Scalar::Integer,
        nulls: false,
        ranges: vec![(Edge::Inclusive(Endpoint::Integer(3)), Edge::Unbounded)],
    };
    let decode =
        |c: Vec<Column>| serde_json::from_slice::<FileDomains>(&serde_json::to_vec(&c).unwrap());
    assert!(decode(vec![column(), column()]).is_err());
    assert!(
        decode(vec![Column {
            scalar: Scalar::Date,
            ..column()
        }])
        .is_err()
    );
}
