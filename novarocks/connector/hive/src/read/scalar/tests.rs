// SPDX-License-Identifier: Apache-2.0

//! Check the two conversion stages independently, including cases where
//! passing the original Parquet value to the table would give another result.
use super::*;
use Scalar::*;
use Value as V;
use coercion::convert;
fn text(s: &str) -> Value<'_> {
    V::Text(Cow::Borrowed(s))
}

#[test]
fn coercion_overflow_depends_on_the_source() {
    assert_eq!(convert(text("128"), Tinyint).unwrap(), Some(V::Int(-128)));
    assert_eq!(
        convert(text("32768"), Smallint).unwrap(),
        Some(V::Int(-32768))
    );
    assert_eq!(convert(text("2147483648"), Tinyint).unwrap(), None);
    assert_eq!(convert(V::Decimal(1280, 1), Tinyint).unwrap(), None);
    assert_eq!(
        convert(V::Decimal(-1279, 1), Tinyint).unwrap(),
        Some(V::Int(-127))
    );
    assert_eq!(convert(V::Int(100), Decimal(3, 1)).unwrap(), None);
    assert!(convert(V::Decimal(9995, 2), Decimal(3, 1)).is_err());
    assert_eq!(
        convert(V::Decimal(-125, 2), Decimal(3, 1)).unwrap(),
        Some(V::Decimal(-13, 1))
    );
    assert_eq!(
        convert(V::Real(1.25), Decimal(3, 1)).unwrap(),
        Some(V::Decimal(13, 1))
    );
    assert_eq!(
        convert(V::Double(0.005), Decimal(3, 2)).unwrap(),
        Some(V::Decimal(1, 2))
    );
    assert!(convert(V::Double(f64::INFINITY), Decimal(3, 2)).is_err());
    assert!(convert(V::Int(1 << 52), Double).is_err());
    assert_eq!(
        convert(V::Int(-(1 << 52)), Double).unwrap(),
        Some(V::Double(-4503599627370496.))
    );
}

#[test]
fn text_rules_distinguish_hive_sources() {
    assert_eq!(convert(text("é山 z"), Char(3)).unwrap(), Some(text("é山")));
    assert_eq!(
        convert(text("a  z"), Varchar(3)).unwrap(),
        Some(text("a  "))
    );
    assert_eq!(
        convert(V::Binary(b"a\xffb"), Varchar(2)).unwrap(),
        Some(text("a�"))
    );
    assert_eq!(
        convert(V::Bool(false), String).unwrap(),
        Some(text("FALSE"))
    );
    assert!(convert(V::Int(-25), Varchar(2)).is_err());
    assert_eq!(convert(V::Real(0.1), String).unwrap(), Some(text("0.1")));
    assert_eq!(convert(V::Double(-0.), String).unwrap(), Some(text("-0.0")));
    assert_eq!(
        convert(V::Decimal(-5, 3), String).unwrap(),
        Some(text("-0.005"))
    );
    for input in ["", "NO", "off", "False", "0"] {
        assert_eq!(convert(text(input), Boolean).unwrap(), Some(V::Bool(false)));
    }
    assert_eq!(
        convert(text("other"), Boolean).unwrap(),
        Some(V::Bool(true))
    );
    assert_eq!(convert(text("oops"), Double).unwrap(), None);
}

#[test]
fn intermediate_decimal_rounding_cannot_be_elided() {
    let physical = Physical::Decimal(4, 3);
    let raw = Raw::Int32(vec![1249]);
    let intermediate = physical.decode(&raw, 0, Decimal(3, 2), Zone::UTC).unwrap();
    assert_eq!(intermediate, V::Decimal(125, 2));
    assert_eq!(
        convert(intermediate, Decimal(2, 1)).unwrap(),
        Some(V::Decimal(13, 1))
    );
    assert_eq!(
        physical.decode(&raw, 0, Decimal(2, 1), Zone::UTC).unwrap(),
        V::Decimal(12, 1)
    );
    assert!(
        Physical::Integer
            .decode(&Raw::Int32(vec![128]), 0, Tinyint, Zone::UTC)
            .is_err()
    );
    assert_eq!(numeric::coefficient(&[0xff, 0x80]).unwrap(), -128);
    assert_eq!(numeric::coefficient(&[0, 0x80]).unwrap(), 128);
    assert!(numeric::coefficient(&[1; 17]).is_err());
}

#[test]
fn non_orc_float_grammar_and_rounding_are_width_specific() {
    for bad in ["inf", "nan", "1_000", "Infinityd", "\u{a0}2", ""] {
        assert_eq!(convert(text(bad), Float).unwrap(), None);
        assert_eq!(convert(text(bad), Double).unwrap(), None);
    }
    assert_eq!(
        convert(text(" 0x1.8p1f "), Float).unwrap(),
        Some(V::Real(3.0))
    );
    assert_eq!(
        convert(text("+1.25d"), Double).unwrap(),
        Some(V::Double(1.25))
    );
    assert_eq!(
        convert(text("-Infinity"), Double).unwrap(),
        Some(V::Double(f64::NEG_INFINITY))
    );
    assert!(matches!(convert(text("NaN"), Float).unwrap(), Some(V::Real(f)) if f.is_nan()));
    // Just above a binary32 midpoint. Rounding to binary64 first loses the difference.
    assert_eq!(
        convert(text("1.000000059604644775390626"), Float).unwrap(),
        Some(V::Real(f32::from_bits(0x3f800001)))
    );
}

#[test]
fn parquet_annotations_constrain_the_intermediate_type() {
    use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};
    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type(
            "message physical {
            optional int32 posted (DATE);
            optional int32 amount (DECIMAL(9,2));
            optional int64 raw;
            optional int64 event (TIMESTAMP(MICROS,true));
            optional binary flag (UTF8);
            optional int96 legacy;
            optional fixed_len_byte_array(4) total (DECIMAL(9,0));
        }",
        )
        .unwrap(),
    ));
    for (i, read) in [
        (0, Date),
        (1, Decimal(12, 1)),
        (2, Bigint),
        (3, Timestamp(9)),
        (4, String),
        (5, Timestamp(3)),
        (6, Bigint),
    ] {
        Physical::bind(&schema.column(i), read).unwrap();
    }
    for (i, read) in [
        (0, Integer),
        (1, Bigint),
        (2, Timestamp(9)),
        (3, Date),
        (4, Boolean),
        (5, Bigint),
    ] {
        assert!(Physical::bind(&schema.column(i), read).is_err());
    }
    let amount = Physical::bind(&schema.column(1), Decimal(12, 1)).unwrap();
    assert!(
        amount
            .decode(
                &Raw::Int32(vec![1_000_000_000]),
                0,
                Decimal(12, 1),
                Zone::UTC
            )
            .is_err()
    );
    let flag = Leaf::bind(&schema.column(4), String, Bigint).unwrap();
    let column = ParquetLeafColumn {
        values: Raw::Binary(vec!["1".into(), "invalid".into(), "3".into()]),
        definitions: vec![1, 0, 1, 1],
        repetitions: vec![],
    };
    let values = flag.array(&column, 4, 0, Zone::UTC).unwrap();
    assert_eq!(
        values
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap(),
        &arrow_array::Int64Array::from(vec![Some(1), None, None, Some(3)])
    );
    let binary = Raw::Binary(vec![vec![0xff].into()]);
    assert!(
        Physical::Bytes
            .decode(&binary, 0, String, Zone::UTC)
            .is_err()
    );
    assert_eq!(
        Physical::Bytes
            .decode(&binary, 0, Binary, Zone::UTC)
            .unwrap(),
        V::Binary(&[0xff])
    );
}
