// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_types::ValueSet;

fn bind(
    fields: &[(&str, KeyType)],
    params: &[(&str, &str)],
    domains: TupleDomain<String>,
) -> Result<Projection, Error> {
    let keys = fields
        .iter()
        .enumerate()
        .map(|(ordinal, (name, ty))| FieldRead {
            paths: Vec::new(),
            name: (*name).into(),
            ordinal,
            ty: PhysicalType::Partition(*ty),
        })
        .collect::<Vec<_>>();
    let storage = Storage {
        location: Some("s3://west/sales/".into()),
        columns: None,
        input_format: None,
        output_format: None,
        compressed: None,
        serde: None,
        bucket_count: None,
        bucket_columns: None,
        sort_columns: None,
        parameters: None,
        skew: None,
        stored_as_subdirectories: None,
    };
    Projection::bind(
        &keys,
        &params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        &storage,
        &domains,
        "2024-03-01T00:15:35.512".parse().unwrap(),
    )
}

fn names(projection: &Projection) -> Vec<String> {
    projection
        .names(&FileCancellation::new())
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn filter(values: Vec<Value>) -> TupleDomain<String> {
    let set = ValueSet::of_values(values[0].value_type(), values).unwrap();
    TupleDomain::with_column_domains(BTreeMap::from([("p".into(), Domain::new(set, false))]))
        .unwrap()
}

fn directory(p: &Projection, name: &str) -> String {
    let plan = super::super::tests::plan(KeyType::String);
    p.partition(&plan, name)
        .unwrap()
        .storage
        .unwrap()
        .location
        .unwrap()
}

#[test]
fn projected_names_always_escape_but_templates_depend_on_suffix_and_prefix() {
    let raw = "a/b=+雪%#";
    let escaped = "a%2Fb%3D+雪%25%23";
    let key = [("p", KeyType::String)];
    for (template, want) in [
        (None, format!("s3://west/sales/p={escaped}/")),
        (Some("s3://east/p=${p}"), format!("s3://east/p={escaped}")),
        (Some("s3://east/p=${p}/"), format!("s3://east/p={escaped}/")),
        (Some("s3://east/${p}/"), format!("s3://east/{raw}/")),
        (
            Some("s3://east/${p}/p=${p}/"),
            format!("s3://east/{raw}/p={raw}/"),
        ),
    ] {
        let mut params = vec![("projection.p.type", "injected")];
        if let Some(t) = template {
            params.push(("storage.location.template", t));
        }
        let projected = bind(&key, &params, filter(vec![Value::Varchar(raw.into())])).unwrap();
        let expected = format!("p={escaped}");
        assert_eq!(names(&projected), [expected.as_str()]);
        assert_eq!(directory(&projected, &expected), want);
    }
    assert_eq!(
        escape("\"#%'*/:=?\\\x7f{[]^}\u{1f}"),
        "%22%23%25%27%2A%2F%3A%3D%3F%5C%7F%7B%5B%5D%5E}%1F"
    );
}

#[test]
fn same_anchor_aligns_relative_dates_and_replay_retains_hive_identity() {
    let params = [
        ("projection.p.type", "DATE"),
        ("projection.p.format", "yyyy/MM/dd"),
        ("projection.p.range", "NOW - 2 DAYS,NOW"),
        ("projection.p.interval.unit", "HOURS"),
        ("projection.p.interval", "12"),
    ];
    let projection = bind(&[("p", KeyType::Date)], &params, TupleDomain::all()).unwrap();
    for _ in 0..2 {
        assert_eq!(
            names(&projection),
            ["p=2024-02-28", "p=2024-02-29", "p=2024-03-01"]
        );
    }
    assert_eq!(
        directory(&projection, "p=2024-02-29"),
        "s3://west/sales/p=2024%2F02%2F29/"
    );
    let mut timed = params;
    timed[1].1 = "yyyyMMdd'T'HH:mm";
    timed[2].1 = "NOW-45MINUTES,NOW + 15 MINUTES";
    timed[3].1 = "minutes";
    timed[4].1 = "30";
    let projection = bind(&[("p", KeyType::String)], &timed, TupleDomain::all()).unwrap();
    assert_eq!(
        names(&projection),
        [
            "p=20240229T23%3A30",
            "p=20240301T00%3A00",
            "p=20240301T00%3A30"
        ]
    );
    timed[2].1 = "NOW - 1 SECOND,NOW";
    assert_eq!(
        names(&bind(&[("p", KeyType::String)], &timed, TupleDomain::all()).unwrap()),
        ["p=20240301T00%3A15"]
    );
}

#[test]
fn integer_bounds_keep_the_original_stride_and_width() {
    let params = [
        ("projection.p.type", "integer"),
        ("projection.p.range", "-3,2147483647"),
        ("projection.p.digits", "3"),
        ("projection.p.interval", "2"),
    ];
    let projected = bind(
        &[("p", KeyType::Integer)],
        &params,
        filter([-1, 0, 3, i32::MAX].map(Value::Integer).into()),
    )
    .unwrap();
    assert_eq!(names(&projected), ["p=-01", "p=003", "p=2147483647"]);
    let projected = bind(
        &[("p", KeyType::String)],
        &params,
        filter(
            ["-01", "1", "3", "003", "004"]
                .map(|s| Value::Varchar(s.into()))
                .into(),
        ),
    )
    .unwrap();
    assert_eq!(names(&projected), ["p=-01", "p=003"]);
}

#[test]
fn reject_ambiguous_and_non_advancing_properties() {
    let date = [
        ("projection.p.type", "date"),
        ("projection.p.range", "2024-01-01,2024-02-01"),
        ("projection.p.format", "yyyy-MM-dd"),
    ];
    for (key, value) in [
        ("interval.unit", "months"),
        ("interval", "0"),
        ("interval", "-1"),
        ("range", "2024-01-01,2024-01-01"),
        ("range", "NOW+1DAY,NOW"),
        ("range", "20240101,20240102"),
        ("format", "yyyy-MM"),
        ("format", "'yyyy-MM-dd"),
    ] {
        let mut bad = date.to_vec();
        let property = format!("projection.p.{key}");
        bad.push((&property, value));
        assert!(bind(&[("p", KeyType::Date)], &bad, TupleDomain::all()).is_err());
    }
    for invalid in [
        vec![("projection.p.type", "injected")],
        vec![
            ("projection.p.type", "enum"),
            ("projection.p.values", "a,b"),
        ],
        vec![
            ("projection.p.type", "integer"),
            ("projection.p.range", "1,2"),
            ("projection.p.interval", "0"),
        ],
        vec![
            ("projection.p.type", "integer"),
            ("projection.p.range", "1,2"),
            ("storage.location.template", "s3://a/${q}/"),
        ],
        vec![
            ("projection.p.type", "integer"),
            ("projection.p.range", "1,2"),
            ("storage.location.template", "s3://a/${p}/${q}/"),
        ],
        vec![],
    ] {
        assert!(bind(&[("p", KeyType::Bigint)], &invalid, TupleDomain::all()).is_err());
    }
}

#[test]
fn empty_dimension_and_cancel_do_not_walk_a_cartesian_product() {
    let fields = [
        ("p", KeyType::Integer),
        ("q", KeyType::Integer),
        ("r", KeyType::String),
    ];
    let mut params = [
        ("projection.p.type", "integer"),
        ("projection.p.range", "1,2147483647"),
        ("projection.q.type", "integer"),
        ("projection.q.range", "1,2147483647"),
        ("projection.r.type", "enum"),
        ("projection.r.values", " , "),
    ];
    let empty = bind(&fields, &params, TupleDomain::all()).unwrap();
    assert!(names(&empty).is_empty());
    params[5].1 = "us, us, cn";
    let large = bind(&fields, &params, TupleDomain::all()).unwrap();
    let stop = FileCancellation::new();
    let mut iter = large.names(&stop);
    for expected in ["p=1/q=1/r=us", "p=1/q=1/r=cn", "p=1/q=2/r=us"] {
        assert_eq!(iter.next().unwrap().unwrap(), expected);
    }
    stop.cancel();
    assert!(iter.next().unwrap().is_err());
}
