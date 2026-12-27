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

use crate::fixtures::{compile_table_free, session};
use novarocks_physical_plan::{NodeKind, ResultValueDomain};
use novarocks_sql::compiler::{SqlAuthoredPhysicalPlan, SqlCompileControl};

fn compile(sql: &str) -> SqlAuthoredPhysicalPlan {
    compile_table_free(
        installed![
            Value, Numeric, Collection, Aggregate, Digest, Conversion, Text, Window, Temporal
        ],
        sql,
        session(Default::default(), true),
        &SqlCompileControl::unbounded(),
    )
    .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

#[test]
fn qdigest_group_queries_and_cast_preserve_all_selected_types() {
    let plan = compile(
        "SELECT qdigest_agg(i), qdigest_agg(r, i), qdigest_agg(d, i, 0.01e0),
           CAST(qdigest_agg(i) AS varbinary), CAST(X'01' AS qdigest(bigint)),
           value_at_quantile(qdigest_agg(r), 0.5e0), values_at_quantiles(qdigest_agg(d), ARRAY[1e0, 0e0]),
           quantile_at_value(qdigest_agg(i), BIGINT '2')
         FROM (VALUES (BIGINT '2', REAL '2.5', DOUBLE '4.1')) t(i,r,d)",
    );
    let port = plan.plan().result_port().unwrap();
    assert_eq!(port.fields[0].domain, ResultValueDomain::QDigestBigint);
    assert_eq!(port.fields[1].domain, ResultValueDomain::QDigestReal);
    assert_eq!(port.fields[2].domain, ResultValueDomain::QDigestDouble);
    assert_eq!(port.fields[3].domain, ResultValueDomain::Plain);
    assert_eq!(port.fields[4].domain, ResultValueDomain::QDigestBigint);
    assert_eq!(
        port.fields[5].ty.data_type(),
        &arrow::datatypes::DataType::Float32
    );
    assert!(
        matches!(port.fields[6].ty.data_type(), arrow::datatypes::DataType::List(field)
        if field.data_type() == &arrow::datatypes::DataType::Float64)
    );
    assert_eq!(
        port.fields[7].ty.data_type(),
        &arrow::datatypes::DataType::Float64
    );
}

#[test]
fn qdigest_ordered_builder_and_merge_use_the_window_owner() {
    let plan = compile(
        "SELECT qdigest_agg(x ORDER BY i DESC) OVER (ORDER BY i ROWS 1 PRECEDING),
                merge(CAST(X'00' AS qdigest(bigint))) OVER (ORDER BY i ROWS 1 PRECEDING)
         FROM (VALUES (1,BIGINT '7'),(2,BIGINT '11'),(3,NULL)) t(i,x)",
    );
    assert!(
        plan.plan()
            .result_port()
            .unwrap()
            .fields
            .iter()
            .all(|field| field.domain == ResultValueDomain::QDigestBigint)
    );
    assert!(plan.plan().fragments().values().any(|fragment| {
        fragment
            .nodes()
            .values()
            .any(|node| matches!(node.kind, NodeKind::Window(_)))
    }));
}

#[test]
fn public_digest_merges_preserve_all_nominal_domains_in_one_query() {
    let plan = compile(
        "WITH d AS (
        SELECT approx_set(i) h, qdigest_agg(i) b, qdigest_agg(r) r, qdigest_agg(f) f, tdigest_agg(i, f) td
        FROM (VALUES (1, BIGINT '1', REAL '1.5', DOUBLE '2.0'),
                     (2, BIGINT '2', REAL '2.5', DOUBLE '3.0')) t(g,i,r,f)
        GROUP BY g)
        SELECT merge(h), merge(b), merge(r), merge(f), merge(td) FROM d",
    );
    let domains = plan
        .plan()
        .result_port()
        .unwrap()
        .fields
        .iter()
        .map(|field| field.domain)
        .collect::<Vec<_>>();
    assert_eq!(
        domains,
        [
            ResultValueDomain::HyperLogLog,
            ResultValueDomain::QDigestBigint,
            ResultValueDomain::QDigestReal,
            ResultValueDomain::QDigestDouble,
            ResultValueDomain::TDigest,
        ]
    );
}

#[test]
fn qdigest_preserves_real_and_chooses_real_for_decimal() {
    let plan = compile(
        "SELECT qdigest_agg(NULL), qdigest_agg(1), qdigest_agg(DECIMAL '2.25'), qdigest_agg(REAL '1.25', 2, 0.1)",
    );
    let domains = plan
        .plan()
        .result_port()
        .unwrap()
        .fields
        .iter()
        .map(|f| f.domain)
        .collect::<Vec<_>>();
    use ResultValueDomain::*;
    assert_eq!(
        domains,
        [QDigestBigint, QDigestBigint, QDigestReal, QDigestReal]
    );
}

#[test]
fn qdigest_orders_only_the_selected_channels_beside_hll_merge() {
    for over in ["", " OVER (ORDER BY i ROWS 1 PRECEDING)"] {
        let plan = compile(&format!(
            "SELECT merge(h){over}, merge(r ORDER BY k){over}, qdigest_agg(x, w, a ORDER BY k DESC){over}
            FROM (VALUES (1, CAST(X'00' AS HyperLogLog), CAST(X'00' AS qdigest(real)), REAL '2.5', BIGINT '2', DOUBLE '0.1', 'b'),
                         (2, NULL, NULL, REAL '1.5', BIGINT '3', DOUBLE '0.2', 'a')) t(i,h,r,x,w,a,k)"
        ));
        let domains = plan
            .plan()
            .result_port()
            .unwrap()
            .fields
            .iter()
            .map(|f| f.domain)
            .collect::<Vec<_>>();
        use ResultValueDomain::*;
        assert_eq!(domains, [HyperLogLog, QDigestReal, QDigestReal]);
    }
}

#[test]
fn tdigest_and_qdigest_ordering_and_overloads_keep_their_own_domains() {
    let plan = compile(
        "SELECT tdigest_agg(DISTINCT i ORDER BY k) OVER (ORDER BY k),
                qdigest_agg(i ORDER BY k) OVER (ORDER BY k),
                merge(CAST(NULL AS tdigest) ORDER BY k) OVER (ORDER BY k),
                value_at_quantile(tdigest_agg(x, i) OVER (), 0.5e0),
                value_at_quantile(qdigest_agg(i) OVER (), 0.5e0)
        FROM (VALUES (1, BIGINT '1', REAL '2.5'),(2, BIGINT '2', REAL '3.5')) t(k,i,x)",
    );
    let fields = &plan.plan().result_port().unwrap().fields;
    assert_eq!(fields[0].domain, ResultValueDomain::TDigest);
    assert_eq!(fields[1].domain, ResultValueDomain::QDigestBigint);
    assert_eq!(fields[2].domain, ResultValueDomain::TDigest);
    assert_eq!(
        fields[3].ty.data_type(),
        &arrow::datatypes::DataType::Float64
    );
    assert_eq!(fields[4].ty.data_type(), &arrow::datatypes::DataType::Int64);
}
