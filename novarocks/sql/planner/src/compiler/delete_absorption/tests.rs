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

// Inspect the private connector request before negotiation can alter its disposition.

use super::*;
use crate::catalog::ResolvedAnalyzerTable;
use crate::compiler::{
    CatalogRelationFact, RootDistributionRequirement, SqlDmlCatalogPreparation, SqlSessionContext,
    SqlStatementInput, test_query,
};
use crate::planner::table::{
    SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn probe(predicate: &str) -> DeleteAbsorption {
    probe_with_calendar_rule(predicate, true)
}

fn probe_with_calendar_rule(predicate: &str, enabled: bool) -> DeleteAbsorption {
    probe_with_control(predicate, enabled, SqlCompileControl::unbounded())
}

fn probe_with_control(
    predicate: &str,
    enabled: bool,
    control: SqlCompileControl,
) -> DeleteAbsorption {
    let installation = installation![Numeric, Value, Conversion, Text, Temporal, Conservative];
    let mut optimizer_settings = crate::optimizer::options::SessionOptimizerSettings::default();
    if !enabled {
        optimizer_settings
            .disabled_rules
            .push("RewriteCalendarPreimage".into());
    }

    let request = SqlDmlCatalogPreparation::try_new(
        SqlStatementInput::parsed_query(test_query(&format!(
            "SELECT 1 FROM ice.db.t WHERE {predicate}"
        ))),
        SqlSessionContext {
            current_catalog: Some("ice".into()),
            current_database: "db".into(),
            optimizer_settings,
            sql_semantics: Default::default(),
        },
        control.clone(),
        RootDistributionRequirement::Any,
    )
    .unwrap();
    let need = &request.needs()[0];
    let table = TableDef {
        name: "t".into(),
        columns: vec![
            ColumnDef::from_value_type(
                "id".into(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
                None,
            )
            .unwrap(),
            ColumnDef::from_value_type(
                "dt".into(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Date32, true),
                None,
            )
            .unwrap(),
            ColumnDef::from_value_type(
                "s".into(),
                novarocks_scalar_types::FunctionValueType::new(DataType::Utf8View, true),
                None,
            )
            .unwrap(),
        ],
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: ScanSource::Sql(SqlScanSource::new(
            crate::binding::SqlTableBindingId::new_for_test(1),
            SqlTableIdentity::try_new("ice".into(), "db".into(), "t".into()).unwrap(),
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        )),
    };
    let fact = CatalogRelationFact::resolved(
        need,
        ResolvedAnalyzerTable::from_planner(Some("ice"), "db", table),
    )
    .unwrap();
    let analysis = request
        .analyze(
            &[fact],
            installation.metadata(),
            installation.clone(),
            crate::constant::test_constant_policy(),
        )
        .unwrap();
    analysis.probe_delete_absorption(&control).unwrap()
}

#[test]
fn empty_and_constant_selections_do_not_need_an_iceberg_scan() {
    assert!(matches!(probe("FALSE"), DeleteAbsorption::Empty));
    assert!(matches!(probe("1 = 2"), DeleteAbsorption::Empty));
    assert!(matches!(
        probe("id = 1 AND id = 2"),
        DeleteAbsorption::Empty
    ));
    assert!(matches!(probe("TRUE"), DeleteAbsorption::AllRows));
    assert!(matches!(probe("1 = 1"), DeleteAbsorption::AllRows));
    assert!(!matches!(
        probe("id IS NOT NULL"),
        DeleteAbsorption::AllRows
    ));
}

#[test]
fn metadata_delete_requires_complete_exact_coverage() {
    assert!(matches!(
        probe("id BETWEEN 1 AND 3"),
        DeleteAbsorption::Filter(_)
    ));
    assert!(matches!(
        probe("id = 1 AND id = 2 AND id % 2 = 0"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("(id=1 AND dt=DATE '2024-01-01') OR (id=2 AND dt=DATE '2024-01-02')"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("12 / id > 3 AND FALSE"),
        DeleteAbsorption::RowLevel
    ));
    assert!(matches!(
        probe("FALSE AND 12 / id > 3"),
        DeleteAbsorption::Empty
    ));
}

#[test]
fn filter_offer_keeps_each_original_date_bound_and_refuses_a_residual() {
    let DeleteAbsorption::Filter(need) =
        probe("dt >= DATE '1969-12-31' AND dt < DATE '1970-01-01'")
    else {
        panic!("expected the exact original Date range");
    };
    assert_eq!(need.predicates().len(), 2);
    assert!(matches!(
        probe("id = 1 AND id % 2 = 0"),
        DeleteAbsorption::RowLevel
    ));
}

// Observe SQL's exact filter probe before the provider decides absorption.
#[test]
fn delete_probes_accept_actual_values_from_nullable_constants() {
    use novarocks_connector_types::{ConnectorValue, Domain};
    for (predicate, name, value) in [
        (
            "id = TRY_CAST('7' AS INTEGER)",
            "id",
            ConnectorValue::Integer(7),
        ),
        (
            "s = rpad('abc', 3, 'x')",
            "s",
            ConnectorValue::Varchar("abc".into()),
        ),
        (
            "dt = TRY_CAST('1995-01-01' AS DATE)",
            "dt",
            ConnectorValue::Date(9131),
        ),
    ] {
        let DeleteAbsorption::Filter(need) = probe(predicate) else {
            panic!("expected exact DELETE probe for {predicate}");
        };
        let [offer] = need.predicates() else {
            panic!("expected one offer for {predicate}")
        };
        assert!(offer.exact_eligible(), "{predicate}");
        let column = need.columns().iter().find(|c| c.name() == name).unwrap();
        assert_eq!(
            need.filter().summary().domain_for(&column.ordinal()),
            Some(&Domain::single_value(value).unwrap()),
            "{predicate}"
        );
    }
}

#[test]
fn calendar_probe_uses_its_own_rule_settings_and_lexical_factory() {
    for enabled in [true, false] {
        let DeleteAbsorption::Filter(need) = probe_with_calendar_rule("year(dt) = 1995", enabled)
        else {
            panic!("expected an exact year domain")
        };
        assert_eq!(need.predicates().len(), if enabled { 2 } else { 1 });
        assert!(matches!(
            probe_with_calendar_rule(
                "year(CASE WHEN id = 1 THEN dt ELSE DATE '1994-12-31' END) = 1995",
                enabled,
            ),
            DeleteAbsorption::RowLevel
        ));
    }
}

#[test]
fn calendar_delete_requires_every_original_predicate_and_an_exact_preimage() {
    for predicate in ["year(dt)=1995", "year(dt) IN (1995,1997)", "year(dt)<>1995"] {
        let DeleteAbsorption::Filter(need) = probe(predicate) else {
            panic!("expected exact filter for {predicate}")
        };
        assert!(!need.predicates().is_empty());
        assert!(
            need.predicates()
                .iter()
                .all(|offer| offer.extraction_exact() && offer.exact_eligible())
        );
    }
    assert!(matches!(
        probe("date_trunc('month',dt)=DATE '1995-01-15'"),
        DeleteAbsorption::Empty
    ));
    for predicate in [
        "loose_date(dt)=DATE '1995-01-01'",
        "id=1 AND loose_date(dt)=DATE '1995-01-01'",
        "(id=1 AND year(dt)=1995) OR (id=2 AND year(dt)=1997)",
        "year(dt)=1995 AND id%2=0",
        "year(dt) NOT IN (1995,NULL)",
    ] {
        assert!(
            matches!(probe(predicate), DeleteAbsorption::RowLevel),
            "{predicate}"
        );
    }
}

#[test]
fn the_probe_reports_the_rules_it_ran() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let control =
        SqlCompileControl::unbounded().with_rule_statistics_observer(Arc::new(move |statistics| {
            sink.lock().unwrap().push(statistics.clone());
        }));
    probe_with_control("id = 1 + 1", true, control);
    let seen = seen.lock().unwrap();
    let [statistics] = seen.as_slice() else {
        panic!("one probe hands over once: {seen:?}")
    };
    assert!(statistics.get("FoldConstant").unwrap().applied > 0);
}
