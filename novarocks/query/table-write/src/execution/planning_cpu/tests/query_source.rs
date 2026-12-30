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
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteFieldToken, WriteTargetOrdinal,
};
use novarocks_physical_plan::{NodeKind, PipelineDopDomain, PipelineDopRequest, PlanVersionId};
use novarocks_sql::compiler::{
    OptimizerWorkerCount, RootDistributionRequirement, SessionOptimizerSettings, SqlOptimizeRequest,
};
use novarocks_sql::planning::dml::{
    ConnectorWriteInputBinding, DmlFinalPlanContext, DmlFinalWritePlanContext,
    DmlFinalizedConnectorReadSet, DmlFinalizedWriteTarget, DmlFinalizedWriteTargetSet,
    DmlStatisticsSnapshot, DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget,
    DmlWriteTargetField, compile_final_connector_write_plan,
};

use super::*;

fn sink() -> DmlWritePlanInput {
    let column = ColumnDef {
        name: "x".into(),
        data_type: DataType::Int32,
        nullable: true,
        write_default: None,
        logical_type: None,
    };
    DmlWritePlanInput::try_new(
        DmlWriteSinkMode::Data,
        DmlWriteTarget {
            binding: novarocks_sql::binding::SqlTableBindingAllocator::new_unique()
                .unwrap()
                .allocate()
                .unwrap(),
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "target".into(),
            fields: vec![DmlWriteTargetField {
                storage_type: None,
                token: ConnectorWriteFieldToken::from_bytes([1; 32]),
                column: column.clone(),
                is_hidden: false,
            }],
        },
        vec![column],
        ConnectorWriteInputBinding::RootOutputByOrdinal,
    )
    .unwrap()
}

fn final_write(ordinal: WriteTargetOrdinal) -> DmlFinalWritePlanContext {
    let handle = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogHandle::new(
                CatalogName::parse("ice").unwrap(),
                CatalogVersion::from_bytes([9; 32]),
            ),
            ConnectorCodecCategory::WriteHandle,
        ),
        vec![7].into(),
    );
    DmlFinalWritePlanContext::new(
        DmlFinalPlanContext::new(
            PlanVersionId::try_new([93; 16]).unwrap(),
            PipelineDopRequest {
                requested: 1,
                domain: PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
            },
            DmlFinalizedConnectorReadSet::empty(),
        ),
        DmlFinalizedWriteTargetSet::try_new([DmlFinalizedWriteTarget {
            ordinal,
            handle: handle.into(),
        }])
        .unwrap(),
    )
}

/// The statement states who reads the root. The write intent cannot tell.
#[test]
fn the_statement_decides_whether_its_root_order_is_read() {
    let functions = crate::test_functions::installed(&[&crate::test_functions::Value]);
    let settings = SessionOptimizerSettings::default();
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    for (root_use, sorts) in [
        (SqlQueryRootUse::WriteSource, 0),
        (SqlQueryRootUse::Result, 1),
    ] {
        let compilation = WriteSourceCompilation {
            session: SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "db".into(),
                optimizer_settings: settings.clone(),
            },
            intent: SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
            root_use,
        };
        let query = novarocks_sql_parser::parser::parse_query(
            "SELECT x FROM (VALUES 3, 1, 2) v(x) ORDER BY x",
        )
        .unwrap();
        let control = SqlCompileControl::unbounded();
        let analyzed = compilation
            .prepare(query, None, None, Default::default(), control.clone())
            .unwrap()
            .analyze(
                &[],
                functions.metadata(),
                Arc::clone(&functions),
                novarocks_query::preparation::testing::test_constant_policy(),
            )
            .unwrap();
        let source = compile_final_connector_write_plan(
            SqlOptimizeRequest::new(
                analyzed,
                &DmlStatisticsSnapshot::empty(),
                OptimizerWorkerCount::UNKNOWN,
                control,
            ),
            sink(),
            ordinal,
            &[],
            &settings,
            final_write(ordinal),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
        .unwrap();
        let actual = source
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter(|node| matches!(node.kind, NodeKind::Sort { .. }))
            .count();
        assert_eq!(actual, sorts, "{root_use:?}");
    }
}
