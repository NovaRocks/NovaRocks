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

use novarocks_coordinator_rpc::query_options::encode_query_options;
use novarocks_query::preparation::contract::ResolvedQueryOptions;
use novarocks_query::preparation::frozen::FragmentArtifact;

pub fn mv_write_options_for_test(limit: Option<i64>) -> novarocks_proto::novarocks::QueryOptions {
    let frozen = novarocks_mv::actions::mv_write_query_options(limit);
    let prepared = ResolvedQueryOptions::from_upstream(Some(frozen));
    encode_query_options(prepared.runtime_options())
}

pub fn freeze_fragment_for_test(
    package: &novarocks_physical_plan::FragmentPackage,
    carrier: &novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> bytes::Bytes {
    let artifact = FragmentArtifact::freeze_package(package, &Default::default(), carrier, control)
        .expect("encode fragment for receiver");
    artifact.content().bytes().clone()
}

use arrow::datatypes::DataType;
use novarocks_query::system_tables::{
    SystemTableRegistration, SystemTableRegistry, SystemTableScope,
};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::system_table::{SystemTableBinding, SystemTableColumn};
use std::sync::Arc;

fn registry(entries: usize, padding: &str) -> Arc<SystemTableRegistry> {
    let columns: Arc<[SystemTableColumn]> = Arc::from([SystemTableColumn {
        name: "value".into(),
        hidden: false,
        value_type: FunctionValueType::new(DataType::Utf8, false),
    }]);
    Arc::new(
        SystemTableRegistry::try_new((0..entries).map(|index| SystemTableRegistration {
            scope: SystemTableScope::System,
            schema: "runtime".into(),
            table: format!("entry_{index:05}_{padding}"),
            columns: columns.clone(),
            key_columns: Arc::from([]),
        }))
        .unwrap(),
    )
}

/// The SQL completion test and the receiver test share the original catalog
/// input. Include built-in declarations in the projected row count.
pub fn listing_for_test(
    rows: usize,
    padding_bytes: usize,
) -> (Arc<SystemTableRegistry>, Vec<String>) {
    let binding = SystemTableBinding::System;
    let standard = SystemTableRegistry::try_new([])
        .unwrap()
        .declarations(&binding)
        .count();
    let registry = registry(rows - standard, &"a".repeat(padding_bytes));
    let mut names = Vec::with_capacity(rows);
    for schema in registry
        .schemas(&binding)
        .iter()
        .map(String::as_str)
        .chain(std::iter::once("information_schema"))
    {
        names.extend(
            registry
                .declarations(&binding)
                .filter(|declaration| declaration.schema == schema)
                .map(|declaration| declaration.table.clone()),
        );
    }
    assert_eq!(names.len(), rows);
    (registry, names)
}
