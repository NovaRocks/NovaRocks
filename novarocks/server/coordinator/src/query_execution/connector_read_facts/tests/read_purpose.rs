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

use super::*;
use novarocks_sql::binding::SqlTableBindingId;

pub(super) struct ReadPurposeFixture<'a> {
    pub(super) host: &'a ConnectorControlHost,
    pub(super) connector: &'a LateConnector,
    pub(super) session: &'a ConnectorSession,
    pub(super) context: &'a ConnectorRequestContext,
    pub(super) table: &'a Arc<ActualFrozenTable>,
    pub(super) relation: TableIdentity,
    pub(super) column: ConnectorReadColumnNeed,
}

impl ReadPurposeFixture<'_> {
    pub(super) fn assert_preparation_requests(
        self,
        make_base: impl Fn(SqlTableBindingId) -> QueryTableBinding,
    ) {
        use ConnectorReadRelationPurpose::{
            FullObservation, OrdinaryBaseTableScan, OrdinaryFullTableScan,
        };
        use ConnectorReadSelector::{Current, SnapshotId};

        for (selector, historical, ordinary_query, delete_target, expected) in [
            (
                Current,
                false,
                OrdinaryBaseTableScan,
                false,
                OrdinaryBaseTableScan,
            ),
            (
                SnapshotId(41),
                true,
                OrdinaryBaseTableScan,
                false,
                OrdinaryBaseTableScan,
            ),
            (
                Current,
                false,
                OrdinaryFullTableScan,
                false,
                OrdinaryFullTableScan,
            ),
            (
                SnapshotId(41),
                true,
                OrdinaryFullTableScan,
                false,
                OrdinaryFullTableScan,
            ),
            (Current, false, FullObservation, false, FullObservation),
            (
                SnapshotId(41),
                true,
                FullObservation,
                false,
                FullObservation,
            ),
            (
                SnapshotId(41),
                false,
                OrdinaryBaseTableScan,
                false,
                FullObservation,
            ),
            (
                SnapshotId(40),
                true,
                OrdinaryBaseTableScan,
                false,
                FullObservation,
            ),
            (Current, false, OrdinaryBaseTableScan, true, FullObservation),
        ] {
            let bindings = QueryTableBindingStore::try_new().unwrap();
            let key = if historical {
                QueryTableBindingKey::snapshot(&self.relation.catalog, "db", "orders", 41)
            } else {
                QueryTableBindingKey::strict_base(&self.relation.catalog, "db", "orders")
            };
            let id = bindings
                .resolve_or_insert_with_id(key, |id| {
                    let mut binding = make_base(id);
                    let materialization = binding.scan_materialization.as_mut().unwrap();
                    materialization.selector = selector;
                    if historical {
                        binding
                            .frozen_snapshot_materializations
                            .insert(41, materialization.clone());
                    }
                    if delete_target {
                        binding.admission = QueryTableBindingAdmission::OriginalTableObservation(
                            materialization.planning_pin.clone(),
                            None,
                        );
                    }
                    Ok(binding)
                })
                .unwrap();
            let relation = if historical {
                ConnectorReadRelationNeed::FrozenInputSet {
                    relation: self.relation.clone(),
                    version: ConnectorReadVersionNeed::Snapshot(41),
                }
            } else {
                ConnectorReadRelationNeed::Data {
                    relation: self.relation.clone(),
                    version: ConnectorReadVersionNeed::Current,
                }
            };
            let need = novarocks_sql::compiler::fixtures::connector_read_need(
                1,
                novarocks_physical_plan::ConnectorReadOccurrenceId::new(1),
                id,
                relation,
                vec![self.column.clone()],
                Vec::new(),
                None,
            )
            .unwrap();
            let mut prepared =
                begin_one_read(need, self.host, &bindings, self.context, ordinary_query).unwrap();
            *self.connector.table.lock().unwrap() = Some(Arc::clone(self.table));
            *self.connector.relation_purpose.lock().unwrap() = None;
            futures::executor::block_on(prepare_observation(&mut prepared, self.session)).unwrap();
            assert_eq!(
                *self.connector.relation_purpose.lock().unwrap(),
                Some(expected),
                "selector={selector:?}, historical={historical}, ordinary_query={ordinary_query:?}, delete_target={delete_target}",
            );
        }
    }
}
