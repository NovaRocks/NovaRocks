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
use novarocks_physical_plan::NodeKind;

use super::*;

#[test]
fn a_merge_source_order_follows_the_statement_setting() {
    let sorts = |skip: bool| {
        let settings = super::super::async_preparation::change_stream_settings(
            &novarocks_sql::compiler::SessionOptimizerSettings {
                skip_redundant_sort: Some(skip),
                optimize_top_n_ranking: Some(!skip),
                rewrite_filtering_semi_join_to_inner_join: Some(!skip),
                join_max_broadcast_table_size_bytes: Some(4096),
                enable_global_runtime_filter: Some(true),
                ..Default::default()
            },
        );
        assert_eq!(settings.skip_redundant_sort, Some(skip));
        assert_eq!(settings.optimize_top_n_ranking, Some(!skip));
        assert_eq!(
            settings.rewrite_filtering_semi_join_to_inner_join,
            Some(!skip)
        );
        assert_eq!(settings.join_max_broadcast_table_size_bytes, Some(4096));
        assert_eq!(settings.enable_global_runtime_filter, Some(false));
        let query = merge_query_fixture(
            selected_action::TARGET,
            "t",
            "(SELECT v.id FROM (VALUES BIGINT '3', BIGINT '1', BIGINT '2') v(id) ORDER BY v.id) AS s",
            "t.id = s.id",
            None,
            None,
            &[col("id")],
            &[("id", "s.id")],
            &[("id", "s.id")],
            Some(MergeEffect::Replace),
            true,
        );
        selected_action::compile_match_query(query, settings)
            .plan()
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter(|node| matches!(node.kind, NodeKind::Sort { .. }))
            .count()
    };
    assert_eq!((sorts(true), sorts(false)), (0, 1));
}
