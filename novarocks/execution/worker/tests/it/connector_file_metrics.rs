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

use novarocks_connector_api::connector::read_stack::PageSourceFileMetrics;
use novarocks_execution::runtime::profile::RuntimeProfile;
use novarocks_worker_execution::connector_page_source::flush_page_source_file_metrics;

#[test]
fn connector_page_source_file_metrics_are_projected_as_deltas() {
    let profile = RuntimeProfile::new("connector-file-read");
    let mut last = PageSourceFileMetrics::default();
    let first = PageSourceFileMetrics {
        bytes_read: 25,
        orc_stripes_considered: 6,
        orc_stripes_pruned: 1,
        orc_stripes_opened: 3,
        page_index_attempts: 2,
        page_index_rows_considered: 16,
        page_index_rows_pruned: 12,
        ..Default::default()
    };
    flush_page_source_file_metrics(Some(&profile), &mut last, first);
    // Re-observing one cumulative snapshot must not count it twice.
    flush_page_source_file_metrics(Some(&profile), &mut last, first);
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesConsidered"),
        Some(6)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesPruned"),
        Some(1)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesOpened"),
        Some(3)
    );
    flush_page_source_file_metrics(
        Some(&profile),
        &mut last,
        PageSourceFileMetrics {
            bytes_read: 40,
            orc_stripes_considered: 10,
            orc_stripes_pruned: 4,
            orc_stripes_opened: 5,
            page_index_attempts: 3,
            page_index_rows_considered: 24,
            page_index_rows_pruned: 18,
            ..Default::default()
        },
    );

    assert_eq!(profile.counter_value("ConnectorFileBytesRead"), Some(40));
    assert_eq!(
        profile.counter_value("ConnectorFilePageIndexAttempts"),
        Some(3)
    );
    assert_eq!(
        profile.counter_value("ConnectorFilePageIndexRowsConsidered"),
        Some(24)
    );
    assert_eq!(
        profile.counter_value("ConnectorFilePageIndexRowsPruned"),
        Some(18)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesConsidered"),
        Some(10)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesPruned"),
        Some(4)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesOpened"),
        Some(5)
    );

    // Each source tracks its own last snapshot in the shared profile.
    let mut other = PageSourceFileMetrics::default();
    flush_page_source_file_metrics(Some(&profile), &mut other, first);
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesConsidered"),
        Some(16)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesPruned"),
        Some(5)
    );
    assert_eq!(
        profile.counter_value("ConnectorFileOrcStripesOpened"),
        Some(8)
    );
    assert_eq!(profile.counter_value("ConnectorFileRowGroupsRead"), None);
    assert_eq!(profile.counter_value("ConnectorFileRowGroupsPruned"), None);
}
