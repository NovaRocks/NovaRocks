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

//! One call on one source, without the writer: what comes back and in which
//! order the connector is asked.

use super::*;
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_coordination::split::{SplitAssignmentSchedulerError, SplitAssignmentStop};
use novarocks_query::preparation::scan_source::OwnedSource;
use novarocks_query::preparation::scan_source::{SourceCloseCause, SourceClosed};
use std::task::Waker;

use crate::fixtures::splits::{
    CloseResult, STANDARD, ScriptedSource, Splits, Turn, admit_empty_filter, awaited_feedback,
    filtered_source, owned_source,
};
use novarocks_connector_api::connector::read_stack::ConnectorReadDynamicFilterSnapshot;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadSplit, ConnectorSplitBatch, ConnectorSplitSource, SplitSourceProfile,
};
use novarocks_connector_types::ConnectorError;
use novarocks_coordination::split::ScanNodeKey;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap()
}

fn scan() -> ScanNodeKey {
    ScanNodeKey::new(1_u32, 7)
}

fn fetch_once(source: OwnedSource) -> SplitJobResult {
    source.fetch::<ConnectorBlockingIoSupervisor>(
        &novarocks_coordinator_rpc::split::SplitEncoding,
        &SplitAssignmentStop::default(),
        Waker::noop(),
    )
}

#[test]
fn a_split_that_cannot_be_measured_withholds_its_whole_batch() {
    let splits = Splits::new(8);
    splits.accept_only(1);
    let batch = vec![splits.split(STANDARD, 1), splits.split(STANDARD, 2)];
    let source = ScriptedSource::new([Turn::Last(batch)]);
    let log = source.log();
    let source = owned_source(execution(), scan(), Box::new(source), splits.encoder());
    let SplitJobResult::Failed {
        source: Some(source),
        error,
    } = fetch_once(source)
    else {
        panic!("the batch cannot be measured");
    };
    assert!(matches!(&error, SplitAssignmentSchedulerError::Codec(_)));
    assert!(error.execution_failure().is_some());
    // The failure is known before anything closes.
    assert_eq!(log.counts(), (1, 0, 0));
    assert!(source.close().error.is_none());
    assert_eq!(log.counts(), (1, 1, 1));
}

/// Catches counters read from a source that already closed, and a last batch
/// handed over while its source is still open.
#[test]
fn the_last_batch_comes_with_the_counters_read_before_the_close() {
    struct Ordered(Arc<AtomicUsize>);
    impl ConnectorSplitSource for Ordered {
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 0);
            Ok(ConnectorSplitBatch::finished())
        }
        fn profile_snapshot(&self) -> SplitSourceProfile {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 1);
            SplitSourceProfile {
                manifests_selected: 5,
                manifests_pruned_static: 2,
                manifests_pruned_dynamic: 1,
                files_considered: 7,
                files_pruned: 7,
                ..Default::default()
            }
        }
        fn is_finished(&self) -> bool {
            self.0.load(Ordering::SeqCst) != 0
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            assert_eq!(self.0.fetch_add(1, Ordering::SeqCst), 2);
            Ok(())
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let source = Box::new(Ordered(calls.clone()));
    let source = owned_source(execution(), scan(), source, Splits::new(8).encoder());
    let SplitJobResult::Last { splits, profile } = fetch_once(source) else {
        panic!("the source is exhausted");
    };
    assert!(splits.is_empty());
    assert_eq!((profile.files_considered, profile.files_pruned), (7, 7));
    assert_eq!(profile.manifests_selected, 5);
    assert_eq!(profile.manifests_pruned_static, 2);
    assert_eq!(profile.manifests_pruned_dynamic, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[test]
fn a_panicking_callback_still_leaves_the_source_closed_and_dropped_once() {
    for (profile_panics, close) in [
        (true, CloseResult::Closed),
        (false, CloseResult::Panic),
        (true, CloseResult::Panic),
    ] {
        let mut source = ScriptedSource::new([]);
        source.profile_panics = profile_panics;
        source.close = close;
        let log = source.log();
        let source = owned_source(
            execution(),
            scan(),
            Box::new(source),
            Splits::new(8).encoder(),
        );
        let failure = source.close().error.expect("a callback panicked");
        assert!(matches!(failure.cause, SourceCloseCause::Panic(_)));
        // The first of the two is the one reported.
        let expected = if profile_panics { 180 } else { 181 };
        let input = failure.error.execution_failure().unwrap();
        assert_eq!(input.fact().reason().code(), expected);
        assert_eq!(log.counts(), (0, 1, 1));
    }
}

#[test]
fn a_stopped_fetch_closes_its_source_without_asking_for_splits() {
    let source = ScriptedSource::new([Turn::Last(Vec::new())]);
    let log = source.log();
    let source = owned_source(
        execution(),
        scan(),
        Box::new(source),
        Splits::new(8).encoder(),
    );
    let stop = SplitAssignmentStop::default();
    stop.stop();
    assert!(matches!(
        source.fetch::<ConnectorBlockingIoSupervisor>(
            &novarocks_coordinator_rpc::split::SplitEncoding,
            &stop,
            Waker::noop()
        ),
        SplitJobResult::Closed(SourceClosed { error: None, .. })
    ));
    assert_eq!(log.counts(), (0, 1, 1));
}

#[test]
fn every_batch_is_asked_with_the_filters_known_by_then() {
    struct Filtered(Arc<AtomicUsize>);
    impl ConnectorSplitSource for Filtered {
        fn next_batch(
            &mut self,
            _: usize,
            filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            let before = self.0.fetch_add(1, Ordering::SeqCst);
            assert_eq!(filter.is_empty_content_demand(), before == 1);
            Ok(ConnectorSplitBatch::new(Vec::new(), before == 1))
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }
    let publisher = novarocks_cluster_types::testkit::worker_process_id();
    let feedback = awaited_feedback(execution(), scan(), publisher);
    let calls = Arc::new(AtomicUsize::new(0));
    let source = filtered_source(
        scan(),
        Box::new(Filtered(calls.clone())),
        Splits::new(8).encoder(),
        feedback.clone(),
    );
    let SplitJobResult::Batch { source, .. } = fetch_once(source) else {
        panic!("the first batch is not the last");
    };
    admit_empty_filter(&feedback, execution(), publisher);
    assert!(matches!(
        fetch_once(source),
        SplitJobResult::Last { splits, .. } if splits.is_empty()
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
