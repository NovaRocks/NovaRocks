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

#[test]
fn add_files_returns_trino_metric_name_and_bigint_count() {
    for count in [0, 2] {
        let result = add_files_result(count).unwrap();
        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0].name(), "metric_name");
        assert_eq!(result.columns[0].data_type(), &DataType::Utf8);
        assert_eq!(result.columns[1].name(), "metric_value");
        assert_eq!(result.columns[1].data_type(), &DataType::Int64);
        let batch = &result.batches[0];
        assert_eq!(batch.num_rows(), 1);
        let name = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let value = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(name.value(0), "added_data_files");
        assert_eq!(value.value(0), i64::from(count));
    }
}

#[test]
fn explicit_maintenance_keeps_metric_schema_without_rows() {
    let result = procedure_metrics_result(None).unwrap();
    assert_eq!(result.row_count(), 0);
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| (column.name(), column.data_type()))
            .collect::<Vec<_>>(),
        vec![
            ("metric_name", &DataType::Utf8),
            ("metric_value", &DataType::Int64)
        ],
    );
    let result = procedure_metrics_result(Some(
        ProcedureMetrics::from_counts([("scanned_files_count", 9), ("deleted_files_count", 1)])
            .unwrap(),
    ))
    .unwrap();
    assert_eq!(result.row_count(), 2);
    let batch = &result.batches[0];
    let names = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(names.value(0), "scanned_files_count");
    assert_eq!(names.value(1), "deleted_files_count");
    assert_eq!(values.values().as_ref(), &[9, 1]);
}

#[test]
fn maximum_cleanup_shape_refunds_unused_backing_when_no_snapshot_exists() {
    with_report(MaintenanceReportShape::OrphanCleanup, |report, window| {
        let before = window.retained_payload_bytes();
        let result = report.finish_procedure(None).unwrap();
        assert_eq!(result.row_count(), 0);
        assert_eq!(result.columns().len(), 2);
        assert!(window.retained_payload_bytes() < before);
        drop(result);
    });
}

fn with_report(
    shape: MaintenanceReportShape,
    test: impl FnOnce(PreparedMaintenanceReport, &novarocks_workload_control::ResultWindowAlias),
) {
    use novarocks_result_types::ClientPresentationFamily;
    use novarocks_workload_control::{
        ResourceConfig, ResultWindowClass, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
    };

    let control = WorkloadControl::try_new(
        WorkloadConfig::default(),
        ResourceConfig {
            total_bytes: 1024 * 1024,
            control_bytes: 1024,
            per_scope_bytes: 1024 * 1024 - 1024,
        },
    )
    .unwrap();

    control.mark_ready().unwrap();
    let (root, grant) = control
        .root_admission()
        .try_begin_root_with_result(
            WorkRequest::new(WorkClass::Management),
            ResultWindowClass::Local,
        )
        .unwrap();
    let window = grant.retain_alias();
    let producer = LocalResultProducer::try_new_with_error(
        &root.owner.scope(),
        window.clone(),
        ClientPresentationFamily::TrinoJson(Default::default()),
    )
    .unwrap();
    test(
        PreparedMaintenanceReport::prepare(producer, shape).unwrap(),
        &window,
    );
    assert_eq!(window.retained_payload_bytes(), 0);
    drop((grant, window));
    root.owner.complete();
    root.business.release();
}

fn optimize(rewritten: i32, removed: i32, added: Option<i32>) -> MaintenanceActionOutcome {
    MaintenanceActionOutcome::RewriteDataFiles {
        target_snapshot_id: None,
        rewritten_data_files_count: rewritten,
        removed_delete_files_count: removed,
        added_data_files_count: added,
        added_delete_files_count: None,
        rewritten_bytes_count: 0,
        failed_data_files_count: 0,
        output_record_count: None,
    }
}

#[test]
fn optimize_sums_as_bigint_and_keeps_an_unknown_output_count_null() {
    for (s, t, total) in [
        (Some(2), Some(1), Some(3)),
        (None, Some(1), None),
        (Some(2), None, None),
    ] {
        with_report(MaintenanceReportShape::Optimize, |mut report, _| {
            report.merge(optimize(4, 1, s)).unwrap();
            report.merge(optimize(3, 0, t)).unwrap();
            let valid = report.validity.as_mut().unwrap().0.as_mut_slice()[0];
            let values = report.values.as_mut_slice();
            let rows: [_; 3] =
                std::array::from_fn(|i| (valid & (1 << i) != 0).then_some(values[i]));
            assert_eq!(rows, [Some(7), Some(1), total]);
            let result = report.finish().unwrap();
            assert_eq!(result.row_count(), 3);
            assert!(result.columns().nth(1).unwrap().nullable);
        });
    }
    with_report(MaintenanceReportShape::Optimize, |mut report, _| {
        report.merge(optimize(0, 0, Some(0))).unwrap();
        assert_eq!(report.values.as_mut_slice(), &[0, 0, 0]);
        assert_eq!(report.validity.as_mut().unwrap().0.as_mut_slice()[0], 7);
        assert_eq!(report.finish().unwrap().row_count(), 3);
    });
    with_report(MaintenanceReportShape::Optimize, |mut report, _| {
        report.merge(optimize(i32::MAX, 0, Some(0))).unwrap();
        report.merge(optimize(1, 0, Some(0))).unwrap();
        assert_eq!(report.values.as_mut_slice()[0], i64::from(i32::MAX) + 1);
    });
}

#[test]
fn successful_procedures_without_metrics_do_not_synthesize_rows() {
    for shape in [
        MaintenanceReportShape::ExpireSnapshots,
        MaintenanceReportShape::OptimizeManifests,
        MaintenanceReportShape::OrphanCleanup,
    ] {
        with_report(shape, |mut report, _| {
            report
                .merge(MaintenanceActionOutcome::Procedure { metrics: None })
                .unwrap();
            report
                .merge(MaintenanceActionOutcome::Procedure { metrics: None })
                .unwrap();
            let result = report.finish().unwrap();
            assert_eq!(result.row_count(), 0);
            assert_eq!(
                result.columns().map(|c| c.name).collect::<Vec<_>>(),
                ["metric_name", "metric_value"]
            );
        });
    }
}

#[test]
fn cleanup_and_manifest_metrics_add_only_tables_with_rows_and_reject_overflow() {
    let cleanup = |deleted| MaintenanceActionOutcome::Procedure {
        metrics: Some(
            ProcedureMetrics::from_counts([
                ("processed_manifests_count", 1),
                ("active_files_count", 2),
                ("scanned_files_count", 3),
                ("deleted_files_count", 1),
                ("deleted_bytes", deleted),
            ])
            .unwrap(),
        ),
    };
    with_report(MaintenanceReportShape::OrphanCleanup, |mut report, _| {
        report.merge(cleanup(12)).unwrap();
        report.merge(cleanup(8)).unwrap();
        assert_eq!(report.values.as_mut_slice(), &[2, 4, 6, 2, 20]);
        assert_eq!(report.finish().unwrap().row_count(), 5);
    });
    with_report(MaintenanceReportShape::OrphanCleanup, |mut report, _| {
        report.merge(cleanup(i64::MAX as u64)).unwrap();
        let error = report.merge(cleanup(1)).unwrap_err();
        assert!(error.to_string().contains("deleted_bytes exceeds bigint"));
    });
    let manifests = || MaintenanceActionOutcome::Procedure {
        metrics: Some(
            ProcedureMetrics::from_counts([
                ("rewritten_manifests_count", 4),
                ("added_manifests_count", 1),
                ("kept_manifests_count", 2),
                ("processed_manifest_entries_count", 10),
            ])
            .unwrap(),
        ),
    };
    for first_has_rows in [true, false] {
        with_report(
            MaintenanceReportShape::OptimizeManifests,
            |mut report, _| {
                for contributes in [first_has_rows, !first_has_rows] {
                    report
                        .merge(if contributes {
                            manifests()
                        } else {
                            MaintenanceActionOutcome::Procedure { metrics: None }
                        })
                        .unwrap();
                }
                assert_eq!(report.values.as_mut_slice(), &[4, 1, 2, 10]);
                assert_eq!(report.finish().unwrap().row_count(), 4);
            },
        );
    }
}
