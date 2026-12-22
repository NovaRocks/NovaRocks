// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_connector_api::connector::{
    ConnectorDeadline, DiscoveryTableColumnsStage as Stage,
    DiscoveryTableColumnsUnavailable as Unavailable,
};

#[derive(Clone, Copy)]
enum Listing {
    InformationSchema,
    Jdbc,
}
const LISTINGS: [Listing; 2] = [Listing::InformationSchema, Listing::Jdbc];

impl Listing {
    fn relation(self) -> (SystemTableBinding, &'static str) {
        match self {
            Self::InformationSchema => (
                SystemTableBinding::Catalog("ice".into()),
                "information_schema",
            ),
            Self::Jdbc => (SystemTableBinding::System, "jdbc"),
        }
    }

    fn typed(self) -> Vec<usize> {
        match self {
            Self::InformationSchema => vec![2, 3, 4, 7],
            Self::Jdbc => vec![2, 3, 16, 5, 4],
        }
    }

    fn assert_typed(self, result: &SystemTableSnapshot) {
        let mut expected = [
            vec!["t_ok", "id", "1", "integer"],
            vec!["t_ok", "raw", "2", "varbinary"],
        ];
        if matches!(self, Self::Jdbc) {
            expected[0].push("4");
            expected[1].push("-3");
        }
        assert_eq!(
            rows(result),
            expected.map(|row| row
                .into_iter()
                .map(|s| Some(s.to_owned()))
                .collect::<Vec<_>>())
        );
    }

    async fn read(
        self,
        source: Arc<Source>,
        columns: Vec<usize>,
        names: &[&str],
    ) -> Result<SystemTableSnapshot, SystemTableError> {
        let (binding, schema) = self.relation();
        snapshot(source, binding, schema, "columns", columns, scope(names), 2).await
    }
}

fn scope(names: &[&str]) -> SystemTableKeyConstraint {
    let mut selection = keys(&[(0, &["ice"]), (1, &["db"])]);
    if !names.is_empty() {
        selection.set_values(
            2,
            SystemTableKeyValues::Values(names.iter().map(|v| (*v).into()).collect()),
        );
    }
    selection
}

fn source(tables: &[&str], error: ConnectorError) -> Source {
    Source {
        tables: tables.iter().map(|t| (*t).to_owned()).collect(),
        views: Ok(vec![]),
        relation_error: Some(error),
        ..Source::new()
    }
}

fn unavailable(stage: Stage) -> ConnectorError {
    Unavailable::report(
        stage,
        ConnectorError::new(ConnectorErrorKind::CorruptData, "table definition"),
    )
}

#[tokio::test]
async fn column_listings_skip_whole_tables_for_all_projections_and_key_scopes() {
    for listing in LISTINGS {
        for stage in [Stage::Load, Stage::Columns] {
            for tables in [["t_bad", "t_ok"], ["t_ok", "z_bad"]] {
                let source = Arc::new(source(&tables, unavailable(stage)));
                // Predicates without an exact key are evaluated by SQL after enumeration.
                let names = listing.read(source.clone(), vec![2, 3], &[]).await.unwrap();
                assert_eq!(
                    rows(&names),
                    ["id", "raw"].map(|name| vec![Some("t_ok".into()), Some(name.into())])
                );
                let calls = source.calls.lock().unwrap().clone();
                let observed: Vec<_> = calls
                    .iter()
                    .filter(|call| call.starts_with("discover:"))
                    .collect();
                assert_eq!(observed.len(), 2);
                for (observed, table) in observed.iter().zip(tables) {
                    assert_eq!(observed.as_str(), format!("discover:{table}:Some(Table)"));
                }
                for keys in [&[][..], &["t_ok"][..], &tables[..]] {
                    let typed = listing
                        .read(source.clone(), listing.typed(), keys)
                        .await
                        .unwrap();
                    listing.assert_typed(&typed);
                    let count = listing.read(source.clone(), vec![], keys).await.unwrap();
                    assert_eq!(
                        count
                            .batches
                            .iter()
                            .map(RecordBatch::num_rows)
                            .sum::<usize>(),
                        2
                    );
                }
            }
            let source = Arc::new(source(&["t_ok", "t_bad"], unavailable(stage)));
            let escaped = novarocks_functions::like::exact_literal_observed(
                r"t\_bad",
                Some(r"\"),
                &mut |_| Ok::<_, ()>(()),
            )
            .unwrap()
            .unwrap();
            assert_eq!(escaped, "t_bad");
            for name in [escaped.as_ref(), "missing"] {
                for columns in [listing.typed(), vec![2, 3], vec![]] {
                    let result = listing
                        .read(source.clone(), columns, &[name])
                        .await
                        .unwrap();
                    assert!(result.batches.is_empty());
                }
            }
            let calls = source.calls.lock().unwrap();
            assert!(calls.iter().any(|s| s == "discover:t_bad:None"));
            assert!(calls.iter().any(|s| s == "discover:missing:None"));
            assert!(!calls.iter().any(|s| s == "tables:db"));
        }
    }
}

#[tokio::test]
async fn mixed_column_keys_probe_and_enumerate_without_duplicate_rows() {
    for listing in LISTINGS {
        let names = ["t_ok", "MixedTable"];
        let source = Arc::new(source(&names, unavailable(Stage::Load)));
        let result = listing
            .read(source.clone(), listing.typed(), &names)
            .await
            .unwrap();
        listing.assert_typed(&result);
        let calls = source.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|s| s.starts_with("discover:t_ok:"))
                .count(),
            1
        );
        assert!(calls.iter().any(|s| s == "discover:t_ok:None"));
        assert!(calls.iter().any(|s| s == "tables:db"));
        assert!(calls.iter().any(|s| s == "discover:MixedTable:Some(Table)"));
    }
}

#[tokio::test]
async fn column_listings_propagate_unmarked_failures_after_staging_a_good_table() {
    let resource = ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "metadata limit");
    for listing in LISTINGS {
        let good = ["t_ok", "z_bad"];
        let declared = Unavailable::report(Stage::Columns, resource.clone());
        let result = listing
            .read(Arc::new(source(&good, declared)), listing.typed(), &[])
            .await
            .unwrap();
        listing.assert_typed(&result);
        for error in [
            resource.clone(),
            ConnectorError::new(ConnectorErrorKind::PermissionDenied, "authorization"),
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "missing delegated credentials",
            ),
            ConnectorError::new(ConnectorErrorKind::Unavailable, "credential delivery"),
            ConnectorError::new(ConnectorErrorKind::CorruptData, "incorrect identity"),
            ConnectorError::new(ConnectorErrorKind::Internal, "layout contract"),
            ConnectorError::observed_cancellation("cancelled"),
            ConnectorError::observed_deadline("expired"),
        ] {
            let source = Arc::new(source(&good, error.clone()));
            let failure = listing
                .read(source.clone(), listing.typed(), &[])
                .await
                .unwrap_err();
            assert_eq!(failure, SystemTableError::Connector(error));
            assert_eq!(*source.batch_sizes.lock().unwrap(), [2]);
        }
    }
}

#[tokio::test]
async fn column_isolation_is_local_to_the_base_table_observation() {
    for listing in LISTINGS {
        // Even a matching cause cannot make enumeration, a view or row output optional.
        for boundary in ["enumeration", "view", "output"] {
            let error = unavailable(Stage::Columns);
            let mut source = source(&["t_ok"], error.clone());
            match boundary {
                "enumeration" => source.table_error = Some(error.clone()),
                "view" => source.views = Ok(vec!["t_bad".into()]),
                "output" => source.output_error = Some(error.clone()),
                _ => unreachable!(),
            }
            let failure = listing
                .read(Arc::new(source), listing.typed(), &[])
                .await
                .unwrap_err();
            assert_eq!(failure, SystemTableError::Connector(error));
        }
        let (binding, schema) = listing.relation();
        let error = unavailable(Stage::Load);
        let source = Arc::new(source(&["t_bad"], error.clone()));
        let failure = snapshot(
            source,
            binding,
            schema,
            "tables",
            vec![2],
            scope(&["t_bad"]),
            2,
        )
        .await
        .unwrap_err();
        assert_eq!(failure, SystemTableError::Connector(error));
    }
}

#[tokio::test]
async fn final_table_failure_rechecks_original_cancellation_and_deadline() {
    for listing in LISTINGS {
        for expected in [
            ConnectorErrorKind::Cancelled,
            ConnectorErrorKind::DeadlineExceeded,
        ] {
            let deadline = ConnectorDeadline::new(Instant::now() + Duration::from_secs(30));
            let stop = novarocks_resource_api::stop::StopSource::new();
            let context = ConnectorRequestContext::try_new_with_query_deadline(
                &deadline,
                stop.view(),
                MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
                MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap();
            let mut source = source(&["t_ok", "z_bad"], unavailable(Stage::Columns));
            source.on_relation_error = Some(Box::new(move || {
                if expected == ConnectorErrorKind::Cancelled {
                    stop.request_stop();
                } else {
                    assert!(deadline.shorten(Instant::now()));
                }
            }));
            let source = Arc::new(source);
            let registry = Arc::new(SystemTableRegistry::try_new([]).unwrap());
            let (binding, schema) = listing.relation();
            let request = SystemTableRequest::try_new(
                declaration(&registry, binding, schema, "columns"),
                vec![],
                scope(&[]),
                &context,
                2,
            )
            .unwrap();
            let error = CoordinatorSystemTableProvider::new(registry, source.clone())
                .snapshot(&request)
                .await
                .unwrap_err();
            assert!(
                matches!(error, SystemTableError::Connector(error) if error.kind() == expected)
            );
            assert_eq!(*source.batch_sizes.lock().unwrap(), [2]);
            assert_eq!(
                source.calls.lock().unwrap().last().unwrap(),
                "discover:z_bad:Some(Table)"
            );
        }
    }
}

#[tokio::test]
async fn visible_ordinals_are_assigned_before_column_predicates_on_both_paths() {
    use novarocks_access_control::TableName;
    use novarocks_access_control_testkit::Call;
    for listing in LISTINGS {
        for exact in [false, true] {
            let source = Arc::new(source(
                &["t_ok", "t_second", "z_bad"],
                ConnectorError::new(ConnectorErrorKind::Unavailable, "hidden table was probed"),
            ));
            source
                .policy
                .hide_table("ice", TableName::new("db", "z_bad"));
            source
                .policy
                .hide_column("ice", TableName::new("db", "t_ok"), "id");
            let (binding, schema) = listing.relation();
            let mut filter = if exact {
                scope(&["t_ok", "t_second", "z_bad"])
            } else {
                scope(&[])
            };
            filter.set_values(3, SystemTableKeyValues::Values(["raw".into()].into()));
            let ordinal = if matches!(listing, Listing::Jdbc) {
                16
            } else {
                4
            };
            let result = snapshot(
                source.clone(),
                binding,
                schema,
                "columns",
                vec![2, 3, ordinal],
                filter,
                8,
            )
            .await
            .unwrap();
            assert_eq!(
                rows(&result),
                [
                    vec![Some("t_ok".into()), Some("raw".into()), Some("1".into())],
                    vec![
                        Some("t_second".into()),
                        Some("raw".into()),
                        Some("2".into())
                    ],
                ]
            );
            let batches: Vec<_> = source
                .policy
                .calls()
                .into_iter()
                .filter_map(|(_, call)| match call {
                    Call::Columns(catalog, columns) => {
                        assert_eq!(catalog, "ice");
                        Some(columns)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].len(), 2);
            assert!(
                batches[0]
                    .values()
                    .all(|columns| *columns == ["id".into(), "raw".into()].into())
            );
        }
    }
}

#[tokio::test]
async fn private_iceberg_storage_never_reaches_column_discovery_even_for_exact_literals() {
    for listing in LISTINGS {
        let names = ["__novarocks_mv_storage_data", "__novarocks_mv_state_data"];
        let source = Arc::new(Source {
            iceberg_public_views: true,
            tables: names.map(str::to_owned).into(),
            views: Ok(vec![]),
            ..Source::new()
        });
        for exact in [names.as_slice(), &[][..]] {
            assert!(
                listing
                    .read(source.clone(), vec![], exact)
                    .await
                    .unwrap()
                    .batches
                    .is_empty()
            );
            assert!(
                !source
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s.starts_with("discover:"))
            );
        }
    }
}
