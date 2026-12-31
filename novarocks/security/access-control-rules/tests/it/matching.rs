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
use CatalogAction::*;
use SystemAction::*;
use novarocks_access_control_rules::AccessControlManager;
use serde_json::json;

fn table() -> TableName {
    TableName::new("sales", "orders")
}

fn names(values: &[&str]) -> Names {
    values.iter().map(|v| (*v).to_owned()).collect()
}

fn read(columns: &[&str], delegated: bool) -> CatalogAction {
    let columns = names(columns);
    if delegated {
        CreateViewWithSelectFromColumns {
            table: table(),
            branch: None,
            columns,
        }
    } else {
        SelectFromColumns {
            table: table(),
            branch: None,
            columns,
        }
    }
}

fn call(delegated: bool) -> CatalogAction {
    let schema = "system".into();
    let function = "table_changes".into();
    if delegated {
        CreateViewWithExecuteFunction { schema, function }
    } else {
        ExecuteFunction { schema, function }
    }
}

fn outcome(result: AccessResult, allowed: bool) {
    match result {
        Ok(()) => assert!(allowed, "unexpected grant"),
        Err(AccessError::Denied(reason)) => assert!(!allowed, "unexpected denial: {reason}"),
        Err(other) => panic!("unexpected authorization error: {other}"),
    }
}

async fn check(policy: &dyn ConnectorAccessControl, action: CatalogAction, allowed: bool) {
    outcome(
        policy.check_catalog(&alice(), "lake", &action).await,
        allowed,
    );
}

async fn matrix(
    policy: &dyn ConnectorAccessControl,
    ordinary: bool,
    grant_select: bool,
    grant_execute: bool,
) {
    check(policy, read(&[], false), ordinary).await;
    check(policy, read(&["id"], false), ordinary).await;
    check(policy, read(&["id"], true), grant_select).await;
    check(policy, call(false), ordinary).await;
    check(policy, call(true), grant_execute).await;
    for delegated in [false, true] {
        check(policy, read(&["id", "private"], delegated), false).await;
    }
}

#[tokio::test]
async fn ordinary_and_delegated_rights_are_independent_at_each_layer() {
    for (tables, functions, ordinary, grant) in [
        (vec![], vec![], false, false),
        (vec!["SELECT"], vec!["EXECUTE"], true, false),
        (vec!["GRANT_SELECT"], vec!["GRANT_EXECUTE"], true, true),
        (
            vec!["SELECT", "GRANT_SELECT"],
            vec!["EXECUTE", "GRANT_EXECUTE"],
            true,
            true,
        ),
    ] {
        let mut document = json!({
            "tables":[{"privileges":tables,"columns":[{"name":"private","allow":false}]}],
            "functions":[{"schema":"system","function":"table_changes","privileges":functions}],
        });
        matrix(
            connector(&document.to_string()).await.as_ref(),
            ordinary,
            grant,
            grant,
        )
        .await;
        for level in ["all", "read-only"] {
            document["catalogs"] = json!([{"catalog":"lake","allow":level}]);
            matrix(
                system(&document.to_string()).await.as_ref(),
                ordinary,
                grant && level == "all",
                grant,
            )
            .await;
        }
    }
}

fn stack(
    systems: Vec<Arc<dyn SystemAccessControl>>,
    connector: Arc<dyn ConnectorAccessControl>,
) -> AccessControlManager {
    AccessControlManager::new(systems, move |catalog| {
        assert_eq!(catalog, "lake");
        Ok(Some(connector.clone()))
    })
    .unwrap()
}

#[tokio::test]
async fn either_layer_can_revoke_read_or_execution() {
    let grants = r#"{"tables":[{"privileges":["GRANT_SELECT"],"columns":[{"name":"private","allow":false}]}],"functions":[{"privileges":["GRANT_EXECUTE"]}]}"#;
    let denied = r#"{"tables":[],"functions":[]}"#;
    for (s, c, allowed) in [
        (grants, grants, true),
        (grants, denied, false),
        (denied, grants, false),
    ] {
        let manager = stack(vec![system(s).await], connector(c).await);
        matrix(&manager, allowed, allowed, allowed).await;
    }
}

#[tokio::test]
async fn discovery_projects_grants_then_intersects_each_layer_in_order() {
    let sys=system(r#"{
        "catalogs":[{"catalog":"lake|hidden","allow":true},{"catalog":"owner","allow":"owner"}],
        "schemas":[], "catalog_session_properties":[],
        "tables":[{"catalog":"lake","schema":"sales|audit","table":"orders|notes","privileges":["SELECT"],"columns":[{"name":"secret","allow":false}]}]
    }"#).await;
    let other = system(
        r#"{"catalogs":[{"catalog":"lake","allow":true},{"catalog":"system","allow":false}]}"#,
    )
    .await;
    let local=connector(r#"{
        "schemas":[],
        "tables":[{"schema":"sales|local","table":"orders|prices","privileges":["SELECT"],"columns":[{"name":"private","allow":false}]}]
    }"#).await;
    let user = alice();
    let all = names(&["lake", "owner", "hidden", "system"]);
    assert_eq!(
        sys.filter_catalogs(&user, all.clone()).await.unwrap(),
        names(&["lake", "owner", "system"])
    );
    let manager = stack(vec![sys, other], local);
    assert_eq!(
        manager.filter_catalogs(&user, all).await.unwrap(),
        names(&["lake"])
    );
    assert_eq!(
        manager
            .filter_schemas(&user, "lake", names(&["sales", "local", "audit"]))
            .await
            .unwrap(),
        names(&["sales"])
    );
    let columns = Columns::from([
        (table(), names(&["id", "secret", "private"])),
        (TableName::new("sales", "notes"), names(&["id"])),
        (TableName::new("sales", "prices"), names(&["id"])),
    ]);
    assert_eq!(
        manager
            .filter_columns(&user, "lake", columns)
            .await
            .unwrap(),
        Columns::from([(table(), names(&["id"]))])
    );
}

#[tokio::test]
async fn missing_schema_section_grants_name_discovery_without_table_reads() {
    let user = alice();
    for policy in [
        connector(r#"{"tables":[]}"#).await,
        system(r#"{"tables":[]}"#).await as Arc<dyn ConnectorAccessControl>,
    ] {
        let tables = Tables::from([table()]);
        assert_eq!(
            policy
                .filter_tables(&user, "lake", tables.clone())
                .await
                .unwrap(),
            tables
        );
        check(policy.as_ref(), read(&[], false), false).await;
        check(policy.as_ref(), ShowColumns(table()), false).await;
        check(
            policy.as_ref(),
            SelectFromColumns {
                table: TableName::new("information_schema", "tables"),
                branch: None,
                columns: Names::new(),
            },
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn only_listing_grant_select_column_names_differs_between_file_dialects() {
    let text = r#"{"tables":[{"privileges":["GRANT_SELECT"],"columns":[{"name":"private","allow":false}]}]}"#;
    let user = alice();
    let input = Columns::from([(table(), names(&["id", "private"]))]);
    let sys = system(text).await;
    let local = connector(text).await;
    assert_eq!(
        sys.filter_columns(&user, "lake", input.clone())
            .await
            .unwrap()[&table()],
        names(&["id"])
    );
    assert_eq!(
        local
            .filter_columns(&user, "lake", input.clone())
            .await
            .unwrap(),
        input
    );
    check(sys.as_ref(), read(&["private"], false), false).await;
    check(local.as_ref(), read(&["private"], false), false).await;
}

#[tokio::test]
async fn file_defaults_and_ordered_query_owner_matching() {
    let user = alice();
    let default = system("{}").await;
    for (action, allowed) in [
        (ReadSystemInformation, false),
        (WriteSystemInformation, false),
        (ExecuteQuery("q".into()), true),
        (ViewQueryOwnedBy("bob".into()), true),
        (KillQueryOwnedBy("bob".into()), true),
        (Impersonate("bob".into()), false),
        (CreateCatalog("new".into()), false),
        (SetSystemSessionProperty("any".into()), true),
    ] {
        outcome(default.check_system(&user, &action).await, allowed);
    }
    let restricted = system(
        r#"{
        "queries":[
          {"role":".*","allow":["kill"]},
          {"queryOwner":"ops","allow":[]},
          {"group":"data","queryOwner":"ops|bob","allow":["view"]},
          {"user":"alice","allow":["EXECUTE","KILL"]}],
        "system_information":[{"user":"alice","allow":["read"]}],
        "system_session_properties":[],
        "catalog_session_properties":[{"catalog":"lake","property":"test","allow":true}]
    }"#,
    )
    .await;
    for (action, allowed) in [
        (ReadSystemInformation, true),
        (WriteSystemInformation, false),
        (ExecuteQuery("q".into()), true),
        (ViewQueryOwnedBy("bob".into()), true),
        (KillQueryOwnedBy("bob".into()), false),
        (KillQueryOwnedBy("ops".into()), false),
        (KillQueryOwnedBy("other".into()), true),
        (SetSystemSessionProperty("test".into()), false),
    ] {
        outcome(restricted.check_system(&user, &action).await, allowed);
    }
    assert_eq!(
        restricted
            .filter_view_query_owned_by(&user, names(&["bob", "ops", "other"]))
            .await
            .unwrap(),
        names(&["bob"])
    );
    check(
        restricted.as_ref(),
        SetCatalogSessionProperty("test".into()),
        true,
    )
    .await;
    check(
        restricted.as_ref(),
        SetCatalogSessionProperty("Test".into()),
        false,
    )
    .await;
    let empty = system(r#"{"catalogs":[],"queries":[]}"#).await;
    outcome(
        empty
            .check_system(&user, &AccessCatalog("system".into()))
            .await,
        true,
    );
    outcome(
        empty
            .check_system(&user, &AccessCatalog("lake".into()))
            .await,
        false,
    );
    outcome(
        empty.check_system(&user, &ExecuteQuery("q".into())).await,
        false,
    );
}

#[tokio::test]
async fn principals_and_impersonation_use_their_own_replacement_and_matching_rules() {
    let user = alice();
    let principal = system(
        r#"{"principals":[{"principal":"([^@]+)@ORG","principal_to_user":"$1","allow":true}]}"#,
    )
    .await;
    for (name, allowed) in [("alice", true), ("bob", false)] {
        outcome(
            principal
                .check_system(
                    &user,
                    &SetUser {
                        principal: "alice@ORG".into(),
                        user: name.into(),
                    },
                )
                .await,
            allowed,
        );
    }
    outcome(
        principal
            .check_system(&user, &Impersonate("bob".into()))
            .await,
        true,
    );
    let impersonation = system(
        r#"{"impersonation":[
        {"original_role":".*","new_user":".*"},
        {"original_user":"(ali)ce","new_user":"$1ce_.*","allow":false},
        {"originalUser":"(.*)","newUser":"$1.*"}]}"#,
    )
    .await;
    for (name, allowed) in [("alice_mask", false), ("alice2", true), ("bob", false)] {
        outcome(
            impersonation
                .check_system(&user, &Impersonate(name.into()))
                .await,
            allowed,
        );
    }
}

#[tokio::test]
async fn java_full_match_and_quoted_user_substitution() {
    let policy = system(
        r#"{"catalogs":[{"catalog":"home_{user}","group":"d\\w+","allow":"ALL"}],"schemas":[],
        "tables":[{"schema":"{user}","table":"(?i)foo","privileges":["SELECT"]}]}"#,
    )
    .await;
    let user = AccessSubject::new("a.+", vec!["data".into()]).unwrap();
    assert_eq!(
        policy
            .filter_catalogs(&user, names(&["home_a.+", "home_alice", "HOME_a.+"]))
            .await
            .unwrap(),
        names(&["home_a.+"])
    );
    for (schema, name, allowed) in [
        ("a.+", "Foo", true),
        ("a.a", "foo", false),
        ("a.+", "fooo", false),
    ] {
        outcome(
            policy
                .check_catalog(
                    &user,
                    "home_a.+",
                    &SelectFromColumns {
                        table: TableName::new(schema, name),
                        branch: None,
                        columns: Names::new(),
                    },
                )
                .await,
            allowed,
        );
    }
    let digits = system(r#"{"catalogs":[{"catalog":"\\d+","allow":"all"}]}"#).await;
    assert_eq!(
        digits
            .filter_catalogs(&alice(), names(&["01", "٠١"]))
            .await
            .unwrap(),
        names(&["01"])
    );
    let dot = system(r#"{"catalogs":[{"catalog":".*","allow":true}]}"#).await;
    assert!(
        dot.filter_catalogs(&alice(), names(&["a\rb", "a\u{85}b", "a\u{2028}b"]))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn branches_table_procedures_and_mutations_have_distinct_checks() {
    let sys = system("{}").await;
    let local = connector(r#"{"tables":[{"privileges":["DELETE","UPDATE"]}]}"#).await;
    for action in [
        ShowBranches(table()),
        CreateBranch {
            table: table(),
            branch: "b".into(),
        },
        DropBranch {
            table: table(),
            branch: "b".into(),
        },
        FastForwardBranch {
            table: table(),
            from: "a".into(),
            to: "b".into(),
        },
    ] {
        assert!(matches!(
            sys.check_catalog(&alice(), "lake", &action).await,
            Err(AccessError::NotSupported(_))
        ));
        check(
            local.as_ref(),
            action.clone(),
            matches!(action, ShowBranches(_)),
        )
        .await;
        check(connector("{}").await.as_ref(), action, true).await;
    }
    for (action, allowed) in [
        (
            InsertIntoTable {
                table: table(),
                branch: None,
            },
            false,
        ),
        (
            DeleteFromTable {
                table: table(),
                branch: Some("b".into()),
            },
            true,
        ),
        (TruncateTable(table()), true),
        (RefreshMaterializedView(table()), true),
        (ShowCreateTable(table()), false),
        (
            ExecuteProcedure {
                schema: "sales".into(),
                procedure: "add_files".into(),
            },
            false,
        ),
        (
            ExecuteTableProcedure {
                table: table(),
                procedure: "add_files".into(),
            },
            true,
        ),
    ] {
        check(local.as_ref(), action, allowed).await;
    }
}

#[tokio::test]
async fn rename_requires_both_names_and_transfer_requires_ownership_plus_authorization() {
    let document = r#"{
        "schemas":[{"schema":"sales","owner":true}],
        "tables":[{"table":"orders|new_orders","privileges":["OWNERSHIP"]}],
        "authorization":[{"original_group":"data","new_user":"bob"}]
    }"#;
    for policy in [
        connector(document).await,
        system(document).await as Arc<dyn ConnectorAccessControl>,
    ] {
        for (action, allowed) in [
            (
                RenameTable {
                    from: table(),
                    to: TableName::new("sales", "other"),
                },
                false,
            ),
            (
                RenameView {
                    from: table(),
                    to: TableName::new("sales", "new_orders"),
                },
                true,
            ),
            (
                RenameSchema {
                    from: "sales".into(),
                    to: "other".into(),
                },
                false,
            ),
            (
                SetViewAuthorization {
                    view: table(),
                    user: "bob".into(),
                },
                true,
            ),
            (
                SetMaterializedViewAuthorization {
                    view: table(),
                    user: "eve".into(),
                },
                false,
            ),
            (
                SetMaterializedViewAuthorization {
                    view: TableName::new("sales", "other"),
                    user: "bob".into(),
                },
                false,
            ),
        ] {
            check(policy.as_ref(), action, allowed).await;
        }
    }
}

#[tokio::test]
async fn read_only_show_create_and_builtin_function_differences() {
    let reader = Arc::new(Static(vec![]));
    let sys = SystemPolicy::ReadOnly.load(reader.clone()).await.unwrap();
    let local = ConnectorPolicy::ReadOnly.load(reader).await.unwrap();
    for (action, allowed) in [
        (ReadSystemInformation, false),
        (WriteSystemInformation, false),
        (ExecuteQuery("q".into()), true),
        (KillQueryOwnedBy("bob".into()), false),
    ] {
        outcome(sys.check_system(&alice(), &action).await, allowed);
    }
    check(sys.as_ref(), ShowCreateTable(table()), false).await;
    check(local.as_ref(), ShowCreateTable(table()), true).await;
    let builtin = ExecuteFunction {
        schema: "builtin".into(),
        function: "lower".into(),
    };
    outcome(sys.check_catalog(&alice(), "system", &builtin).await, true);
    check(local.as_ref(), builtin, false).await;
    check(local.as_ref(), read(&["private"], true), true).await;
    check(local.as_ref(), TruncateTable(table()), false).await;
}

#[tokio::test]
async fn malformed_conditions_unknown_fields_and_invalid_policy_structures_never_load() {
    for text in [
        r#"{"impersonation":[{"new_user":"x","group":"team"}]}"#,
        r#"{"principals":[{"principal":"x","principal_to_user":"$1"}]}"#,
        r#"{"authorization":[{"original_user":"x"}]}"#,
        r#"{"queries":[{"queryOwner":"x","allow":["execute"]}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"filter":true}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"filter_environment":{"user":1}}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"columns":[{"name":"id","mask":0}]}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"columns":[{"name":"id","mask_environment":{"unknown":"reader"}}]}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"columns":[{"name":"id"},{"name":"id"}]}]}"#,
        r#"{"tables":[{"privileges":["select"]}]}"#,
        r#"{"tables":[{"privileges":[],"user":"(?=a).*"}]}"#,
        r#"{"tables":[{"privileges":[],"user":"a++"}]}"#,
        r#"{"tables":[{"privileges":[],"user":"(a)\\1"}]}"#,
        r#"{"tables":[{"privileges":[],"user":"(a$)\\n"}]}"#,
        r#"{"tables":[{"privileges":[],"user":"a{ 2}"}]}"#,
        r#"{"tables":[{"privileges":[],"user":"(.*)*"}]}"#,
        r#"{"tables":[{"privileges":[],"schema":"({user})*("}]}"#,
        r#"{"principals":[{"principal":"([a-z])+","principal_to_user":"$1"}]}"#,
        r#"{"principals":[{"principal":"(.+)","principal_to_user":"${user}"}]}"#,
        r#"{"impersonation":[{"original_user":"([a-z])+","new_user":"$1.*"}]}"#,
        r#"{"impersonation":[{"original_user":"(.+)","new_user":"$1("}]}"#,
        // Trino reads new_user as an expression before it fills in the groups.
        r#"{"impersonation":[{"original_user":"(?<team>.+)","new_user":"${team}"}]}"#,
        r#"{"impersonation":[{"original_user":"(.+)","new_user":"$1\\y"}]}"#,
        r#"{"unknown":[]}"#,
    ] {
        assert!(
            SystemPolicy::File(file())
                .load(Arc::new(Static(text.into())))
                .await
                .is_err(),
            "{text}"
        );
    }
    for text in [
        r#"{"tables":[{"role":"r","privileges":[]}]}"#,
        r#"{"catalogs":[]}"#,
        r#"{"functions":[{"catalog":"lake","privileges":[]}]}"#,
        r#"{"authorization":[{"originalRole":"x","new_user":"a"}]}"#,
        r#"{"authorization":[{"newRole":"x"}]}"#,
        r#"{"tables":[{"privileges":["SELECT"],"filter":true}]}"#,
    ] {
        assert!(
            ConnectorPolicy::File(file())
                .load(Arc::new(Static(text.into())))
                .await
                .is_err(),
            "{text}"
        );
    }
}

#[tokio::test]
async fn system_order_and_error_categories_are_preserved_across_awaits() {
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let first = Arc::new(TestPolicy::default());
    let second = Arc::new(TestPolicy::default());
    let local = Arc::new(TestPolicy::default());
    let manager = stack(vec![first.clone(), second.clone()], local.clone());
    let user = alice();
    first.hide_query_owner("bob");
    manager
        .filter_view_query_owned_by(&user, names(&["bob", "carl"]))
        .await
        .unwrap();
    assert_eq!(second.calls()[0].1, Call::Owners(names(&["carl"])));
    let action = ExecuteTableProcedure {
        table: table(),
        procedure: "optimize".into(),
    };
    let call = Call::Catalog("lake".into(), action.clone());
    let (entered, release) = first.suspend(call.clone());
    let mut check = manager.check_catalog(&user, "lake", &action);
    assert!(futures::poll!(&mut check).is_pending());
    entered.await.unwrap();
    assert_eq!(second.calls().len(), 1);
    assert!(local.calls().is_empty());
    let error = AccessError::SourceUnavailable("HTTP request failed".into());
    release.send(Err(error.clone())).unwrap();
    assert_eq!(check.await, Err(error));
    assert_eq!(second.calls().len(), 1);
    assert!(local.calls().is_empty());
    manager.check_catalog(&user, "lake", &action).await.unwrap();
    assert_eq!(local.calls(), vec![(user, call)]);
}

#[tokio::test]
async fn principal_replacement_search_starts_again_after_a_full_match() {
    let policy =
        system(r#"{"principals":[{"principal":"(.*)","principal_to_user":"$1-x","allow":true}]}"#)
            .await;
    for (name, allowed) in [("alice-x", false), ("alice-x-x", true)] {
        outcome(
            policy
                .check_system(
                    &alice(),
                    &SetUser {
                        principal: "alice".into(),
                        user: name.into(),
                    },
                )
                .await,
            allowed,
        );
    }
}

#[tokio::test]
async fn leading_flags_apply_to_rules_in_order() {
    let policy = system(
        r#"{"impersonation":[
        {"new_user":"(?i)[a-c]lice","allow":false},
        {"new_user":"(?is)team.+","allow":true},
        {"new_user":"(?s)(?i)night.+","allow":true},
        {"new_user":"[A-Z].*","allow":true}]}"#,
    )
    .await;
    for (name, allowed) in [
        ("Alice", false),
        ("BLICE", false),
        ("Dlice", true),
        ("TEAM\nx", true),
        ("Night\nx", true),
        ("other", false),
        // Java folds only ASCII letters, so the Kelvin sign is no letter k.
        ("nigh\u{212a}", false),
    ] {
        outcome(
            policy
                .check_system(&alice(), &Impersonate(name.into()))
                .await,
            allowed,
        );
    }
}

#[tokio::test]
async fn captures_fill_principal_and_impersonation_templates() {
    let policy = system(
        r#"{"principals":[{"principal":"(?<user>[^@]+)@(?<realm>.+)","principal_to_user":"${user}","allow":true}],
        "impersonation":[{"original_user":"(?<team>ali|bo)(?:ce|b)","new_user":"$1_.*"}]}"#,
    )
    .await;
    for (user, allowed) in [("alice", true), ("ORG", false)] {
        let action = SetUser {
            principal: "alice@ORG".into(),
            user: user.into(),
        };
        outcome(policy.check_system(&alice(), &action).await, allowed);
    }
    for (user, allowed) in [("ali_etl", true), ("bo_etl", false), ("ali", false)] {
        outcome(
            policy
                .check_system(&alice(), &Impersonate(user.into()))
                .await,
            allowed,
        );
    }
}

#[tokio::test]
async fn user_placeholder_is_literal_text_with_the_flags_of_the_rule() {
    let policy = system(
        r#"{"catalogs":[
        {"catalog":"home_{user}","allow":"all"},
        {"catalog":"(?i)any_{user}","allow":"all"}]}"#,
    )
    .await;
    for (name, granted, refused) in [
        ("a.b", ["home_a.b", "ANY_A.B"], ["home_axb", "any_axb"]),
        ("a+", ["home_a+", "any_A+"], ["home_aa", "home_A+"]),
        ("a(b", ["home_a(b", "Any_A(B"], ["home_ab", "home_a(B"]),
    ] {
        let user = AccessSubject::new(name, vec![]).unwrap();
        let mut all = names(&granted);
        all.extend(names(&refused));
        assert_eq!(
            policy.filter_catalogs(&user, all).await.unwrap(),
            names(&granted),
            "{name}"
        );
    }
}

#[tokio::test]
async fn denied_mutations_name_the_user_facing_target_and_branch() {
    let policy = connector(r#"{"tables":[]}"#).await;
    assert_eq!(
        policy
            .check_catalog(
                &alice(),
                "lake",
                &DeleteFromTable {
                    table: table(),
                    branch: Some("audit".into())
                }
            )
            .await,
        Err(AccessError::Denied(
            "Cannot delete from branch audit in table lake.sales.orders".into()
        ))
    );
}

#[tokio::test]
async fn delegated_denials_name_the_actual_owner_and_object() {
    let policy = connector(r#"{"tables":[],"functions":[]}"#).await;
    let subject = AccessSubject::new("Owner", vec![]).unwrap();
    for (action, reason) in [
        (
            read(&["id"], true),
            "View owner 'Owner' cannot create view that selects from lake.sales.orders",
        ),
        (
            call(true),
            "View owner 'Owner' cannot create view that executes function lake.system.table_changes",
        ),
        (
            read(&["id"], false),
            "Cannot select from table lake.sales.orders",
        ),
        (
            call(false),
            "Cannot execute function lake.system.table_changes",
        ),
    ] {
        assert_eq!(
            policy.check_catalog(&subject, "lake", &action).await,
            Err(AccessError::Denied(reason.into()))
        );
    }
}

fn document(sql: &str, masked: bool) -> String {
    let columns = if masked {
        json!([{"name":"phone","mask":"NULL","mask_environment":{"user":"reader"}}])
    } else {
        json!([])
    };
    json!({"tables":[{"table":"orders","privileges":[],"filter":sql,"columns":columns},{"privileges":["SELECT"],"filter":"unreachable"}]}).to_string()
}

#[tokio::test]
async fn expressions_merge_connector_first_and_duplicate_masks_fail_before_column_access() {
    let user = AccessSubject::new("alice", vec![]).unwrap();
    let table = TableName::new("sales", "orders");
    let columns = Names::from(["phone".into()]);
    for duplicate in [false, true] {
        let connector = connector(&document("c", true)).await;
        let manager = AccessControlManager::new(
            vec![
                system(&document("s1", duplicate)).await,
                system(&document("s2", false)).await,
            ],
            move |_| Ok(Some(connector.clone())),
        )
        .unwrap();
        let filters = manager
            .get_row_filters(&user, "lake", &table)
            .await
            .unwrap();
        assert_eq!(
            filters.iter().map(|f| f.sql.as_str()).collect::<Vec<_>>(),
            ["c", "s1", "s2"]
        );
        let masks = manager
            .get_column_masks(&user, "lake", &table, &columns)
            .await;
        if duplicate {
            assert_eq!(
                masks,
                Err(ColumnMaskError::Duplicate {
                    column: "phone".into()
                })
            );
        } else {
            assert_eq!(
                masks.unwrap()["phone"].environment_user.as_deref(),
                Some("reader")
            );
        }
        assert!(
            manager
                .get_column_masks(&user, "lake", &table, &Names::from(["amount".into()]))
                .await
                .unwrap()
                .is_empty()
        );
        let info = TableName::new("information_schema", "orders");
        assert!(
            manager
                .get_row_filters(&user, "lake", &info)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            manager
                .get_column_masks(&user, "lake", &info, &columns)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn table_ownership_does_not_confer_schema_ownership_or_procedure_execution() {
    let procedure = ExecuteProcedure {
        schema: "system".into(),
        procedure: "flush_metadata_cache".into(),
    };
    for (first, second, owner) in [
        ("OWNERSHIP", "SELECT", true),
        ("SELECT", "OWNERSHIP", false),
    ] {
        let policy = connector(
            &json!({
                "schemas":[],
                "tables":[
                    {"schema":"sales","table":"orders","privileges":[first]},
                    {"schema":"sales","privileges":[second]}
                ],
                "procedures":[]
            })
            .to_string(),
        )
        .await;
        check(policy.as_ref(), ShowCreateSchema("sales".into()), false).await;
        check(policy.as_ref(), ShowCreateTable(table()), owner).await;
        check(policy.as_ref(), ShowColumns(table()), true).await;
        check(policy.as_ref(), read(&["amount"], false), !owner).await;
        check(policy.as_ref(), procedure.clone(), false).await;
    }
    let read_only = ConnectorPolicy::ReadOnly
        .load(Arc::new(Static(vec![])))
        .await
        .unwrap();
    check(read_only.as_ref(), procedure, false).await;
}

#[tokio::test]
async fn bound_metadata_uses_the_base_only_for_connector_column_permissions() {
    let user = alice();
    let system_rules = r#"{"schemas":[],"tables":[{"table":"orders[$].*","privileges":["SELECT"],"filter":"s"},{"privileges":[]}]}"#;
    let file = r#"{"schemas":[],"tables":[
        {"table":"orders","privileges":["SELECT"],"columns":[{"name":"hidden","allow":false}]},
        {"table":"orders[$].*","privileges":["INSERT"],"filter":"c","columns":[{"name":"key","mask":"0"}]}
    ]}"#;
    let manager = stack(vec![system(system_rules).await], connector(file).await);
    let mut proposed = Columns::new();
    let mut expected = Columns::new();
    for (suffix, key) in [("partitions", "ds"), ("properties", "key")] {
        let actual = format!("orders${suffix}");
        let derived = TableName::metadata_relation("sales", actual.clone(), "orders");
        let unbound = TableName::new("sales", actual);
        check(&manager, ShowColumns(derived.clone()), true).await;
        check(&manager, ShowCreateTable(derived.clone()), false).await;
        for (table, column, ok) in [
            (derived.clone(), key, true),
            (derived.clone(), "hidden", false),
            (unbound, key, false),
        ] {
            check(
                &manager,
                SelectFromColumns {
                    table,
                    branch: None,
                    columns: names(&[column]),
                },
                ok,
            )
            .await;
        }
        let filters = manager
            .get_row_filters(&user, "lake", &derived)
            .await
            .unwrap();
        assert_eq!(
            filters.iter().map(|f| f.sql.as_str()).collect::<Vec<_>>(),
            ["c", "s"]
        );
        let masks = manager
            .get_column_masks(&user, "lake", &derived, &names(&["key"]))
            .await
            .unwrap();
        assert_eq!(masks["key"].sql, "0");
        proposed.insert(derived.clone(), names(&[key, "hidden"]));
        expected.insert(derived, names(&[key]));
    }
    assert_eq!(
        manager
            .filter_columns(&user, "lake", proposed)
            .await
            .unwrap(),
        expected
    );
    let denied = stack(
        vec![system(r#"{"tables":[{"table":"orders","privileges":["SELECT"]}]}"#).await],
        connector(file).await,
    );
    check(
        &denied,
        ShowColumns(TableName::metadata_relation(
            "sales",
            "orders$properties".into(),
            "orders",
        )),
        false,
    )
    .await;
}
