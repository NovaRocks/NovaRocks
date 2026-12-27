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

//! Persisted Iceberg MV definition lookup and SQL identity helpers.

use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use sha2::{Digest, Sha256};

/// Computes the stable persisted-SQL fingerprint used by refresh artifacts.
pub fn mv_definition_fingerprint(select_sql: &str) -> String {
    hex::encode(Sha256::digest(select_sql.as_bytes()))
}

/// Project the exact catalog/namespace/table identity already retained by the lake view.
pub(crate) fn stored_mv_identity(
    projection: &novarocks_mv::persistence::keyed_documents::MvKeyedDocumentProjection,
) -> novarocks_catalog_types::naming::TableIdentity {
    let target = &projection.public_view().identity;
    novarocks_catalog_types::naming::TableIdentity::new(
        target.catalog_name.as_str(),
        &target.namespace,
        &target.view,
    )
}

/// Read the exact stored source. Resolution remains with the caller's frozen
/// definition context; the statement issuing a refresh supplies no defaults.
pub fn read_stored_mv_query(
    sql: &str,
    target: &novarocks_catalog_types::naming::TableIdentity,
) -> Result<novarocks_sql_parser::ast::Query, novarocks_sql::analyze_error::AnalyzeError> {
    use novarocks_sql::analyze_error::StoredDefinition;
    novarocks_sql_parser::parser::parse_query(sql).map_err(|error| {
        AnalyzeError::stored_definition_parse_failure(
            StoredDefinition::materialized_view(target.fqn()),
            std::sync::Arc::from(sql),
            error,
            None,
        )
    })
}

pub(crate) fn is_definition_failure(error: &AnalyzeError) -> bool {
    use novarocks_failure_types::{FailureClass, FailureProjection};

    if error.is_policy_error()
        || error.control_error().is_some()
        || error.source_failure().is_some_and(|cause| {
            matches!(
                cause.failure_fact().class(),
                FailureClass::Control | FailureClass::Resource | FailureClass::Dependency
            )
        })
    {
        return false;
    }
    if let Some(cause) =
        std::error::Error::source(error).and_then(|error| error.downcast_ref::<AnalyzeError>())
    {
        return is_definition_failure(cause);
    }
    !matches!(
        error.kind(),
        AnalyzeErrorKind::Internal
            | AnalyzeErrorKind::PermissionDenied
            | AnalyzeErrorKind::UnavailableImplementation
    )
}

pub(crate) fn stored_analysis_error(
    view: &novarocks_catalog_types::naming::TableIdentity,
    sql: &str,
    cause: AnalyzeError,
) -> AnalyzeError {
    AnalyzeError::stored_definition_analysis_failure(
        novarocks_sql::analyze_error::StoredDefinition::materialized_view(view.fqn()),
        std::sync::Arc::from(sql),
        cause,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definition_fingerprint_is_stable_for_the_same_sql() {
        assert_eq!(
            mv_definition_fingerprint("SELECT * FROM ice.db.t"),
            mv_definition_fingerprint("SELECT * FROM ice.db.t")
        );
        assert_ne!(
            mv_definition_fingerprint("SELECT * FROM ice.db.t"),
            mv_definition_fingerprint("SELECT * FROM ice.db.other")
        );
    }

    #[test]
    fn stored_mv_query_accepts_trino_delimited_names_without_rewriting() {
        use novarocks_sql_parser::ast::{SelectItem, SetExpr};
        let target = novarocks_catalog_types::naming::TableIdentity::new("ice", "db", "mv");
        let sql = "SELECT /* preserve */  1 AS \"MiXeD\"";
        let query = read_stored_mv_query(sql, &target).unwrap();
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        let SelectItem::SingleColumn(column) = &select.projection[0] else {
            panic!("expected ordinary projection");
        };
        let alias = column.alias.as_ref().unwrap();
        assert_eq!(alias.value, "MiXeD");
        assert!(alias.quoted);
        assert_eq!(&sql[alias.span.start()..alias.span.end()], "\"MiXeD\"");
    }

    #[test]
    fn parse_stored_select_rejects_non_query_and_legacy_sql() {
        let target = novarocks_catalog_types::naming::TableIdentity::new("ice", "db", "mv");
        for sql in [
            "DELETE FROM ice.db.t",
            "SELECT 1; SELECT 2",
            "SELECT `a` FROM t",
        ] {
            let original = novarocks_sql_parser::parser::parse_query(sql).unwrap_err();
            let error = read_stored_mv_query(sql, &target).unwrap_err();
            assert_eq!(error.code().as_str(), "sql.analyze.invalid_view");
            assert_eq!(error.stored_definition().unwrap().name(), "ice.db.mv");
            assert_eq!(error.stored_view_definition_source(), Some(sql));
            assert_eq!(
                std::error::Error::source(&error)
                    .and_then(|cause| cause.downcast_ref::<novarocks_sql_parser::ParserError>()),
                Some(&original)
            );
        }
    }

    #[test]
    fn stored_parser_failure_keeps_its_identity_source_and_actual_cause() {
        use novarocks_sql::analyze_error::StoredDefinitionKind;
        let target = novarocks_catalog_types::naming::TableIdentity::new("ice", "db", "mv");
        let sql = "SELECT\n (";
        let parser_error = novarocks_sql_parser::parser::parse_query(sql).unwrap_err();
        let parser_public = parser_error.to_user_error(sql);
        let error = read_stored_mv_query(sql, &target).unwrap_err();
        assert_eq!(error.code().as_str(), "sql.analyze.invalid_view");
        assert_eq!(
            error.stored_definition().unwrap().kind(),
            StoredDefinitionKind::MaterializedView
        );
        assert_eq!(error.stored_definition().unwrap().name(), "ice.db.mv");
        assert_eq!(error.stored_view_definition_source(), Some(sql));
        assert_eq!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<novarocks_sql_parser::ParserError>(),
            Some(&parser_error)
        );
        let public = error.to_user_error(None);
        assert!(public.location().is_none());
        assert!(public.message().contains("ice.db.mv"));
        assert!(public.message().contains(parser_public.code().as_str()));
        let location = parser_public.location().unwrap();
        assert!(
            public
                .message()
                .contains(&format!("{}:{}", location.line(), location.column()))
        );
    }

    #[test]
    fn definition_failures_follow_the_analysis_cause_in_the_saved_query() {
        use novarocks_scalar_types::CompileControlError;
        let span = novarocks_sql_parser::Span::new(0, 1);
        let target = novarocks_catalog_types::naming::TableIdentity::new("ice", "db", "mv");
        for reason in [
            AnalyzeError::mismatched_column_aliases("missing alias", span),
            AnalyzeError::duplicate_column_name("duplicate output", span),
            AnalyzeError::unsupported_expression("unsupported expression", span),
        ] {
            assert!(is_definition_failure(&stored_analysis_error(
                &target, "SELECT 1", reason
            )));
        }
        for reason in [
            AnalyzeError::internal("internal failure"),
            AnalyzeError::permission_denied("access denied", span),
            AnalyzeError::control(CompileControlError::Cancelled),
            AnalyzeError::control(CompileControlError::ResourceExhausted),
        ] {
            assert!(!is_definition_failure(&stored_analysis_error(
                &target, "SELECT 1", reason
            )));
        }
    }
}
