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

//! Runs the actual private FE record writer with actual SQL-owned Physical binding.
use super::{BindingRecordError, OriginalBindingRecordWriter};
use crate::fixtures::functions::Text;
use crate::query_execution::dependency_artifact_storage;
use crate::query_execution::tests::complete_dependency_fixture;
use dependency_artifact_storage::{CaptureOutputDescriptor, SqlDependencyArtifactFactory};
use novarocks_plan_codec::{
    host_projection_v2::AdmissionRefusal,
    physical_binding_v2::{
        ArgumentTypeIds, BindingProjectionLimits, BindingSource, FunctionBindingInput,
        ResultTypeIds, encode_function_bindings_with_host_in,
    },
    physical_type_v2::{EncodedTypeTable, TypeProjectionLimits, encode_type_table_sources},
};
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::session_control::{SessionToken, StatementToken};
use novarocks_query_admission::AdmissionConfig;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use prost::Message;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;
use std::{
    convert::Infallible,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        let p =
            std::env::temp_dir().join(format!("novarocks-binding-record-{}", uuid::Uuid::new_v4()));
        let mut b = std::fs::DirBuilder::new();
        #[cfg(unix)]
        b.mode(0o700);
        b.create(&p).unwrap();
        Self(p)
    }
    fn descriptor(&self, max: u64) -> CaptureOutputDescriptor {
        CaptureOutputDescriptor {
            version: 1,
            run_namespace: "actual".into(),
            output_root: self.0.clone(),
            max_statement_bytes: max,
        }
    }
    fn file(&self) -> std::path::PathBuf {
        self.0.join(format!("actual-{}-13.cap", (7u64 << 32) | 11))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn owner() -> StatementService {
    let v = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    v.admission.open();
    v
}
struct Control {
    resources: novarocks_query_results::ResultWindowAlias,
    used: AtomicU64,
    calls: Mutex<usize>,
    refuse: Option<(usize, CompileControlError)>,
}
impl Control {
    fn new(
        resources: novarocks_query_results::ResultWindowAlias,
        refuse: Option<(usize, CompileControlError)>,
    ) -> Self {
        Self {
            resources,
            used: AtomicU64::new(0),
            calls: Mutex::new(0),
            refuse,
        }
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, n: u32) -> Result<(), CompileControlError> {
        assert!(n <= 256);
        self.used
            .fetch_max(self.resources.retained_payload_bytes(), Ordering::Relaxed);
        let mut c = self.calls.lock().unwrap();
        *c += 1;
        if let Some((at, cause)) = self.refuse.clone()
            && *c == at
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn source<T>(f: impl FnOnce(&EncodedTypeTable<'_>, &[FunctionBindingInput<'_>]) -> T) -> T {
    let original = complete_dependency_fixture(
        &[&Text],
        "SELECT upper('kept') AS original_call",
        novarocks_sql::compiler::SessionOptimizerSettings {
            disabled_rules: vec!["FoldConstant".into()],
            enable_materialized_view_rewrite: Some(false),
            enable_common_subexpr_reuse: Some(false),
            ..Default::default()
        },
    );
    let binding = original
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .flat_map(|node| node.expressions.iter())
        .flat_map(|unit| unit.definitions())
        .find_map(|source| match &source.kind {
            novarocks_expression_types::ExprKind::FunctionCall { function, .. } => Some(function),
            _ => None,
        })
        .unwrap();
    let mut values = Vec::new();
    let mut ids = Vec::new();
    for v in &binding.argument_types {
        let novarocks_scalar_types::FunctionArgumentType::Value(v) = v else {
            panic!("actual UPPER value source");
        };
        let id = u32::try_from(values.len() + 100).unwrap();
        values.push((id, v.clone()));
        ids.push(ArgumentTypeIds::Value(id));
    }
    let result = u32::try_from(values.len() + 100).unwrap();
    values.push((result, binding.result_type.clone()));
    let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
    let types = encode_type_table_sources(
        &values,
        &[],
        TypeProjectionLimits {
            max_definitions: 64,
            max_expanded_nodes: 128,
            max_string_bytes: 65536,
        },
        &control,
    )
    .unwrap();
    let inputs = [FunctionBindingInput {
        id: 17,
        source: BindingSource::Scalar(binding),
        arguments: &ids,
        result: ResultTypeIds::Scalar(result),
    }];
    f(&types, &inputs)
}
fn limits() -> BindingProjectionLimits {
    BindingProjectionLimits {
        max_definitions: 64,
        max_type_references: 128,
        max_request_bytes: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}
#[test]
fn sql_dependency_original_binding_record_byte_overflow_keeps_original_error() {
    source(|types, inputs| {
        let dir = Directory::new();
        let owner = owner();
        let task = owner.test_query();
        let resources = task.statement.results().preparation();
        let factory = SqlDependencyArtifactFactory::try_new(dir.descriptor(1 << 20)).unwrap();
        let artifact = factory
            .begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &task.statement.clone(),
            )
            .unwrap();
        let mut writer = OriginalBindingRecordWriter::new(artifact);
        let mut stock = writer.projection_stock();
        let control = Control::new(resources.clone(), None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |facts| stock.admit(facts).map_err(AdmissionRefusal::Host),
            &mut work,
        )
        .unwrap();
        let full = resources.track_payload_bytes(u64::MAX).unwrap();
        assert!(matches!(
            writer.write_bindings(encoded, &mut stock, 2, 91, &mut work),
            Err(BindingRecordError::Work(
                novarocks_query::statement_error::StatementError::Result(
                    novarocks_query_results::ResultError::ArithmeticOverflow
                )
            ))
        ));
        assert!(writer.finish_storage().is_err());
        drop(full);
        assert_eq!(resources.retained_payload_bytes(), 0);
    })
}
#[test]
fn sql_dependency_original_binding_record_real_grant_charge_prost_and_drop() {
    source(|types, inputs| {
        let dir = Directory::new();
        let owner = owner();
        let task = owner.test_query();
        let resources = task.statement.results().preparation();
        let factory = SqlDependencyArtifactFactory::try_new(dir.descriptor(1 << 20)).unwrap();
        let artifact = factory
            .begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &task.statement.clone(),
            )
            .unwrap();
        let mut writer = OriginalBindingRecordWriter::new(artifact);
        let mut stock = writer.projection_stock();
        let control = Control::new(resources.clone(), None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |facts| stock.admit(facts).map_err(AdmissionRefusal::Host),
            &mut work,
        )
        .unwrap();
        let dto = encoded.owned_backing_bytes_observed(&mut work).unwrap();
        let expected = encoded.as_wire()[0].encode_to_vec();
        let grant = stock.limit as u64;
        assert!(grant >= dto as u64);
        assert_eq!(resources.retained_payload_bytes(), 0);
        writer
            .write_bindings(encoded, &mut stock, 2, 91, &mut work)
            .unwrap();
        assert!(control.used.load(Ordering::Relaxed) >= dto as u64);
        assert_eq!(resources.retained_payload_bytes(), 0);
        drop(stock);
        assert_eq!(resources.retained_payload_bytes(), 0);
        writer.finish_storage().unwrap();
        let raw = std::fs::read(dir.file()).unwrap();
        assert_eq!(&raw[..8], b"NRDEPS02");
        assert_eq!(raw[64], 2);
        assert_eq!(u64::from_le_bytes(raw[65..73].try_into().unwrap()), 91);
        assert_eq!(
            u64::from_le_bytes(raw[73..81].try_into().unwrap()),
            expected.len() as u64
        );
        assert_eq!(&raw[81..81 + expected.len()], expected);
        assert_eq!(&raw[81 + expected.len()..], b"NRFLUSH1");
        assert_eq!(writer.bytes_written(), raw.len() as u64);
    })
}
#[test]
fn sql_dependency_original_binding_record_missing_grant_is_not_late_permission_and_latches() {
    source(|types, inputs| {
        let dir = Directory::new();
        let owner = owner();
        let task = owner.test_query();
        let resources = task.statement.results().preparation();
        let factory = SqlDependencyArtifactFactory::try_new(dir.descriptor(1 << 20)).unwrap();
        let artifact = factory
            .begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &task.statement.clone(),
            )
            .unwrap();
        let mut writer = OriginalBindingRecordWriter::new(artifact);
        let mut stock = writer.projection_stock();
        let control = Control::new(resources.clone(), None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |_| -> Result<(), AdmissionRefusal<Infallible>> { Ok(()) },
            &mut work,
        )
        .unwrap();
        let result = writer.write_bindings(encoded, &mut stock, 2, 91, &mut work);
        assert!(
            matches!(result,Err(BindingRecordError::BackingExceedsGrant{actual,granted:0}) if actual>0)
        );
        assert!(writer.finish_storage().is_err());
        assert_eq!(std::fs::read(dir.file()).unwrap().len(), 64);
        assert_eq!(resources.retained_payload_bytes(), 0);
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |_| -> Result<(), AdmissionRefusal<Infallible>> { Ok(()) },
            &mut work,
        )
        .unwrap();
        let before = *control.calls.lock().unwrap();
        assert!(matches!(
            writer.write_bindings(encoded, &mut stock, 2, 91, &mut work),
            Err(BindingRecordError::Closed)
        ));
        assert_eq!(*control.calls.lock().unwrap(), before);
    })
}
#[test]
fn sql_dependency_original_binding_record_output_failure_releases_dto_before_stock_and_no_ack() {
    source(|types, inputs| {
        let dir = Directory::new();
        let owner = owner();
        let task = owner.test_query();
        let resources = task.statement.results().preparation();
        let factory = SqlDependencyArtifactFactory::try_new(dir.descriptor(64)).unwrap();
        let artifact = factory
            .begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &task.statement.clone(),
            )
            .unwrap();
        let mut writer = OriginalBindingRecordWriter::new(artifact);
        let mut stock = writer.projection_stock();
        let control = Control::new(resources.clone(), None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |facts| stock.admit(facts).map_err(AdmissionRefusal::Host),
            &mut work,
        )
        .unwrap();
        let error = writer
            .write_bindings(encoded, &mut stock, 2, 91, &mut work)
            .unwrap_err();
        assert!(matches!(
            error,
            BindingRecordError::Storage(dependency_artifact_storage::CaptureRecordError::Storage(
                dependency_artifact_storage::CaptureStorageError::StatementLimit { .. }
            ))
        ));
        assert_eq!(resources.retained_payload_bytes(), 0);
        drop(stock);
        assert_eq!(resources.retained_payload_bytes(), 0);
        assert!(writer.finish_storage().is_err());
        assert_eq!(std::fs::read(dir.file()).unwrap().len(), 64);
    })
}
#[test]
fn sql_dependency_original_binding_record_foreign_stock_rejected_before_encoding() {
    source(|types, inputs| {
        let dir = Directory::new();
        let a = owner();
        let b = owner();
        let ta = a.test_query();
        let ar = ta.statement.results().preparation();
        let tb = b.test_query();
        let br = tb.statement.results().preparation();
        let fa = SqlDependencyArtifactFactory::try_new(dir.descriptor(1 << 20)).unwrap();
        let mut other_descriptor = dir.descriptor(1 << 20);
        other_descriptor.run_namespace = "other".into();
        let fb = SqlDependencyArtifactFactory::try_new(other_descriptor).unwrap();
        let mut writer = OriginalBindingRecordWriter::new(
            fa.begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &ta.statement,
            )
            .unwrap(),
        );
        let other = OriginalBindingRecordWriter::new(
            fb.begin(
                StatementToken::new(
                    SessionToken::new(
                        novarocks_query::session_control::ClientSessionKey::new(
                            (7_u64 << 32) | 11_u64,
                        )
                        .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                &[42; 32],
                &tb.statement,
            )
            .unwrap(),
        );
        let mut stock = other.projection_stock();
        let control = Control::new(br.clone(), None);
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let encoded = encode_function_bindings_with_host_in(
            types,
            inputs,
            64 * 1024,
            limits(),
            &mut |facts| stock.admit(facts).map_err(AdmissionRefusal::Host),
            &mut work,
        )
        .unwrap();
        let error = writer
            .write_bindings(encoded, &mut stock, 2, 91, &mut work)
            .unwrap_err();
        assert!(matches!(error, BindingRecordError::ForeignStock));
        assert_eq!(ar.retained_payload_bytes(), 0);
        assert_eq!(br.retained_payload_bytes(), 0);
        drop(stock);
        assert_eq!(ar.retained_payload_bytes(), 0);
        assert_eq!(br.retained_payload_bytes(), 0);
    })
}

#[test]
fn sql_dependency_original_binding_record_every_control_refusal_has_no_footer_or_storage_ack() {
    source(|types, inputs| {
        let mut count = 0;
        for cause in [
            None,
            Some(CompileControlError::Cancelled),
            Some(CompileControlError::DeadlineExceeded),
            Some(CompileControlError::ResourceExhausted),
        ] {
            let range = if cause.is_none() { 1..=1 } else { 1..=count };
            for at in range {
                let dir = Directory::new();
                let owner = owner();
                let task = owner.test_query();
                let resources = task.statement.results().preparation();
                let factory =
                    SqlDependencyArtifactFactory::try_new(dir.descriptor(1 << 20)).unwrap();
                let artifact = factory
                    .begin(
                        StatementToken::new(
                            SessionToken::new(
                                novarocks_query::session_control::ClientSessionKey::new(
                                    (7_u64 << 32) | 11_u64,
                                )
                                .expect("nonzero fixture session"),
                            ),
                            13,
                        ),
                        &[42; 32],
                        &task.statement.clone(),
                    )
                    .unwrap();
                let mut writer = OriginalBindingRecordWriter::new(artifact);
                let mut stock = writer.projection_stock();
                let source_control = novarocks_sql::compiler::SqlCompileControl::unbounded();
                let mut source_work =
                    CompileCheckpoints::try_new(&source_control, CompilePhase::Encode).unwrap();
                let encoded = encode_function_bindings_with_host_in(
                    types,
                    inputs,
                    64 * 1024,
                    limits(),
                    &mut |facts| stock.admit(facts).map_err(AdmissionRefusal::Host),
                    &mut source_work,
                )
                .unwrap();
                let control = Control::new(
                    resources.clone(),
                    cause.clone().map(|cause| (at + 1, cause)),
                );
                let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
                let result = writer.write_bindings(encoded, &mut stock, 2, 91, &mut work);
                match cause.clone() {
                    None => {
                        result.unwrap();
                        count = *control.calls.lock().unwrap() - 1;
                        assert!(count > 0);
                    }
                    Some(expected) => {
                        assert!(
                            matches!(result,Err(BindingRecordError::Codec(novarocks_plan_codec::physical_binding_v2::BindingCodecError::Control(found))) if found==expected)
                        );
                        assert_eq!(*control.calls.lock().unwrap(), at + 1);
                        assert!(writer.finish_storage().is_err());
                        assert!(!std::fs::read(dir.file()).unwrap().ends_with(b"NRFLUSH1"));
                    }
                }
                assert_eq!(resources.retained_payload_bytes(), 0);
                drop(stock);
                assert_eq!(resources.retained_payload_bytes(), 0);
            }
        }
    })
}
