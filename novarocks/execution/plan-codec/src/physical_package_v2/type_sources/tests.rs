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

//! Inspect original type roots and repeated addresses across cuts.

use super::*;
use novarocks_connector_types as c;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::{collections::HashMap, sync::Mutex};

const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    events: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut events = self.events.lock().unwrap();
        let at = events.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after refusal");
        }
        events.push((phase, units));
        if let Some((stop, cause)) = self.stop.clone()
            && at == stop
        {
            return Err(cause);
        }
        Ok(())
    }
}
fn package() -> p::FragmentPackage {
    let selected_catalog_name = c::CatalogName::try_from_canonical("lake").unwrap();
    let catalog = c::CatalogHandle::new(
        selected_catalog_name.clone(),
        c::CatalogVersion::from_bytes([7; 32]),
    );
    let connector = c::ConnectorName::parse("iceberg").unwrap();
    let binding = c::ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let payload = c::ConnectorEncodedPayload::new(
        c::ConnectorEnvelopeHeader::new(connector, catalog, c::ConnectorCodecCategory::WriteHandle),
        vec![7u8].into(),
    );
    let recipe = c::ConnectorWriteRecipeDraft::try_new(
        binding,
        payload,
        c::ConnectorWriteInputShape::Data {
            fields: vec![c::ConnectorWriteFieldBinding::new(
                c::ConnectorWriteFieldToken::from_bytes([1; 32]),
                Field::new("v", DataType::Int64, false).with_metadata(HashMap::from([
                    ("large".into(), "雪".repeat(6826) + "ab"),
                    ("embedded".into(), "a\0b".into()),
                ])),
            )],
        },
    )
    .unwrap();
    // Original physical producer + stream + finisher, original cut
    // derivation and full Package publication; not an unchecked DTO.
    crate::physical_type_v2::tests::sender::checked_writer_package(recipe)
}

#[test]
fn checked_writer_package_preserves_original_root_addresses_and_cut_repetitions() {
    let package = package();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut roots = Vec::new();
    visit_package_type_sources::<CompileControlError>(
        &package,
        &mut |occurrence, source, _| {
            roots.push((occurrence, source));
            Ok(())
        },
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    // Six Values (including the private writer projection), one constant
    // expression, one target field, four Writer output fields, three
    // ordered four-field cut copies, the constant pool's original value
    // type and Field, and one independent original recipe Field.
    assert_eq!(roots.len(), 27);
    assert_eq!(package.constants().entries().len(), 1);
    let (&pool_id, pool) = package.constants().entries().iter().next().unwrap();
    let constant_roots: Vec<_> = roots
        .iter()
        .filter(|(occurrence, _)| occurrence.owner == PackageTypeOwner::Constant(pool_id))
        .collect();
    assert_eq!(constant_roots.len(), 2);
    assert_eq!(constant_roots[0].0.channel, PackageTypeChannel::Value);
    let PackageTypeSource::Value(actual_type) = constant_roots[0].1 else {
        panic!("constant complete value type loan");
    };
    assert!(std::ptr::eq(actual_type, pool.value_type()));
    assert_eq!(
        constant_roots[1].0.channel,
        PackageTypeChannel::ConstantField
    );
    let PackageTypeSource::SourceField(actual_field) = constant_roots[1].1 else {
        panic!("constant original Field loan");
    };
    assert!(std::ptr::eq(actual_field, pool.field_ref()));
    for ((id, value), (occurrence, source)) in package.fragment().values().iter().zip(&roots) {
        assert_eq!(occurrence.owner, PackageTypeOwner::Value(*id));
        let PackageTypeSource::Value(actual) = source else {
            panic!("Value loan");
        };
        assert!(std::ptr::eq(*actual, &value.ty));
    }
    let (node, recipe) = package.writes().iter().next().unwrap();
    let (occurrence, source) = roots.last().unwrap();
    assert_eq!(occurrence.owner, PackageTypeOwner::Recipe(*node));
    assert_eq!(
        occurrence.channel,
        PackageTypeChannel::WriterField {
            role: WriterTypeRootRole::Data,
            ordinal: 0
        }
    );
    let PackageTypeSource::WriterField {
        recipe: actual,
        binding,
        role,
        ordinal,
    } = source
    else {
        panic!("writer loan");
    };
    assert!(std::ptr::eq(*actual, recipe));
    assert!(std::ptr::eq(
        *binding,
        recipe.input().fields_iter().next().unwrap()
    ));
    assert_eq!((*role, *ordinal), (WriterTypeRootRole::Data, 0));
    assert_eq!(binding.field().metadata()["large"].len(), 20 * 1024);
    assert_eq!(binding.field().metadata()["embedded"], "a\0b");
    let cut = &package.cuts().outbound[0];
    let cut_roots: Vec<_> = roots
        .iter()
        .filter(|(occurrence, _)| matches!(occurrence.owner, PackageTypeOwner::Cut { .. }))
        .collect();
    assert_eq!(cut_roots.len(), 12);
    for ordinal in 0..4 {
        assert_eq!(
            cut_roots[ordinal].0.channel,
            PackageTypeChannel::CutProjection(ordinal)
        );
        assert_eq!(
            cut_roots[ordinal + 4].0.channel,
            PackageTypeChannel::CutDestinationImport(ordinal)
        );
        assert_eq!(
            cut_roots[ordinal + 8].0.channel,
            PackageTypeChannel::CutWriterResult(ordinal)
        );
        for (root, expected) in [
            (cut_roots[ordinal], &cut.projection[ordinal].ty),
            (
                cut_roots[ordinal + 4],
                &cut.destination_imports[ordinal].source.ty,
            ),
            (
                cut_roots[ordinal + 8],
                &match &cut.payload {
                    p::ExchangePayloadContract::WriterResults(result) => result,
                    _ => panic!("expected writer result proof"),
                }
                .fields[ordinal]
                    .ty,
            ),
        ] {
            let PackageTypeSource::Value(actual) = root.1 else {
                panic!("cut Value loan");
            };
            assert!(std::ptr::eq(actual, expected));
        }
    }
    assert_eq!(roots[0].0.fragment, package.fragment().id());
    assert!(
        control
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|(phase, _)| *phase == CompilePhase::Encode)
    );
}

#[derive(Debug, Eq, PartialEq)]
enum Error {
    Control(CompileControlError),
    Captured(usize),
}
impl From<CompileControlError> for Error {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}

#[test]
fn checked_package_every_actual_small_callback_and_capture_error_returns_without_footer() {
    let package = package();
    let run = |stop| {
        let control = Control {
            stop,
            ..Default::default()
        };
        let outcome = (|| {
            let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode)?;
            visit_package_type_sources::<CompileControlError>(
                &package,
                &mut |_, _, work| {
                    // A real caller boundary after receiving each loan. This
                    // callback adds no synthetic work or second scope.
                    work.flush()
                },
                &mut work,
            )?;
            work.finish()
        })();
        let trace = control.events.into_inner().unwrap();
        (outcome, trace)
    };
    let (outcome, trace) = run(None);
    assert!(outcome.is_ok());
    assert!(trace.len() > 24);
    for at in 0..trace.len() {
        for cause in CAUSES {
            let (outcome, stopped) = run(Some((at, cause.clone())));
            assert_eq!(outcome, Err(cause));
            assert_eq!(stopped, trace[..=at]);
        }
    }
    for rejected in 0..25 {
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut captured = 0;
        let outcome = visit_package_type_sources::<Error>(
            &package,
            &mut |_, _, _| {
                let at = captured;
                captured += 1;
                if at == rejected {
                    return Err(Error::Captured(at));
                }
                Ok(())
            },
            &mut work,
        );
        assert_eq!(outcome, Err(Error::Captured(rejected)));
        assert_eq!(captured, rejected + 1);
        // No ordinary enumerator footer; the caller still owns it.
        assert_eq!(
            control.events.lock().unwrap().as_slice(),
            &[(CompilePhase::Decode, 0)]
        );
    }
}

#[test]
fn first_actual_root_capture_precedes_pending_completed_callback() {
    let package = package();
    for cause in CAUSES {
        let control = Control {
            stop: Some((3, cause)),
            ..Default::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
        let spelling = "x".repeat(255);
        let copied = novarocks_scalar_types::owned_resources::copy::copy_string::<
            CompileControlError,
        >(&spelling, &mut work)
        .unwrap();
        assert_eq!(copied, spelling);
        assert_eq!(
            control.events.lock().unwrap().as_slice(),
            &[
                (CompilePhase::Encode, 0),
                (CompilePhase::Encode, 0),
                (CompilePhase::Encode, 1)
            ]
        );
        let mut captured = 0;
        let outcome = visit_package_type_sources::<CompileControlError>(
            &package,
            &mut |occurrence, source, _| {
                captured += 1;
                let (id, value) = package.fragment().values().iter().next().unwrap();
                assert_eq!(occurrence.owner, PackageTypeOwner::Value(*id));
                let PackageTypeSource::Value(actual) = source else {
                    panic!("actual root");
                };
                assert!(std::ptr::eq(actual, &value.ty));
                // The parent rejects the captured root before its completed
                // operation could flush the existing 255 actual copy steps.
                Err(CompileControlError::ResourceExhausted)
            },
            &mut work,
        );
        assert_eq!(outcome, Err(CompileControlError::ResourceExhausted));
        assert_eq!(captured, 1);
        assert_eq!(control.events.lock().unwrap().len(), 3);
    }
}
#[test]
fn writer_storage_occurrence_borrows_its_complete_original_target() {
    let original = package();
    let recipe = original.writes().values().next().unwrap();
    let field = recipe.input().fields_iter().next().unwrap();
    let binding = c::ConnectorWriteFieldBinding::try_new_typed(
        field.token(),
        field.field().clone(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
    .unwrap()
    .with_storage_type(novarocks_scalar_types::FunctionValueType::new(
        DataType::Int64,
        false,
    ))
    .unwrap();
    let recipe = c::ConnectorWriteRecipeDraft::try_new(
        recipe.binding().clone(),
        recipe.payload().clone(),
        c::ConnectorWriteInputShape::Data {
            fields: vec![binding],
        },
    )
    .unwrap();
    let package = crate::physical_type_v2::tests::sender::checked_writer_package(recipe);
    let (node, recipe) = package.writes().iter().next().unwrap();
    let binding = recipe.input().fields_iter().next().unwrap();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Encode).unwrap();
    let mut captured = 0;
    visit_package_type_sources::<CompileControlError>(
        &package,
        &mut |occurrence, source, _| {
            if occurrence.channel
                == (PackageTypeChannel::WriterStorage {
                    role: WriterTypeRootRole::Data,
                    ordinal: 0,
                })
            {
                assert_eq!(occurrence.owner, PackageTypeOwner::Recipe(*node));
                let PackageTypeSource::Value(value) = source else {
                    panic!("storage is a complete Value root")
                };
                assert!(std::ptr::eq(value, binding.storage_type().unwrap()));
                assert!(!std::ptr::eq(value, binding.execution_type().unwrap()));
                captured += 1;
            }
            Ok(())
        },
        &mut work,
    )
    .unwrap();
    assert_eq!(captured, 1);
}
