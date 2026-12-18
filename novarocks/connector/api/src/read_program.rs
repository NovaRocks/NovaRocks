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

use novarocks_connector_types::{
    ConnectorEnvelopeHeader, ConnectorError, ConnectorErrorKind, ConnectorReadRelationRecipeDraft,
    ConnectorReadRelationRecipeError, FrozenConnectorRead, PureConnectorCompileError,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{error::Error, fmt};

/// The exact installed pure connector definition validates private facts against
/// the entire frozen input. It may canonicalize private bytes only; the public
/// source and scan facts are borrowed and cannot be replaced by this result.
/// Decode, canonicalization and copying loops must observe bounded work through
/// control; interruption returns Control unchanged, never a Connector diagnostic.
pub trait ConnectorReadProgramCompiler: Send + Sync {
    type Error: Error;
    fn compile_private(
        &self,
        frozen: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<Self::Error>>;
}

#[derive(Debug)]
pub enum ConnectorReadProgramCompileError<E: Error> {
    Contract(ConnectorError),
    Connector(E),
    Control(CompileControlError),
}
impl<E: Error> fmt::Display for ConnectorReadProgramCompileError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Contract(e) => fmt::Display::fmt(e, f),
            Self::Connector(e) => fmt::Display::fmt(e, f),
            Self::Control(e) => fmt::Display::fmt(e, f),
        }
    }
}
impl<E: Error + 'static> Error for ConnectorReadProgramCompileError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Contract(error) => Some(error),
            Self::Connector(error) => Some(error),
            Self::Control(error) => Some(error),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorReadProgramRecipe(FrozenConnectorRead);
impl ConnectorReadProgramRecipe {
    /// Seal the complete frozen input after connector validation.
    pub fn try_compile_with_connector<C: ConnectorReadProgramCompiler + ?Sized>(
        frozen: &FrozenConnectorRead,
        compiler: &C,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ConnectorReadProgramCompileError<C::Error>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)
            .map_err(ConnectorReadProgramCompileError::Control)?;
        let result = (|| {
            work.flush()
                .map_err(ConnectorReadProgramCompileError::Control)?;
            let canonical = compiler.compile_private(frozen, work.control()).map_err(
                |failure| match failure {
                    PureConnectorCompileError::Connector(error) => {
                        ConnectorReadProgramCompileError::Connector(error)
                    }
                    PureConnectorCompileError::Control(error) => {
                        ConnectorReadProgramCompileError::Control(error)
                    }
                },
            )?;
            Self::validate_canonical_header_shape(frozen.scan().recipe(), &canonical).map_err(
                |error| {
                    ConnectorReadProgramCompileError::Contract(ConnectorError::from_domain(
                        ConnectorErrorKind::InvalidRequest,
                        error,
                    ))
                },
            )?;
            work.step()
                .map_err(ConnectorReadProgramCompileError::Control)?;
            for (original, canonical) in frozen
                .scan()
                .recipe()
                .columns()
                .iter()
                .zip(canonical.columns())
            {
                let same_header = original.header() == canonical.header();
                work.step()
                    .map_err(ConnectorReadProgramCompileError::Control)?;
                if !same_header {
                    return Err(ConnectorReadProgramCompileError::Contract(invalid(
                        "canonical read column header differs from its frozen ordinal",
                    )));
                }
            }
            let canonical = frozen
                .with_canonical_private_recipe(canonical)
                .map_err(ConnectorReadProgramCompileError::Contract)?;
            work.step()
                .map_err(ConnectorReadProgramCompileError::Control)?;
            Ok(Self(canonical))
        })();
        work.finish_result(result, ConnectorReadProgramCompileError::Control)
    }

    fn validate_canonical_header_shape(
        draft: &ConnectorReadRelationRecipeDraft,
        canonical: &ConnectorReadRelationRecipeDraft,
    ) -> Result<(), ConnectorReadRelationRecipeError> {
        if canonical.binding() != draft.binding() {
            return Err(ConnectorReadRelationRecipeError::BindingMismatch);
        }
        if canonical.relation().kind() != draft.relation().kind()
            || canonical.columns().len() != draft.columns().len()
            || canonical.relation().table().header() != draft.relation().table().header()
            || canonical.relation().view().header() != draft.relation().view().header()
        {
            return Err(ConnectorReadRelationRecipeError::PublicFactsMismatch);
        }
        Ok(())
    }

    pub fn relation_header(&self) -> &ConnectorEnvelopeHeader {
        self.0.scan().recipe().relation().table().header()
    }

    pub const fn frozen(&self) -> &FrozenConnectorRead {
        &self.0
    }
}
fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::Bytes;
    use novarocks_connector_types::*;
    use novarocks_scalar_types::ValueLogicalType;
    use std::sync::Arc;
    struct Control(bool);
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            if self.0 {
                Err(CompileControlError::Cancelled)
            } else {
                Ok(())
            }
        }
    }
    fn scan() -> FrozenConnectorScan {
        let connector = ConnectorName::parse("fixture").unwrap();
        let selected_catalog_name = CatalogName::parse("fixture").unwrap();
        let catalog = CatalogHandle::new(
            selected_catalog_name.clone(),
            CatalogVersion::from_bytes([1; 32]),
        );
        let binding = ConnectorReadBinding::new(
            CatalogConnectorBinding {
                connector_name: connector.clone(),
                catalog_name: selected_catalog_name,
            },
            catalog.clone(),
        );
        let payload = |category| {
            ConnectorEncodedPayload::new(
                ConnectorEnvelopeHeader::new(connector.clone(), catalog.clone(), category),
                Bytes::from_static(b"private"),
            )
        };
        let recipe = ConnectorReadRelationRecipeDraft::try_new(
            binding,
            ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                payload(ConnectorCodecCategory::ReadTable),
                payload(ConnectorCodecCategory::ReadView),
            ),
            vec![payload(ConnectorCodecCategory::ReadColumn)],
        )
        .unwrap();
        FrozenConnectorScan::try_new(
            recipe,
            vec![StaticScanAssignment::new(
                Arc::from("v"),
                ConnectorValueType::BigInt,
            )],
            TupleDomain::all(),
            TupleDomain::all(),
            None,
            vec![],
        )
        .unwrap()
    }
    struct Compiler(bool);
    impl ConnectorReadProgramCompiler for Compiler {
        type Error = ConnectorError;
        fn compile_private(
            &self,
            frozen: &FrozenConnectorRead,
            _: &dyn PureCompileControl,
        ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<ConnectorError>>
        {
            if frozen.public_facts().source().input_version().as_bytes() != [9]
                || frozen.public_facts().source().selection_digest() != [7; 32]
            {
                return Err(PureConnectorCompileError::Connector(invalid(
                    "fixture private source identity differs from public facts",
                )));
            }
            let draft = frozen.scan().recipe();
            let canonical = |payload: &ConnectorEncodedPayload| {
                ConnectorEncodedPayload::new(
                    payload.header().clone(),
                    Bytes::from_static(b"canonical"),
                )
            };
            ConnectorReadRelationRecipeDraft::try_new(
                draft.binding().clone(),
                ConnectorReadRelationPayload::new(
                    if self.0 {
                        ConnectorReadRelationKind::TableFunction
                    } else {
                        draft.relation().kind()
                    },
                    canonical(draft.relation().table()),
                    canonical(draft.relation().view()),
                ),
                draft.columns().iter().map(canonical).collect(),
            )
            .map_err(|error| PureConnectorCompileError::Connector(invalid(error.to_string())))
        }
    }
    fn frozen_with_columns(
        count: usize,
        ty: arrow_schema::DataType,
        logical: ValueLogicalType,
        assignment: ConnectorValueType,
    ) -> FrozenConnectorRead {
        let original = scan();
        let draft = original.recipe();
        let draft = ConnectorReadRelationRecipeDraft::try_new(
            draft.binding().clone(),
            draft.relation().clone(),
            vec![draft.columns()[0].clone(); count],
        )
        .unwrap();
        let scan = FrozenConnectorScan::try_new(
            draft,
            (0..count)
                .map(|i| StaticScanAssignment::new(Arc::from(format!("v{i}")), assignment))
                .collect(),
            TupleDomain::all(),
            TupleDomain::all(),
            None,
            vec![],
        )
        .unwrap();
        let public = ConnectorReadPublicFacts::try_new(
            novarocks_connector_types::testkit::public()
                .source()
                .clone(),
            None,
            arrow_schema::Schema::new(
                (0..count)
                    .map(|i| arrow_schema::Field::new(format!("v{i}"), ty.clone(), true))
                    .collect::<Vec<_>>(),
            ),
            vec![logical; count],
        )
        .unwrap();
        FrozenConnectorRead::try_new(scan, public).unwrap()
    }
    #[test]
    fn wrapper_accounts_header_work_and_cancels_before_sealing() {
        struct Budget(std::sync::Mutex<Vec<u32>>);
        impl PureCompileControl for Budget {
            fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
                self.0.lock().unwrap().push(work);
                if work > 0 {
                    Err(CompileControlError::Cancelled)
                } else {
                    Ok(())
                }
            }
        }
        let frozen = frozen_with_columns(
            300,
            arrow_schema::DataType::Int64,
            ValueLogicalType::Physical,
            ConnectorValueType::BigInt,
        );
        let budget = Budget(std::sync::Mutex::default());
        assert!(matches!(
            ConnectorReadProgramRecipe::try_compile_with_connector(
                &frozen,
                &Compiler(false),
                &budget
            ),
            Err(ConnectorReadProgramCompileError::Control(
                CompileControlError::Cancelled
            ))
        ));
        assert_eq!(
            budget.0.lock().unwrap().iter().sum::<u32>(),
            novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK
        );
    }
    #[test]
    fn canonical_private_expansion_preserves_large_column() {
        struct Expanding;
        impl ConnectorReadProgramCompiler for Expanding {
            type Error = ConnectorError;
            fn compile_private(
                &self,
                frozen: &FrozenConnectorRead,
                _: &dyn PureCompileControl,
            ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<Self::Error>>
            {
                let original = frozen.scan().recipe();
                ConnectorReadRelationRecipeDraft::try_new(
                    original.binding().clone(),
                    original.relation().clone(),
                    vec![ConnectorEncodedPayload::new(
                        original.columns()[0].header().clone(),
                        Bytes::from(vec![0; 17 * 1024 * 1024]),
                    )],
                )
                .map_err(|e| PureConnectorCompileError::Connector(invalid(e.to_string())))
            }
        }
        let frozen =
            FrozenConnectorRead::try_new(scan(), novarocks_connector_types::testkit::public())
                .unwrap();
        let compiled = ConnectorReadProgramRecipe::try_compile_with_connector(
            &frozen,
            &Expanding,
            &Control(false),
        )
        .unwrap();
        assert_eq!(
            compiled.frozen().scan().recipe().columns()[0]
                .payload()
                .len(),
            17 * 1024 * 1024
        );
    }
    #[test]
    fn explicit_uuid_requires_uuid_assignment_in_both_directions() {
        let valid = frozen_with_columns(
            1,
            arrow_schema::DataType::FixedSizeBinary(16),
            ValueLogicalType::Uuid,
            ConnectorValueType::Uuid,
        );
        let physical = frozen_with_columns(
            1,
            arrow_schema::DataType::FixedSizeBinary(16),
            ValueLogicalType::Physical,
            ConnectorValueType::Fixed { length: 16 },
        );
        assert!(
            FrozenConnectorRead::try_new(valid.scan().clone(), physical.public_facts().clone())
                .is_err()
        );
        assert!(
            FrozenConnectorRead::try_new(physical.scan().clone(), valid.public_facts().clone())
                .is_err()
        );
    }

    #[test]
    fn complete_connector_compile_preserves_public_facts_and_refuses_header_drift() {
        let frozen =
            FrozenConnectorRead::try_new(scan(), novarocks_connector_types::testkit::public())
                .unwrap();
        let recipe = ConnectorReadProgramRecipe::try_compile_with_connector(
            &frozen,
            &Compiler(false),
            &Control(false),
        )
        .unwrap();
        assert_eq!(recipe.frozen().public_facts(), frozen.public_facts());
        assert!(std::ptr::eq(
            recipe.frozen().scan().enforced_predicate(),
            frozen.scan().enforced_predicate()
        ));
        assert!(std::ptr::eq(
            recipe.frozen().public_facts().schema(),
            frozen.public_facts().schema()
        ));
        assert_eq!(
            recipe.frozen().scan().recipe().columns()[0]
                .payload()
                .as_ref(),
            b"canonical"
        );
        assert!(matches!(
            ConnectorReadProgramRecipe::try_compile_with_connector(
                &frozen,
                &Compiler(true),
                &Control(false)
            ),
            Err(ConnectorReadProgramCompileError::Contract(_))
        ));
        assert!(matches!(
            ConnectorReadProgramRecipe::try_compile_with_connector(
                &frozen,
                &Compiler(false),
                &Control(true)
            ),
            Err(ConnectorReadProgramCompileError::Control(
                CompileControlError::Cancelled
            ))
        ));
    }
    #[test]
    fn ordinary_connector_and_contract_failures_keep_their_first_error_and_actual_control_prefix() {
        struct Refusing;
        impl ConnectorReadProgramCompiler for Refusing {
            type Error = ConnectorError;
            fn compile_private(
                &self,
                _: &FrozenConnectorRead,
                _: &dyn PureCompileControl,
            ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<Self::Error>>
            {
                Err(PureConnectorCompileError::Connector(invalid(
                    "connector refusal",
                )))
            }
        }
        struct Tail {
            trace: std::sync::Mutex<Vec<u32>>,
            refusal: Option<(usize, CompileControlError)>,
        }
        impl PureCompileControl for Tail {
            fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
                let mut trace = self.trace.lock().unwrap();
                trace.push(units);
                match &self.refusal {
                    Some((at, cause)) if trace.len() == *at => Err(cause.clone()),
                    _ => Ok(()),
                }
            }
        }
        let frozen =
            FrozenConnectorRead::try_new(scan(), novarocks_connector_types::testkit::public())
                .unwrap();
        for connector in [true, false] {
            let run = |control: &Tail| {
                if connector {
                    ConnectorReadProgramRecipe::try_compile_with_connector(
                        &frozen, &Refusing, control,
                    )
                } else {
                    ConnectorReadProgramRecipe::try_compile_with_connector(
                        &frozen,
                        &Compiler(true),
                        control,
                    )
                }
            };
            let baseline = Tail {
                trace: Default::default(),
                refusal: None,
            };
            let expected = run(&baseline).unwrap_err();
            let original = match &expected {
                ConnectorReadProgramCompileError::Connector(cause) if connector => cause,
                ConnectorReadProgramCompileError::Contract(cause) if !connector => cause,
                other => panic!("original refusal changed: {other:?}"),
            };
            let trace = baseline.trace.lock().unwrap().clone();
            assert_eq!(trace, [0, 0]);
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                for at in 1..=trace.len() {
                    let control = Tail {
                        trace: Default::default(),
                        refusal: Some((at, cause.clone())),
                    };
                    assert!(
                        matches!(run(&control), Err(ConnectorReadProgramCompileError::Control(actual)) if actual == cause)
                    );
                    assert_eq!(*control.trace.lock().unwrap(), trace[..at]);
                }
                let control = Tail {
                    trace: Default::default(),
                    refusal: Some((trace.len() + 1, cause)),
                };
                let actual = run(&control).unwrap_err();
                let returned = match &actual {
                    ConnectorReadProgramCompileError::Connector(cause) if connector => cause,
                    ConnectorReadProgramCompileError::Contract(cause) if !connector => cause,
                    other => panic!("late control replaced original refusal: {other:?}"),
                };
                use novarocks_failure_types::FailureProjection;
                assert_eq!(returned.failure_fact(), original.failure_fact());
                assert_eq!(returned.kind(), original.kind());
                assert_eq!(returned.message(), original.message());
                if !connector {
                    let shared = returned
                        .source()
                        .unwrap()
                        .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
                        .unwrap();
                    assert_eq!(
                        shared.downcast_ref::<novarocks_connector_types::ConnectorReadRelationRecipeError>(),
                        Some(&novarocks_connector_types::ConnectorReadRelationRecipeError::PublicFactsMismatch)
                    );
                }
                assert_eq!(*control.trace.lock().unwrap(), trace);
            }
        }
    }

    #[test]
    fn primary_connector_control_returns_without_another_callback_and_preserves_source() {
        struct Interrupted;
        impl ConnectorReadProgramCompiler for Interrupted {
            type Error = ConnectorError;
            fn compile_private(
                &self,
                _: &FrozenConnectorRead,
                _: &dyn PureCompileControl,
            ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<Self::Error>>
            {
                Err(PureConnectorCompileError::Control(
                    CompileControlError::Cancelled,
                ))
            }
        }
        struct Count(std::sync::Mutex<usize>);
        impl PureCompileControl for Count {
            fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
                *self.0.lock().unwrap() += 1;
                Ok(())
            }
        }
        let frozen =
            FrozenConnectorRead::try_new(scan(), novarocks_connector_types::testkit::public())
                .unwrap();
        let count = Count(std::sync::Mutex::new(0));
        let error =
            ConnectorReadProgramRecipe::try_compile_with_connector(&frozen, &Interrupted, &count)
                .unwrap_err();
        assert!(matches!(
            &error,
            ConnectorReadProgramCompileError::Control(CompileControlError::Cancelled)
        ));
        assert_eq!(*count.0.lock().unwrap(), 2);
        assert!(error.source().unwrap().is::<CompileControlError>());
        let connector: ConnectorReadProgramCompileError<ConnectorError> =
            ConnectorReadProgramCompileError::Connector(invalid("source"));
        assert!(connector.source().unwrap().is::<ConnectorError>());
    }
}
