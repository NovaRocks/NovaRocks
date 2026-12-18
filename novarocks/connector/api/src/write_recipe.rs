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
    ConnectorError, ConnectorErrorKind, ConnectorWriteRecipeDraft, PureConnectorCompileError,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{error::Error, fmt};

/// The caller selects the exact installed pure definition. This interface
/// cannot recover or return an execution handle or acquire I/O capabilities.
/// Private decode, canonicalization and copying must observe bounded work;
/// interruption returns Control unchanged, never a Connector diagnostic.
pub trait ConnectorWriteRecipeCompiler: Send + Sync {
    type Error: Error;
    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<Self::Error>>;
}

#[derive(Debug)]
pub enum ConnectorWriteRecipeCompileError<E: Error> {
    Contract(ConnectorError),
    Connector(E),
    Control(CompileControlError),
}

impl<E: Error> fmt::Display for ConnectorWriteRecipeCompileError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Contract(error) => fmt::Display::fmt(error, f),
            Self::Connector(error) => fmt::Display::fmt(error, f),
            Self::Control(error) => fmt::Display::fmt(error, f),
        }
    }
}
impl<E: Error + 'static> Error for ConnectorWriteRecipeCompileError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Contract(error) => Some(error),
            Self::Connector(error) => Some(error),
            Self::Control(error) => Some(error),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorWriteRecipe(ConnectorWriteRecipeDraft);

impl ConnectorWriteRecipe {
    pub fn try_compile_with_connector<C: ConnectorWriteRecipeCompiler + ?Sized>(
        draft: &ConnectorWriteRecipeDraft,
        compiler: &C,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ConnectorWriteRecipeCompileError<C::Error>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)
            .map_err(ConnectorWriteRecipeCompileError::Control)?;
        let result = (|| {
            work.flush()
                .map_err(ConnectorWriteRecipeCompileError::Control)?;
            let canonical = compiler
                .compile_private(draft, work.control())
                .map_err(|failure| match failure {
                    PureConnectorCompileError::Connector(error) => {
                        ConnectorWriteRecipeCompileError::Connector(error)
                    }
                    PureConnectorCompileError::Control(error) => {
                        ConnectorWriteRecipeCompileError::Control(error)
                    }
                })?;
            let same_envelope = canonical.binding() == draft.binding()
                && canonical.payload().header() == draft.payload().header();
            work.step()
                .map_err(ConnectorWriteRecipeCompileError::Control)?;
            if !same_envelope {
                return Err(ConnectorWriteRecipeCompileError::Contract(invalid(
                    "writer recipe public facts changed during connector canonicalization",
                )));
            }
            let same_backing = std::ptr::eq(canonical.input(), draft.input());
            work.step()
                .map_err(ConnectorWriteRecipeCompileError::Control)?;
            // Both drafts own checked immutable input snapshots. Sharing this
            // exact backing proves identity without copying or rescanning all
            // field trees. A new connector-authored snapshot still faces the
            // complete role/token/field comparison.
            let same_input = same_backing
                || canonical
                    .input()
                    .same_layout_observed::<CompileControlError>(draft.input(), || work.step())
                    .map_err(ConnectorWriteRecipeCompileError::Control)?;
            if !same_input {
                return Err(ConnectorWriteRecipeCompileError::Contract(invalid(
                    "writer recipe public facts changed during connector canonicalization",
                )));
            }
            Ok(Self(canonical))
        })();
        work.finish_result(result, ConnectorWriteRecipeCompileError::Control)
    }
    pub const fn draft(&self) -> &ConnectorWriteRecipeDraft {
        &self.0
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}
#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use novarocks_connector_types::*;
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogVersion,
        ConnectorEnvelopeHeader, ConnectorName, ConnectorWriteFieldBinding,
        ConnectorWriteFieldToken,
    };

    fn draft(input: ConnectorWriteInputShape) -> ConnectorWriteRecipeDraft {
        let selected_catalog_name = CatalogName::try_from_canonical("lake").unwrap();
        let catalog = CatalogHandle::new(
            selected_catalog_name.clone(),
            CatalogVersion::from_bytes([7; 32]),
        );
        let connector = ConnectorName::parse("iceberg").unwrap();
        let binding = ConnectorWriteBinding::new(
            CatalogConnectorBinding {
                connector_name: connector.clone(),
                catalog_name: selected_catalog_name,
            },
            catalog.clone(),
        );
        let payload = ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(connector, catalog, ConnectorCodecCategory::WriteHandle),
            bytes::Bytes::from_static(b"private writer"),
        );
        ConnectorWriteRecipeDraft::try_new(binding, payload, input).unwrap()
    }
    fn field(index: u8) -> ConnectorWriteFieldBinding {
        ConnectorWriteFieldBinding::new(
            ConnectorWriteFieldToken::from_bytes([index; 32]),
            Field::new(format!("v{index}"), DataType::Int64, false),
        )
    }
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    struct Compiler(u8);
    impl ConnectorWriteRecipeCompiler for Compiler {
        type Error = ConnectorError;
        fn compile_private(
            &self,
            draft: &ConnectorWriteRecipeDraft,
            _: &dyn PureCompileControl,
        ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<Self::Error>> {
            let mut input = draft.input().clone();
            let mut binding = draft.binding().clone();
            let mut payload = draft.payload().clone();
            if let ConnectorWriteInputShape::Data { fields } = &mut input {
                match self.0 {
                    1 => fields.reverse(),
                    2 => fields[0] = field(9),
                    3 => {
                        fields[0] = ConnectorWriteFieldBinding::new(
                            fields[0].token(),
                            fields[0]
                                .field()
                                .clone()
                                .with_metadata(std::collections::HashMap::<String, String>::from(
                                    [("logical_type".into(), "json".into())],
                                )),
                        )
                    }
                    4 => {
                        binding = ConnectorWriteBinding::new(
                            binding.descriptor().clone(),
                            CatalogHandle::new(
                                binding.catalog_handle().catalog_name().clone(),
                                CatalogVersion::from_bytes([8; 32]),
                            ),
                        )
                    }
                    5 => {
                        input = ConnectorWriteInputShape::EqualityDelete {
                            equality_fields: fields.clone(),
                        }
                    }
                    6 => {
                        fields[0] = fields[0]
                            .clone()
                            .with_storage_type(novarocks_scalar_types::FunctionValueType::new(
                                DataType::FixedSizeBinary(8),
                                false,
                            ))
                            .unwrap();
                    }
                    _ => {}
                }
            }
            if self.0 == 4 {
                payload = ConnectorEncodedPayload::new(
                    ConnectorEnvelopeHeader::new(
                        binding.descriptor().connector_name.clone(),
                        binding.catalog_handle().clone(),
                        ConnectorCodecCategory::WriteHandle,
                    ),
                    payload.payload().clone(),
                );
            } else {
                payload = ConnectorEncodedPayload::new(
                    payload.header().clone(),
                    bytes::Bytes::from_static(b"canonical writer"),
                );
            }
            ConnectorWriteRecipeDraft::try_new(binding, payload, input)
                .map_err(PureConnectorCompileError::Connector)
        }
    }
    #[test]
    fn pure_writer_canonicalization_preserves_all_public_identities() {
        let draft = draft(ConnectorWriteInputShape::Data {
            fields: vec![field(1), field(2)],
        });
        let recipe =
            ConnectorWriteRecipe::try_compile_with_connector(&draft, &Compiler(0), &Control)
                .unwrap();
        assert_eq!(recipe.draft().input(), draft.input());
        assert_eq!(
            recipe.draft().payload().payload().as_ref(),
            b"canonical writer"
        );
        for mutation in 1..=5 {
            assert!(
                matches!(
                    ConnectorWriteRecipe::try_compile_with_connector(
                        &draft,
                        &Compiler(mutation),
                        &Control
                    ),
                    Err(ConnectorWriteRecipeCompileError::Contract(_))
                ),
                "mutation {mutation}"
            );
        }
    }
    #[test]
    fn pure_writer_seal_rejects_changed_storage_with_identical_input_bytes() {
        let value = novarocks_scalar_types::FunctionValueType::new(DataType::Binary, false);
        let field = ConnectorWriteFieldBinding::try_new_typed(
            ConnectorWriteFieldToken::from_bytes([7; 32]),
            Field::new("fixed", DataType::Binary, false),
            value,
        )
        .unwrap()
        .with_storage_type(novarocks_scalar_types::FunctionValueType::new(
            DataType::FixedSizeBinary(4),
            false,
        ))
        .unwrap();
        let draft = draft(ConnectorWriteInputShape::Data {
            fields: vec![field],
        });
        assert!(
            ConnectorWriteRecipe::try_compile_with_connector(&draft, &Compiler(0), &Control)
                .is_ok()
        );
        assert!(matches!(
            ConnectorWriteRecipe::try_compile_with_connector(&draft, &Compiler(6), &Control),
            Err(ConnectorWriteRecipeCompileError::Contract(_)),
        ));
    }

    #[test]
    fn writer_shape_roles_survive_pure_compilation() {
        for input in [
            ConnectorWriteInputShape::Data {
                fields: vec![field(1)],
            },
            ConnectorWriteInputShape::RowLineage {
                data_fields: vec![field(1)],
                row_identity_fields: vec![field(2)],
            },
            ConnectorWriteInputShape::PositionDelete {
                identity_fields: vec![field(1)],
                partition_source_fields: vec![field(2)],
            },
            ConnectorWriteInputShape::DeletionVector {
                identity_fields: vec![field(1)],
                partition_source_fields: vec![field(2)],
            },
            ConnectorWriteInputShape::EqualityDelete {
                equality_fields: vec![field(1)],
            },
        ] {
            let draft = draft(input.clone());
            assert_eq!(
                ConnectorWriteRecipe::try_compile_with_connector(&draft, &Compiler(0), &Control)
                    .unwrap()
                    .draft()
                    .input(),
                &input
            );
        }
    }
    #[test]
    fn writer_recipe_refuses_duplicate_identities_and_accounts_wide_metadata() {
        let valid = draft(ConnectorWriteInputShape::Data {
            fields: vec![field(1)],
        });
        let create = |fields| {
            ConnectorWriteRecipeDraft::try_new(
                valid.binding().clone(),
                valid.payload().clone(),
                ConnectorWriteInputShape::Data { fields },
            )
        };
        assert!(create(vec![field(1), field(1)]).is_err());
        let value_bytes = 16 * 1024 * 1024 + 1;
        let wide = create(vec![ConnectorWriteFieldBinding::new(
            field(1).token(),
            Field::new("v", DataType::Int64, false).with_metadata(std::collections::HashMap::<
                String,
                String,
            >::from([(
                "k".into(),
                "x".repeat(value_bytes),
            )])),
        )])
        .unwrap();
        assert!(wide.charged_bytes() > value_bytes);
    }
    #[test]
    fn dictionary_field_ids_and_ordering_are_exact_public_facts() {
        #[allow(deprecated)]
        let field = |id| {
            Field::new_dict(
                "v",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                false,
                id,
                false,
            )
        };
        let first = ConnectorWriteFieldBinding::new(
            ConnectorWriteFieldToken::from_bytes([1; 32]),
            field(1),
        );
        let second = ConnectorWriteFieldBinding::new(first.token(), field(2));
        assert_ne!(first, second);
    }

    #[test]
    fn recipe_owns_bounded_field_and_metadata_backing() {
        let mut metadata = std::collections::HashMap::with_capacity(10_000);
        let mut value = String::with_capacity(10_000);
        value.push_str("value");
        metadata.insert("key".into(), value);
        let mut fields = Vec::with_capacity(10_000);
        fields.push(ConnectorWriteFieldBinding::new(
            field(1).token(),
            Field::new("v", DataType::Int64, false).with_metadata(metadata),
        ));
        let draft = draft(ConnectorWriteInputShape::Data { fields });
        let ConnectorWriteInputShape::Data { fields } = draft.input() else {
            unreachable!()
        };
        assert_eq!(fields.capacity(), fields.len());
        assert_eq!(fields[0].field().metadata().len(), 1);
        assert_eq!(
            fields[0].field().metadata()["key"].capacity(),
            "value".len()
        );
        assert_eq!(fields[0].field().metadata()["key"], "value");
    }

    #[test]
    fn writer_draft_clones_share_the_exact_owned_input_without_reauthoring_fields() {
        let original = draft(ConnectorWriteInputShape::RowLineage {
            data_fields: vec![field(1)],
            row_identity_fields: vec![field(2)],
        });
        let copied = original.clone();
        assert!(std::ptr::eq(original.input(), copied.input()));
        assert_eq!(original.charged_bytes(), copied.charged_bytes());
        struct ValidatedCopy;
        impl ConnectorWriteRecipeCompiler for ValidatedCopy {
            type Error = ConnectorError;
            fn compile_private(
                &self,
                draft: &ConnectorWriteRecipeDraft,
                _: &dyn PureCompileControl,
            ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<Self::Error>>
            {
                Ok(draft.clone())
            }
        }
        // This fixture tests the neutral seal's immutable ownership only;
        // it does not certify any connector-private bytes as meaningful.
        let sealed =
            ConnectorWriteRecipe::try_compile_with_connector(&original, &ValidatedCopy, &Control)
                .unwrap();
        assert!(std::ptr::eq(original.input(), sealed.draft().input()));
        drop(original);
        assert_eq!(sealed.draft().input(), copied.input());
    }

    #[test]
    fn writer_seal_preserves_original_error_control_prefix_and_success_tail() {
        use std::sync::Mutex;
        struct Trace {
            units: Mutex<Vec<u32>>,
            refusal: Option<(usize, CompileControlError)>,
        }
        impl PureCompileControl for Trace {
            fn checkpoint(
                &self,
                phase: CompilePhase,
                units: u32,
            ) -> Result<(), CompileControlError> {
                assert_eq!(phase, CompilePhase::ConnectorValidation);
                let mut trace = self.units.lock().unwrap();
                trace.push(units);
                match &self.refusal {
                    Some((at, cause)) if *at == trace.len() => Err(cause.clone()),
                    _ => Ok(()),
                }
            }
        }
        struct Refusal(Option<CompileControlError>);
        impl ConnectorWriteRecipeCompiler for Refusal {
            type Error = ConnectorError;
            fn compile_private(
                &self,
                _: &ConnectorWriteRecipeDraft,
                _: &dyn PureCompileControl,
            ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<Self::Error>>
            {
                match &self.0 {
                    Some(cause) => Err(PureConnectorCompileError::Control(cause.clone())),
                    None => Err(PureConnectorCompileError::Connector(invalid(
                        "private refusal",
                    ))),
                }
            }
        }
        let original = draft(ConnectorWriteInputShape::Data {
            fields: vec![field(1)],
        });
        let success = Trace {
            units: Mutex::default(),
            refusal: None,
        };
        ConnectorWriteRecipe::try_compile_with_connector(&original, &Compiler(0), &success)
            .unwrap();
        let successful_trace = success.units.lock().unwrap().clone();
        assert!(*successful_trace.last().unwrap() > 0);
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let late = Trace {
                units: Mutex::default(),
                refusal: Some((3, cause.clone())),
            };
            let error =
                ConnectorWriteRecipe::try_compile_with_connector(&original, &Refusal(None), &late)
                    .unwrap_err();
            let ConnectorWriteRecipeCompileError::Connector(source) = &error else {
                panic!("late callback replaced connector refusal");
            };
            assert_eq!(source, &invalid("private refusal"));
            assert_eq!(
                error.source().unwrap().downcast_ref::<ConnectorError>(),
                Some(source)
            );
            assert_eq!(*late.units.lock().unwrap(), [0, 0]);
            for at in 1..=2 {
                let early = Trace {
                    units: Mutex::default(),
                    refusal: Some((at, cause.clone())),
                };
                assert!(
                    matches!(ConnectorWriteRecipe::try_compile_with_connector(&original, &Refusal(None), &early), Err(ConnectorWriteRecipeCompileError::Control(actual)) if actual == cause)
                );
                assert_eq!(*early.units.lock().unwrap(), vec![0; at]);
            }
            let primary = Trace {
                units: Mutex::default(),
                refusal: Some((3, cause.clone())),
            };
            let error = ConnectorWriteRecipe::try_compile_with_connector(
                &original,
                &Refusal(Some(cause.clone())),
                &primary,
            )
            .unwrap_err();
            assert!(
                matches!(&error, ConnectorWriteRecipeCompileError::Control(actual) if actual == &cause)
            );
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&cause)
            );
            assert_eq!(*primary.units.lock().unwrap(), [0, 0]);
            let tail = Trace {
                units: Mutex::default(),
                refusal: Some((successful_trace.len(), cause.clone())),
            };
            assert!(
                matches!(ConnectorWriteRecipe::try_compile_with_connector(&original, &Compiler(0), &tail), Err(ConnectorWriteRecipeCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*tail.units.lock().unwrap(), successful_trace);
        }
    }
}
