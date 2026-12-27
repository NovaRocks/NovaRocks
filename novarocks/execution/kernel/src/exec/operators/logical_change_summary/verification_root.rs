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

//! Read-only root for one strict source-bound deletion verification input.

use super::*;

pub(crate) struct VerificationSummarySourceOperatorFactory(Mutex<Option<SourceBoundSummaryInput>>);

impl VerificationSummarySourceOperatorFactory {
    pub(crate) fn new(input: SourceBoundSummaryInput) -> Self {
        Self(Mutex::new(Some(input)))
    }
}

impl OperatorFactory for VerificationSummarySourceOperatorFactory {
    fn name(&self) -> &str {
        "DELETE_VERIFICATION_ROOT"
    }

    fn is_source(&self) -> bool {
        true
    }

    fn create(&self, dop: i32, driver: i32) -> Box<dyn Operator> {
        let input = if dop == 1 && driver == 0 {
            self.0.lock().expect("verification source lock").take()
        } else {
            None
        };
        Box::new(Source::new(VerificationSummarySourceOperator {
            input,
            coverage: None,

            factory: None,
        }))
    }
}

struct VerificationSummarySourceOperator {
    input: Option<SourceBoundSummaryInput>,
    coverage: Option<SummaryCoverage>,

    factory: Option<Arc<dyn InputConstructionFactory>>,
}

impl OperatorLifecycle for VerificationSummarySourceOperator {
    fn name(&self) -> &str {
        "DELETE_VERIFICATION_ROOT"
    }

    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.factory = Some(factory);
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        let kind = SummaryKind::DeleteVerification;
        let input = self
            .input
            .as_mut()
            .ok_or_else(|| summary_failure(SummaryFailure::OutputClaimed(kind)))?;

        let factory = self
            .factory
            .as_deref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        input.prepare(factory)?;
        self.coverage = Some(SummaryCoverage::new(input.sources()?)?);
        Ok(())
    }
}

impl SourceKernel for VerificationSummarySourceOperator {
    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        self.input
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?
            .source_drain()
    }

    fn control_observable(&self) -> Option<Arc<Observable>> {
        self.input.as_ref().map(SourceBoundSummaryInput::observable)
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        ctx.checkpoint()?;
        let Some(coverage) = &mut self.coverage else {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        };
        let input = self
            .input
            .as_mut()
            .ok_or(ConstructionFailure::MissingOwner)?;
        match input.poll(ctx)? {
            SummaryRead::Summary(summary) => {
                input.accept_received(summary, coverage, ctx)?;
                Ok(StepResult::new(None, NextStep::Runnable, 0))
            }
            SummaryRead::Pending(wait) => Ok(StepResult::new(None, NextStep::Wait(wait), 0)),
            SummaryRead::End => {
                let output = summary_chunk(
                    coverage.finish()?,
                    input
                        .schema
                        .as_ref()
                        .ok_or(ConstructionFailure::MissingOwner)?,
                    self.factory
                        .as_deref()
                        .ok_or(ConstructionFailure::MissingOwner)?,
                )?;
                self.coverage = None;
                Ok(StepResult::new(Some(output), NextStep::Finished, 0))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::operators::logical_change_summary::tests::{IngressFixture, creator};
    use crate::runtime::runtime_state::RuntimeState;

    #[test]
    fn verification_drain_observes_end_without_claiming_fresh_data_or_skipping_coverage() {
        use crate::exec::pipeline::driver_step::DriverTurn;
        let kind = SummaryKind::DeleteVerification;
        for complete in [true, false] {
            let runtime = IngressFixture::task_state(&RuntimeState::default());
            let ingress = IngressFixture::new_kind(1, &runtime, kind);
            let mut source =
                VerificationSummarySourceOperatorFactory::new(ingress.input()).create(1, 0);
            source.set_construction_factory(creator(&runtime));
            source.prepare().unwrap();
            if complete {
                ingress.send_value(0, 1, Some(SummaryValue::zero(kind)), false);
                assert!(matches!(
                    source.source_drain().unwrap(),
                    Some(SourceDrain::Intake)
                ));
                let accepted = source.drive_for_test(&runtime).unwrap();
                assert!(accepted.output.is_none());
                assert!(matches!(accepted.next, NextStep::Runnable));
            }
            let Some(SourceDrain::Wait { fact, .. }) = source.source_drain().unwrap() else {
                panic!("only the original End can finish verification");
            };
            assert!(!fact.is_ready());
            ingress.send_value(0, if complete { 2 } else { 1 }, None, true);
            assert!(fact.is_ready());
            assert!(matches!(
                source.source_drain().unwrap(),
                Some(SourceDrain::Ready)
            ));
            let control = runtime.error_state();
            let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
            let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
            let mut ctx =
                DriverStep::new(&control, &mut work, &mut conversions).with_source_drain(true);
            let result = source.drive(&mut ctx);
            if complete {
                let result = result.unwrap();
                assert_eq!(result.output.unwrap().len(), 1);
                assert!(matches!(result.next, NextStep::Finished));
                assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("incomplete source coverage")
                );
            }
        }
    }

    #[test]
    fn read_only_root_waits_for_exact_summary_sources_and_their_normal_eof() {
        let kind = SummaryKind::DeleteVerification;
        let runtime = IngressFixture::task_state(&RuntimeState::default());
        let ingress = IngressFixture::new_kind(2, &runtime, kind);
        let mut source =
            VerificationSummarySourceOperatorFactory::new(ingress.input()).create(1, 0);

        source.set_construction_factory(creator(&runtime));
        source.prepare().unwrap();
        for ordinal in 0..2 {
            ingress.send_value(
                ordinal,
                1,
                Some(SummaryValue::DeleteVerification(
                    DeleteVerificationCounts::try_new(2, 1, 1, ordinal as u128 + 1).unwrap(),
                )),
                false,
            );
        }
        for _ in 0..4 {
            assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
        }
        ingress.send_value(0, 2, None, true);
        assert!(source.drive_for_test(&runtime).unwrap().output.is_none());
        ingress.send_value(1, 2, None, true);
        let output = (0..4)
            .find_map(|_| source.drive_for_test(&runtime).unwrap().output)
            .expect("completion of both exact summary sources");
        assert_eq!(
            decode_summary_fields(kind, &output, &output.chunk_schema_ref()).unwrap(),
            SummaryValue::DeleteVerification(
                DeleteVerificationCounts::try_new(4, 2, 2, 3).unwrap()
            ),
        );
    }
}
