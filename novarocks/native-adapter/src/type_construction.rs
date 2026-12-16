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

//! Type construction uses the original stop view and the active Task or
//! Participation allocation scope. Tests can observe logical layout lifetimes.
use novarocks_connector_api::connector::ConnectorStopView;
#[cfg(any(test, novarocks_dev_controls))]
use novarocks_execution::runtime::layout_probe::LayoutProbe;
#[cfg(test)]
use novarocks_plan_codec::host_projection_v2::AdmissionRefusal;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueTypeStorageLifetime,
    owned_resources::layout::LayoutResourceError,
};
#[cfg(any(test, novarocks_dev_controls))]
use novarocks_scalar_types::{ValueTypeStorageHold, owned_resources::layout::arc_layout};
#[cfg(any(test, novarocks_dev_controls))]
use std::sync::{Arc, Mutex};
use std::{alloc::Layout, fmt};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypeConstructionError {
    Control(CompileControlError),
    #[cfg(any(test, novarocks_dev_controls))]
    Capacity(novarocks_execution::runtime::layout_probe::LayoutRefusal),
    #[cfg(any(test, novarocks_dev_controls))]
    Counter(TypeCounterFailure),
    Allocation(novarocks_execution_types::failure::SharedFailureCause),
    Resource(LayoutResourceError),
    Preparation(Box<crate::worker_task_execution::TypeMaterializationRefusal>),
}
impl From<LayoutResourceError> for TypeConstructionError {
    fn from(error: LayoutResourceError) -> Self {
        Self::Resource(error)
    }
}
impl From<CompileControlError> for TypeConstructionError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for TypeConstructionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Capacity(error) => write!(f, "type construction capacity: {error}"),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Counter(error) => error.fmt(f),
            Self::Allocation(error) => error.fmt(f),
            Self::Resource(error) => write!(f, "type construction layout: {error:?}"),
            Self::Preparation(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for TypeConstructionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Preparation(cause) => Some(cause.as_ref()),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Capacity(source) => Some(source),
            Self::Control(source) => Some(source),
            Self::Resource(source) => Some(source),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Counter(source) => Some(source),
            Self::Allocation(source) => Some(source),
        }
    }
}

impl novarocks_execution_types::failure::FailureProjection for TypeConstructionError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        match self {
            Self::Control(cause) => cause.failure_fact(),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Capacity(cause) => cause.failure_fact(),
            #[cfg(any(test, novarocks_dev_controls))]
            Self::Counter(cause) => cause.failure_fact(),
            Self::Allocation(cause) => cause.failure_fact(),
            Self::Resource(cause) => cause.failure_fact(),
            Self::Preparation(cause) => cause.failure_fact(),
        }
    }
}

#[cfg(any(test, novarocks_dev_controls))]
/// Attribution counter width is opaque accounting, not an Arrow format or
/// permission to split a value. The original SDK conversion remains available.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypeCounterFailure {
    Width {
        requested: usize,
        source: std::num::TryFromIntError,
    },
    Total {
        committed: i64,
        requested: i64,
    },
}
#[cfg(any(test, novarocks_dev_controls))]
impl std::fmt::Display for TypeCounterFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Width { requested, .. } => write!(
                f,
                "type construction request exceeds its signed attribution counter: {requested}"
            ),
            Self::Total {
                committed,
                requested,
            } => write!(
                f,
                "type construction retained counter overflowed: {committed} + {requested}"
            ),
        }
    }
}
#[cfg(any(test, novarocks_dev_controls))]
impl std::error::Error for TypeCounterFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Width { source, .. } => Some(source),
            Self::Total { .. } => None,
        }
    }
}
#[cfg(any(test, novarocks_dev_controls))]
impl novarocks_execution_types::failure::FailureProjection for TypeCounterFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        match self {
            Self::Width { requested, .. } => novarocks_execution::runtime::task::execution_failure::MemoryAccountingFailure::BytesOutOfRange { requested: *requested }.failure_fact(),
            Self::Total { committed, requested } => FailureFact::new(FailureClass::Resource, FailureReason::new(domain::RPC, std::num::NonZeroU16::new(4).unwrap()))
                .with_resource(ResourceFacts {
                    dimension: ResourceDimension::Bytes, request_scope: Some(ResourceScope::Request), constraint_scope: None,
                    requested: u64::try_from(*requested).ok(), required_growth: None, limit: Some(i64::MAX as u64), live: None,
                    committed: u64::try_from(*committed).ok(),
                }),
        }
    }
}

#[cfg(any(test, novarocks_dev_controls))]
struct TypeReservation {
    tracker: Arc<LayoutProbe>,
    requested: Mutex<i64>,
}
#[cfg(any(test, novarocks_dev_controls))]
fn reservation_lifetime(reservation: &Option<Arc<TypeReservation>>) -> ValueTypeStorageLifetime {
    match reservation {
        Some(reservation) => ValueTypeStorageLifetime::held(reservation.clone()),
        None => ValueTypeStorageLifetime::pure(),
    }
}
#[cfg(any(test, novarocks_dev_controls))]
impl ValueTypeStorageHold for TypeReservation {}
#[cfg(any(test, novarocks_dev_controls))]
impl Drop for TypeReservation {
    fn drop(&mut self) {
        self.tracker.release(
            *self
                .requested
                .get_mut()
                .expect("type construction request lock"),
        );
    }
}
#[cfg(any(test, novarocks_dev_controls))]
impl TypeReservation {
    fn pure_allocation_layout() -> Result<Layout, LayoutResourceError> {
        arc_layout(Layout::new::<Self>())
    }
    fn allocation_layout() -> Result<Layout, TypeConstructionError> {
        Self::pure_allocation_layout().map_err(Into::into)
    }
    fn try_new(
        tracker: Arc<LayoutProbe>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, TypeConstructionError> {
        Self::try_new_observed::<std::convert::Infallible>(tracker, control, None).map_err(
            |error| match error {
                novarocks_scalar_types::ValueSchemaScopeBeginFailure::Creator(error) => error,
                novarocks_scalar_types::ValueSchemaScopeBeginFailure::Observer(never) => {
                    match never {}
                }
            },
        )
    }
    fn try_new_observed<O>(
        tracker: Arc<LayoutProbe>,
        control: &dyn PureCompileControl,
        observe: Option<&mut dyn FnMut(Layout) -> Result<(), O>>,
    ) -> Result<
        Arc<Self>,
        novarocks_scalar_types::ValueSchemaScopeBeginFailure<O, TypeConstructionError>,
    > {
        use novarocks_scalar_types::ValueSchemaScopeBeginFailure as Failure;
        control
            .checkpoint(CompilePhase::LowerProgram, 0)
            .map_err(TypeConstructionError::Control)
            .map_err(Failure::Creator)?;
        let layout = Self::allocation_layout().map_err(Failure::Creator)?;
        if let Some(observe) = observe {
            observe(layout).map_err(Failure::Observer)?;
        }
        let bytes = i64::try_from(layout.size())
            .map_err(|source| {
                TypeConstructionError::Counter(TypeCounterFailure::Width {
                    requested: layout.size(),
                    source,
                })
            })
            .map_err(Failure::Creator)?;
        if let Err(error) = tracker.request(bytes) {
            tracker.release(bytes);
            return Err(Failure::Creator(TypeConstructionError::Capacity(error)));
        }
        Ok(Arc::new(Self {
            tracker,
            requested: Mutex::new(bytes),
        }))
    }

    fn request(&self, layout: Layout) -> Result<(), TypeConstructionError> {
        self.request_bytes(layout.size())
    }

    fn request_bytes(&self, requested_bytes: usize) -> Result<(), TypeConstructionError> {
        if requested_bytes == 0 {
            return Ok(());
        }
        let bytes = i64::try_from(requested_bytes).map_err(|source| {
            TypeConstructionError::Counter(TypeCounterFailure::Width {
                requested: requested_bytes,
                source,
            })
        })?;
        let mut requested = self
            .requested
            .lock()
            .expect("type construction request lock");
        let total = requested.checked_add(bytes).ok_or_else(|| {
            TypeConstructionError::Counter(TypeCounterFailure::Total {
                committed: *requested,
                requested: bytes,
            })
        })?;
        if let Err(error) = self.tracker.request(bytes) {
            // A refused test request has a matching rollback event.
            self.tracker.release(bytes);
            return Err(TypeConstructionError::Capacity(error));
        }
        *requested = total;
        Ok(())
    }
}

/// Mutable decoder resources remain separate from immutable RPC facts.
/// The stop view is borrowed independently of retained type storage.
pub(crate) struct TypeConstruction<'control> {
    #[cfg(any(test, novarocks_dev_controls))]
    reservation: Option<Arc<TypeReservation>>,
    control: ConstructionControl<'control>,
}
enum ConstructionControl<'control> {
    Task {
        stop: ConnectorStopView,
        preparation_stop: novarocks_worker::TaskPreparationView,
    },
    Borrowed(&'control dyn PureCompileControl),
}
impl PureCompileControl for ConstructionControl<'_> {
    fn checkpoint(&self, phase: CompilePhase, node: u32) -> Result<(), CompileControlError> {
        match self {
            Self::Task {
                stop,
                preparation_stop,
            } => {
                check_preparation_stop(preparation_stop)?;
                if stop.is_stopped() {
                    Err(CompileControlError::Cancelled)
                } else {
                    Ok(())
                }
            }
            Self::Borrowed(control) => control.checkpoint(phase, node),
        }
    }
}
impl<'control> TypeConstruction<'control> {
    pub(crate) fn try_new(
        stop: ConnectorStopView,
        preparation_stop: novarocks_worker::TaskPreparationView,
    ) -> Result<Self, TypeConstructionError> {
        Self::try_from_control(ConstructionControl::Task {
            stop,
            preparation_stop,
        })
    }

    pub(crate) fn try_with_control(
        control: &'control dyn PureCompileControl,
    ) -> Result<Self, TypeConstructionError> {
        Self::try_from_control(ConstructionControl::Borrowed(control))
    }

    fn try_from_control(
        control: ConstructionControl<'control>,
    ) -> Result<Self, TypeConstructionError> {
        control.checkpoint(CompilePhase::LowerProgram, 0)?;
        Ok(Self {
            control,
            #[cfg(any(test, novarocks_dev_controls))]
            reservation: None,
        })
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn try_observed(
        probe: Arc<LayoutProbe>,
        control: &'control dyn PureCompileControl,
    ) -> Result<Self, TypeConstructionError> {
        let control = ConstructionControl::Borrowed(control);
        Ok(Self {
            reservation: Some(TypeReservation::try_new(probe, &control)?),
            control,
        })
    }
    /// A published entity may retain its observed layouts but never the stop controller.
    pub(crate) fn begin_scope(&self) -> Result<TypeScope<'_>, TypeConstructionError> {
        #[cfg(not(any(test, novarocks_dev_controls)))]
        self.checkpoint(CompilePhase::LowerProgram, 0)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if self.reservation.is_none() {
            self.checkpoint(CompilePhase::LowerProgram, 0)?;
        }
        Ok(TypeScope {
            #[cfg(any(test, novarocks_dev_controls))]
            reservation: self
                .reservation
                .as_ref()
                .map(|original| TypeReservation::try_new(original.tracker.clone(), &self.control))
                .transpose()?,
            control: &self.control,
        })
    }

    fn begin_scope_observed<O>(
        &self,
        observe: &mut dyn FnMut(Layout) -> Result<(), O>,
    ) -> Result<
        TypeScope<'_>,
        novarocks_scalar_types::ValueSchemaScopeBeginFailure<O, TypeConstructionError>,
    > {
        let _ = &observe;
        Ok(TypeScope {
            #[cfg(any(test, novarocks_dev_controls))]
            reservation: self
                .reservation
                .as_ref()
                .map(|original| {
                    TypeReservation::try_new_observed(
                        original.tracker.clone(),
                        &self.control,
                        Some(observe),
                    )
                })
                .transpose()?,
            control: &self.control,
        })
    }

    pub(crate) fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        #[cfg(any(test, novarocks_dev_controls))]
        if self.reservation.is_some() {
            return reservation_lifetime(&self.reservation);
        }
        ValueTypeStorageLifetime::pure()
    }
    pub(crate) fn request_layout(&self, layout: Layout) -> Result<(), TypeConstructionError> {
        self.checkpoint(CompilePhase::LowerProgram, 0)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(reservation) = &self.reservation {
            return reservation.request(layout);
        }
        let _ = layout;
        Ok(())
    }

    /// A locked-library construction reports its opaque byte upper bound
    /// separately from actual allocation geometry.
    pub(crate) fn request_opaque_upper_bound(
        &self,
        bytes: usize,
    ) -> Result<(), TypeConstructionError> {
        self.checkpoint(CompilePhase::LowerProgram, 0)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(reservation) = &self.reservation {
            return reservation.request_bytes(bytes);
        }
        let _ = bytes;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn request(
        &self,
        layout: Layout,
    ) -> Result<(), AdmissionRefusal<TypeConstructionError>> {
        self.request_layout(layout).map_err(|cause| match cause {
            TypeConstructionError::Control(cause) => AdmissionRefusal::Control(cause),
            cause => AdmissionRefusal::Host(cause),
        })
    }
}
/// One BE entity or temporary operation's actual creation responsibility.
/// No per-scope quota, work counter, source invoice or semantic authority is
/// created here. Dropping the scope releases its requests unless a published
/// entity still owns this scope's storage lifetime.
pub(crate) struct TypeScope<'control> {
    #[cfg(any(test, novarocks_dev_controls))]
    reservation: Option<Arc<TypeReservation>>,
    control: &'control dyn PureCompileControl,
}
impl TypeScope<'_> {
    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn reservation_allocation_layout() -> Result<Layout, TypeConstructionError> {
        TypeReservation::allocation_layout()
    }
    pub(crate) fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        #[cfg(any(test, novarocks_dev_controls))]
        if self.reservation.is_some() {
            return reservation_lifetime(&self.reservation);
        }
        ValueTypeStorageLifetime::pure()
    }
    pub(crate) fn request_layout(&self, layout: Layout) -> Result<(), TypeConstructionError> {
        self.checkpoint(CompilePhase::LowerProgram, 0)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(reservation) = &self.reservation {
            return reservation.request(layout);
        }
        let _ = layout;
        Ok(())
    }
    pub(crate) fn request_opaque_upper_bound(
        &self,
        bytes: usize,
    ) -> Result<(), TypeConstructionError> {
        self.checkpoint(CompilePhase::LowerProgram, 0)?;
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(reservation) = &self.reservation {
            return reservation.request_bytes(bytes);
        }
        let _ = bytes;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn request(
        &self,
        layout: Layout,
    ) -> Result<(), AdmissionRefusal<TypeConstructionError>> {
        self.request_layout(layout).map_err(|cause| match cause {
            TypeConstructionError::Control(cause) => AdmissionRefusal::Control(cause),
            cause => AdmissionRefusal::Host(cause),
        })
    }
}
impl PureCompileControl for TypeScope<'_> {
    fn checkpoint(&self, phase: CompilePhase, node: u32) -> Result<(), CompileControlError> {
        self.control.checkpoint(phase, node)
    }
}

impl novarocks_scalar_types::ValueSchemaCreationScope<TypeConstructionError> for TypeScope<'_> {
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        TypeScope::storage_lifetime(self)
    }
    fn request_layout(&mut self, layout: Layout) -> Result<(), TypeConstructionError> {
        TypeScope::request_layout(self, layout)
    }
    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), TypeConstructionError> {
        self.request_opaque_upper_bound(bytes)
    }
}

/// This operation's actual construction requests, including each scope's small
/// reservation holder. The counter is provenance for the next source observer,
/// not retained precision, a resettable limit or capacity authority.
pub(crate) struct TypeFactory<'borrow, 'control> {
    creation: &'borrow TypeConstruction<'control>,
    request_upper: std::cell::Cell<usize>,
}
impl<'borrow, 'control> TypeFactory<'borrow, 'control> {
    pub(crate) fn new(creation: &'borrow TypeConstruction<'control>) -> Self {
        Self {
            creation,
            request_upper: std::cell::Cell::new(0),
        }
    }
    #[cfg(test)]
    pub(crate) fn construction_request_bytes_upper_bound(&self) -> usize {
        self.request_upper.get()
    }
}
pub(crate) struct BackendFactoryScope<'borrow> {
    scope: TypeScope<'borrow>,
    request_upper: &'borrow std::cell::Cell<usize>,
}
impl BackendFactoryScope<'_> {
    fn next_upper(&self, bytes: usize) -> Result<usize, TypeConstructionError> {
        self.request_upper
            .get()
            .checked_add(bytes)
            .ok_or(TypeConstructionError::Resource(
                LayoutResourceError::Arithmetic,
            ))
    }
}
impl novarocks_scalar_types::ValueSchemaCreationScope<TypeConstructionError>
    for BackendFactoryScope<'_>
{
    fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.scope.storage_lifetime()
    }
    fn request_layout(&mut self, layout: Layout) -> Result<(), TypeConstructionError> {
        let next = self.next_upper(layout.size())?;
        self.scope.request_layout(layout)?;
        self.request_upper.set(next);
        Ok(())
    }
    fn observe_opaque_upper_bound(&mut self, bytes: usize) -> Result<(), TypeConstructionError> {
        let next = self.next_upper(bytes)?;
        self.scope.request_opaque_upper_bound(bytes)?;
        self.request_upper.set(next);
        Ok(())
    }
}
impl novarocks_scalar_types::ValueSchemaCreationFactory<TypeConstructionError>
    for TypeFactory<'_, '_>
{
    type Scope<'a>
        = BackendFactoryScope<'a>
    where
        Self: 'a;
    fn visit_scope_allocation_layouts<E>(
        &self,
        visit: &mut dyn FnMut(Layout) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<LayoutResourceError>,
    {
        let _ = &visit;
        #[cfg(any(test, novarocks_dev_controls))]
        if self.creation.reservation.is_some() {
            visit(TypeReservation::pure_allocation_layout()?)?;
        }
        Ok(())
    }
    fn begin_scope(&self) -> Result<Self::Scope<'_>, TypeConstructionError> {
        #[cfg(not(any(test, novarocks_dev_controls)))]
        let holder_bytes = 0;
        #[cfg(any(test, novarocks_dev_controls))]
        let holder_bytes = if self.creation.reservation.is_some() {
            TypeScope::reservation_allocation_layout()?.size()
        } else {
            0
        };
        let next = self.request_upper.get().checked_add(holder_bytes).ok_or(
            TypeConstructionError::Resource(LayoutResourceError::Arithmetic),
        )?;
        let scope = self.creation.begin_scope()?;
        self.request_upper.set(next);
        Ok(BackendFactoryScope {
            scope,
            request_upper: &self.request_upper,
        })
    }
    fn begin_scope_observed<O>(
        &self,
        observe: &mut dyn FnMut(Layout) -> Result<(), O>,
    ) -> Result<
        Self::Scope<'_>,
        novarocks_scalar_types::ValueSchemaScopeBeginFailure<O, TypeConstructionError>,
    > {
        use novarocks_scalar_types::ValueSchemaScopeBeginFailure as Failure;
        // The same original controller precedes arithmetic/model work; its
        // verdict is not replaced by a copied or newly invented stop domain.
        self.creation
            .checkpoint(CompilePhase::LowerProgram, 0)
            .map_err(TypeConstructionError::Control)
            .map_err(Failure::Creator)?;
        #[cfg(not(any(test, novarocks_dev_controls)))]
        let holder_bytes = 0;
        #[cfg(any(test, novarocks_dev_controls))]
        let holder_bytes = if self.creation.reservation.is_some() {
            TypeScope::reservation_allocation_layout()
                .map_err(Failure::Creator)?
                .size()
        } else {
            0
        };
        let next = self
            .request_upper
            .get()
            .checked_add(holder_bytes)
            .ok_or(Failure::Creator(TypeConstructionError::Resource(
                LayoutResourceError::Arithmetic,
            )))?;
        let scope = self.creation.begin_scope_observed(observe)?;
        self.request_upper.set(next);
        Ok(BackendFactoryScope {
            scope,
            request_upper: &self.request_upper,
        })
    }
}

fn check_preparation_stop(
    stop: &novarocks_worker::TaskPreparationView,
) -> Result<(), CompileControlError> {
    stop.borrow_control().checkpoint().map_err(|error| {
        CompileControlError::Source(
            novarocks_execution::runtime::task::SharedDomainFailure::new(error),
        )
    })
}
impl PureCompileControl for TypeConstruction<'_> {
    fn checkpoint(&self, phase: CompilePhase, node: u32) -> Result<(), CompileControlError> {
        self.control.checkpoint(phase, node)
    }
}

#[cfg(test)]
mod tests;
