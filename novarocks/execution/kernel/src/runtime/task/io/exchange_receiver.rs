//! The RPC layer's way to the process's receive endpoints.

use std::sync::Arc;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_failure_types::{FailureFact, FailureProjection};

use super::exchange_unit::{
    ExchangeDemandEntry, ExchangeStreamObservation, ExchangeUnitReceipt, ExchangeUnitReceiverFrame,
    ExchangeUnitStateListener,
};
use crate::runtime::exchange::{EXCHANGE_ROUTE_NOT_HELD, ExchangeKey};
use crate::runtime::execution_runtime::ExecutionRuntime;

pub type ExchangeReceiverKey = ExchangeKey;

pub trait ExchangeReceiverPort: Send + Sync + 'static {
    fn register_unit_demand(
        &self,
        key: ExchangeReceiverKey,
        entry: ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, FailureFact>;
    fn receive_unit(
        &self,
        key: ExchangeReceiverKey,
        frame: ExchangeUnitReceiverFrame,
    ) -> Result<ExchangeUnitReceipt, FailureFact>;
    /// A page from the real owner, with its change feed installed first.
    fn unit_sender_states(
        &self,
        sender: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Result<Vec<ExchangeStreamObservation>, FailureFact>;
    fn set_unit_state_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), FailureFact>;
}

/// Finds endpoints in one execution runtime's registry.
#[derive(Clone, Debug)]
pub struct ExecutionRuntimeExchangeReceiverPort {
    runtime: Arc<ExecutionRuntime>,
}

impl ExecutionRuntimeExchangeReceiverPort {
    pub fn new(runtime: Arc<ExecutionRuntime>) -> Self {
        Self { runtime }
    }
}

impl ExchangeReceiverPort for ExecutionRuntimeExchangeReceiverPort {
    fn register_unit_demand(
        &self,
        key: ExchangeReceiverKey,
        entry: ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, FailureFact> {
        self.runtime
            .exchange_registry()
            .find(key)
            .ok_or(EXCHANGE_ROUTE_NOT_HELD)?
            .register(entry)
            .map_err(|refusal| refusal.failure_fact())
    }

    fn receive_unit(
        &self,
        key: ExchangeReceiverKey,
        frame: ExchangeUnitReceiverFrame,
    ) -> Result<ExchangeUnitReceipt, FailureFact> {
        self.runtime
            .exchange_registry()
            .find(key)
            .ok_or(EXCHANGE_ROUTE_NOT_HELD)?
            .deliver(frame)
            .map_err(|refusal| refusal.failure_fact())
    }

    fn unit_sender_states(
        &self,
        sender: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Result<Vec<ExchangeStreamObservation>, FailureFact> {
        Ok(self
            .runtime
            .exchange_registry()
            .open_streams(sender, after, limit))
    }

    fn set_unit_state_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), FailureFact> {
        self.runtime
            .exchange_registry()
            .factory()
            .set_listener(listener)
            .map_err(|failure| failure.failure_fact())
    }
}
