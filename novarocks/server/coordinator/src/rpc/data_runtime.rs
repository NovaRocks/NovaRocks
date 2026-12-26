//! FE-owned runtime access for synchronous RPC transport ports.
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission;
use novarocks_rpc_trust::RpcTrust;
use std::future::Future;
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;

use super::apply_send_owner::{ApplySendOwner, ApplySendPort};
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_rpc_trust::RpcClientTransport;

pub(crate) use novarocks_coordinator_rpc::data_runtime::{
    CachedRpcChannel, HeartbeatChannelGeneration,
};
use novarocks_coordinator_rpc::data_runtime::{DialOwner, WorkerCalls};
/// The Coordinator role's explicitly composed Tokio runtime capability.
///
/// RPC transport ports are synchronous Core-facing traits.  Their RPC work
/// runs on this role-owned handle, and they retain the historical two-path
/// `block_on` behavior when called both inside and outside a Tokio context.
pub(crate) struct CoordinatorDataRuntime {
    pub(crate) calls: WorkerCalls,
    #[cfg(novarocks_dev_controls)]
    pub(crate) control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
    #[cfg(novarocks_dev_controls)]
    pub(super) observation_execution: Option<novarocks_execution_types::QueryExecutionId>,
    handle: Handle,
    connector_blocking_io: ConnectorBlockingIoSupervisor,
    apply_send_port: ApplySendPort,
    // Only the original runtime owns joins. Clones are capability projections.
    original_apply_owner: Option<Mutex<ApplySendOwner>>,
    original_dials: Option<DialOwner>,
}

impl Clone for CoordinatorDataRuntime {
    fn clone(&self) -> Self {
        Self {
            calls: self.calls.clone(),
            #[cfg(novarocks_dev_controls)]
            control_rpc: self.control_rpc.clone(),
            #[cfg(novarocks_dev_controls)]
            observation_execution: self.observation_execution,
            handle: self.handle.clone(),
            connector_blocking_io: self.connector_blocking_io.clone(),
            apply_send_port: self.apply_send_port.clone(),
            original_apply_owner: None,
            original_dials: None,
        }
    }
}

impl CoordinatorDataRuntime {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn for_observation(
        mut self,
        execution: novarocks_execution_types::QueryExecutionId,
    ) -> Self {
        self.calls.observation_execution = Some(execution);
        self.calls.control_rpc = self.control_rpc.clone().map(|session| {
            session as Arc<dyn novarocks_coordinator_rpc::data_runtime::ShortReadProbe>
        });
        self.observation_execution = Some(execution);
        self
    }
    /// Capture facts from the original installed owners without requiring a
    /// predicted layout of their records or SDK pointees.
    pub(crate) fn installed_runtime_sources(
        &self,
    ) -> Result<
        crate::workload::ProcessCapacitySources,
        novarocks_query::statement_error::StatementError,
    > {
        Ok(crate::workload::ProcessCapacitySources {
            transport: self.transport_budget(),
        })
    }

    pub(crate) fn handle(&self) -> &Handle {
        &self.handle
    }

    pub(crate) fn new_with_rpc_trust(
        handle: Handle,
        control: novarocks_coordination_runtime::TransportExecutor,
        rpc_trust: Arc<RpcTrust>,
        rpc_transport: RpcClientTransport,
        task_transport_budget: TransportBudget,
    ) -> Result<Self, String> {
        let transport_admission = RpcTransportAdmission::coordinator(Some(
            crate::metrics::rpc_transport::coordinator_rpc_transport_observer(),
        ))
        .map_err(|error| format!("compose Coordinator RPC transport admission: {error}"))?;

        let connector_blocking_io = ConnectorBlockingIoSupervisor::new(handle.clone());
        let (original_apply_owner, apply_send_port) = ApplySendOwner::new();
        let (calls, owner) = WorkerCalls::with_admission(
            handle.clone(),
            control,
            rpc_trust,
            rpc_transport,
            task_transport_budget,
            transport_admission,
        );
        Ok(Self {
            calls,
            original_dials: Some(owner),
            handle,
            connector_blocking_io,
            apply_send_port,
            #[cfg(novarocks_dev_controls)]
            control_rpc: None,
            #[cfg(novarocks_dev_controls)]
            observation_execution: None,
            original_apply_owner: Some(Mutex::new(original_apply_owner)),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(handle: Handle) -> Self {
        Self::new_with_task_budget(handle, TransportBudget::DEFAULT)
    }

    #[cfg(test)]
    pub(crate) fn new_with_task_budget(handle: Handle, budget: TransportBudget) -> Self {
        let control =
            novarocks_coordination_runtime::CoordinationExecutor::for_test(handle.clone())
                .transport();
        Self::new_with_executors(handle, control, budget)
    }

    #[cfg(test)]
    pub(crate) fn new_with_executors(
        handle: Handle,
        control: novarocks_coordination_runtime::TransportExecutor,
        budget: TransportBudget,
    ) -> Self {
        use novarocks_rpc_trust::{
            DeploymentId, RpcCallerSubject, RpcTransportMode, ValidatedSharedSecret,
        };
        use novarocks_secret::SecretValue;

        let trust = RpcTrust::new(
            DeploymentId::parse("coordinator-test").expect("fixed test deployment"),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .expect("fixed test shared secret"),
            RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("fixed test caller"),
            RpcTransportMode::Disabled,
        );
        let mut runtime = Self::new_with_rpc_trust(
            handle,
            control,
            Arc::new(trust),
            RpcClientTransport::plaintext(),
            budget,
        )
        .expect("the default task transport budget is valid");
        runtime
            .open_shared_apply_bank()
            .expect("the test role opens its Shared Apply gate once");
        runtime
    }

    pub(crate) fn open_shared_apply_bank(&mut self) -> Result<(), String> {
        self.original_apply_owner
            .as_mut()
            .ok_or_else(|| "Apply gate open requested through a capability projection".to_owned())?
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .open()
    }
    pub(crate) fn apply_send_port(&self) -> &ApplySendPort {
        &self.apply_send_port
    }

    pub(crate) async fn drain_original_apply_until(
        &mut self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        let Some(owner) = self.original_apply_owner.as_mut() else {
            return Err(
                "Apply original drain requested through a capability projection".to_owned(),
            );
        };
        // Exclusive Host access borrows its unique original owner without
        // carrying a mutex guard across await. Capability projections stay Sync.
        let owner = owner.get_mut().unwrap_or_else(|error| error.into_inner());
        // Host calls only after the original Abort/Release/heartbeat callers exit.
        owner.drain_until(deadline).await
    }
    pub(crate) fn original_apply_joined(&self) -> bool {
        self.original_apply_owner.as_ref().is_some_and(|owner| {
            owner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_drained()
        })
    }

    /// Seal the pools before collecting jobs. The same role retains the
    /// original joins across a cancelled or timed-out drain.
    pub(crate) async fn drain_original_rpc_until(
        &mut self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        let owner = self
            .original_dials
            .as_mut()
            .ok_or("RPC drain requested through a capability projection")?;
        let close = self.calls.close_rpc_outgoing();
        let jobs = owner.drain_until(deadline.into()).await;
        close?;
        jobs?;
        self.calls.wait_rpc_outgoing_until(deadline).await
    }

    /// Called by the original host after the connector operation owners drain.
    pub(crate) async fn shutdown_connector_io_until(
        &mut self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.connector_blocking_io.shutdown_until(deadline).await
    }

    pub(crate) fn request_connector_io_shutdown_for_process_exit(&self) {
        self.connector_blocking_io
            .request_shutdown_for_process_exit();
    }

    pub(crate) fn connector_blocking_io(&self) -> &ConnectorBlockingIoSupervisor {
        &self.connector_blocking_io
    }

    pub(crate) fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }
}

impl std::ops::Deref for CoordinatorDataRuntime {
    type Target = WorkerCalls;
    fn deref(&self) -> &Self::Target {
        &self.calls
    }
}

#[cfg(test)]
mod tests;
