// SPDX-License-Identifier: Apache-2.0

//! The pool owns the initial connection. The role supervises the original
//! job while the library drives the channel on that same executor.

use super::*;
use crate::data_runtime::{DialJob, DialSelection, DialWait};
use novarocks_coordination_runtime::TransportExecutor;
use novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission;
use novarocks_rpc_trust::RpcClientTransport;

struct DialInputs {
    transport: RpcClientTransport,
    admission: RpcTransportAdmission,
    #[cfg(test)]
    before_control_dial: Option<fn()>,
    #[cfg(novarocks_dev_controls)]
    subscription_scope: Option<novarocks_dev_controls::scope::ControlCancellation>,
    #[cfg(novarocks_dev_controls)]
    control_rpc: Option<Arc<dyn crate::data_runtime::ShortReadProbe>>,
    #[cfg(novarocks_dev_controls)]
    observation_execution: Option<novarocks_execution_types::QueryExecutionId>,
}

impl From<&WorkerCalls> for DialInputs {
    fn from(runtime: &WorkerCalls) -> Self {
        Self {
            transport: runtime.rpc_transport().clone(),
            admission: runtime.transport_admission().clone(),
            #[cfg(test)]
            before_control_dial: runtime.before_control_dial,
            #[cfg(novarocks_dev_controls)]
            subscription_scope: runtime.subscription_scope.clone(),
            #[cfg(novarocks_dev_controls)]
            control_rpc: runtime.control_rpc.clone(),
            #[cfg(novarocks_dev_controls)]
            observation_execution: runtime.observation_execution,
        }
    }
}

/// Register synchronously before a caller can race a returned stream slot
/// or abandon its own wait. A rejection returns the still-unpolled job.
pub(super) fn start(runtime: &WorkerCalls, selection: DialSelection) -> DialWait {
    let DialSelection { wait, job } = selection;
    if let Some(job) = job {
        let lane = job.slot.key.lane;
        let executor = runtime.dial_executor(&job.slot.key);
        let inputs = DialInputs::from(runtime);
        if let Err(unstarted) =
            runtime
                .dials
                .register(&executor, lane, run(job, inputs, executor.clone()))
        {
            drop(unstarted);
        }
    }
    wait
}

impl DialJob {
    fn check_before_io(&self) -> Result<(), ChannelAcquisitionError> {
        if self.is_retired() {
            return Err(retired());
        }
        if DialDeadline::now() >= self.deadline {
            return Err(Self::expired());
        }
        Ok(())
    }
}

fn retired() -> ChannelAcquisitionError {
    ChannelAcquisitionError::retryable_network("RPC generation retired while dialing")
}

async fn run(job: DialJob, inputs: DialInputs, executor: TransportExecutor) {
    let result = match job.check_before_io() {
        Err(error) => Err(error),
        Ok(()) => tokio::select! {
            biased;
            _ = job.retired() => Err(retired()),
            result = tokio::time::timeout_at(job.deadline, dial(&job, inputs, executor)) =>
                result.unwrap_or_else(|_| Err(DialJob::expired())),
        },
    };
    job.finish(result);
}

async fn dial(
    job: &DialJob,
    inputs: DialInputs,
    executor: TransportExecutor,
) -> Result<RpcLaneChannel, ChannelAcquisitionError> {
    let key = &job.slot.key;
    #[cfg(test)]
    if key.lane == CoordinatorRpcLane::LifecycleControl
        && let Some(before) = inputs.before_control_dial
    {
        before();
    }
    #[cfg(novarocks_dev_controls)]
    if key.short_read
        && let RpcChannelPeer::Process(peer) = key.peer
        && let Some(control) = &inputs.control_rpc
        && let Some(execution) = inputs.observation_execution
    {
        control.before_dial(execution, peer).await;
    }
    let endpoint = key.endpoint.clone();
    // The URI only provides Tonic's HTTP/2 origin. The connector below owns
    // the actual TCP/TLS dial using the typed endpoint, after the Coordinator's
    // dial admission; this never creates a bare h2c client factory.
    let origin = format!("http://{endpoint}");
    let connector = inputs
        .transport
        .connector_for(endpoint.clone())
        .map_err(|error| {
            ChannelAcquisitionError::fatal(format!(
                "construct RPC endpoint connector failed: {error}"
            ))
        })?;
    let endpoint = configure_rpc_endpoint(
        tonic::transport::Endpoint::from_shared(origin).map_err(|error| {
            ChannelAcquisitionError::fatal(format!("construct RPC client origin failed: {error}"))
        })?,
    )
    .timeout(Duration::from_secs(600));
    let endpoint = endpoint.executor(novarocks_rpc_transport::rpc_lane::RpcChannelExecutor(
        move |driver| executor.drive(driver),
    ));
    let subscription = key.is_subscription();
    #[cfg(novarocks_dev_controls)]
    let probe = subscription
        && inputs
            .subscription_scope
            .as_ref()
            .is_some_and(|scope| scope.is_active());
    let endpoint = if subscription {
        use novarocks_rpc_codec::rpc::{
            SUBSCRIPTION_KEEPALIVE_INTERVAL, SUBSCRIPTION_KEEPALIVE_TIMEOUT,
        };
        let times = (
            SUBSCRIPTION_KEEPALIVE_INTERVAL,
            SUBSCRIPTION_KEEPALIVE_TIMEOUT,
        );
        #[cfg(novarocks_dev_controls)]
        let times = if probe {
            (Duration::from_secs(1), Duration::from_secs(1))
        } else {
            times
        };
        endpoint
            .http2_keep_alive_interval(times.0)
            .keep_alive_timeout(times.1)
    } else {
        endpoint
    };
    job.check_before_io()?;
    let holder = inputs
        .admission
        .try_reserve_coordinator_dial(key.lane)
        .map_err(|error| {
            ChannelAcquisitionError::retryable_network(format!(
                "RPC dial admission failed: {error}"
            ))
        })?;
    job.check_before_io()?;
    let created = endpoint
        .connect_with_connector(holder.into_connector(connector))
        .await
        .map_err(ChannelAcquisitionError::failed_connection)?;
    // One Channel is one connection; its stream positions live with it.
    let bind = |created| {
        #[cfg(novarocks_dev_controls)]
        if probe {
            return RpcLaneChannel::for_subscription_probe(created, &inputs.admission);
        }
        RpcLaneChannel::new(
            created,
            RpcLane::coordinator(key.lane),
            Some(&inputs.admission),
        )
    };
    Ok(bind(created))
}

#[cfg(test)]
mod tests;
