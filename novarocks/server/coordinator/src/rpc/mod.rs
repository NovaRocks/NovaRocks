//! FE request materialization, original send custody and conversion from
//! Worker RPC facts to the coordination and result ports.

pub(crate) mod apply_send_owner;
pub(crate) mod data_runtime;
pub(crate) mod fragment_encoder;
pub(crate) mod task_result_transport;
#[cfg(test)]
pub(crate) mod task_transport;
#[cfg(test)]
mod tests;
pub(crate) mod transport;
