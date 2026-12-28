//! Construct the FE data runtime and supervise its original jobs.

pub(crate) mod data_runtime;

#[cfg(test)]
mod memory_info_tests;
#[cfg(test)]
pub(crate) mod task_transport;
#[cfg(test)]
mod tests;
