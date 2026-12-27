use std::thread;

use tokio_util::sync::CancellationToken;

use crate::cache::CacheResult;

mod cdc_driver;
pub(crate) mod collation_probe;
mod cpu_monitor;
mod database_locale;
mod memory_monitor;
mod pool_controller;
mod population_pool;
mod reg_gate;
mod reset;
mod serve_job;
pub(crate) mod serve_pool;
mod setup;
mod supervise;

pub use database_locale::database_locale_describe;
pub use supervise::{cache_generation_start, cache_supervise};

/// One generation of the cache subsystem: the cancel token that fires on its
/// death and the scoped thread handles to reap once it does.
pub struct CacheGeneration<'scope> {
    cancel: CancellationToken,
    handles: Vec<thread::ScopedJoinHandle<'scope, CacheResult<()>>>,
}
