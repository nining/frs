#[cfg(not(unix))]
compile_error!("fast-remote-sync currently supports Unix-like platforms only");

pub mod cache;
pub mod delta;
pub mod error;
pub mod filter;
pub mod model;
pub mod planner;
pub mod protocol;
pub mod receiver;
pub mod remote;
pub mod scan;
pub mod sender;
pub mod transfer;

pub use error::{FrsError, Result};
