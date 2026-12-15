#![doc = include_str!("../docs/architecture.md")]
#![warn(missing_docs)]
#![warn(missing_debug_implementations)]

mod background;
pub mod change_stream;
pub mod concurrency;
pub mod encryption;
pub mod error;
mod gcp_auth;
pub mod id;
pub mod resumable;
pub mod service;
pub mod storage;
pub mod stream;
pub mod streaming;

pub use service::StorageService;
pub use stream::{ClientStream, PayloadStream};
