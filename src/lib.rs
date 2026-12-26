//! Multimodal streaming with explicit, bounded compatibility policies.
//! Credentials, prompts and task assignments belong to the caller.
mod error;
mod protocol;
mod provider;
mod transport;
mod types;

pub use error::{Error, Kind, Result, Unsupported};
pub use protocol::complete;
pub use transport::{Model, endpoints};
pub use types::{Event, Fallback, Input, Options, Received, Thinking};
