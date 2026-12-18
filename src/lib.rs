//! Shared multimodal streaming transport. Each call issues one streaming request.
//! The caller owns user authentication, key persistence and task assignments.
pub mod endpoints;
mod error;
mod model;
mod stream;
pub use error::{Error, Kind, Result};
pub use model::{Input, Model, Options};
pub use stream::{Event, Received, complete};
