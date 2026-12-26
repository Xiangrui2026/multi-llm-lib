//! Public errors expose bounded diagnostics, never request headers or response bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Kind {
    Configuration,
    Transport,
    InvalidOutput,
    Http(u16),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Unsupported {
    Streaming,
    Thinking,
    JsonObject,
}

#[derive(Debug)]
pub struct Error {
    pub kind: Kind,
    pub message: String,
    retry: bool,
    split: bool,
    pub(crate) unsupported: Option<Unsupported>,
}
impl Error {
    pub(crate) fn bad(message: impl Into<String>) -> Self {
        Self {
            kind: Kind::Configuration,
            message: message.into(),
            retry: false,
            split: false,
            unsupported: None,
        }
    }
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self {
            kind: Kind::InvalidOutput,
            ..Self::bad(message)
        }
    }
    pub(crate) fn unavailable(message: &str) -> Self {
        Self {
            kind: Kind::Transport,
            retry: true,
            ..Self::bad(message)
        }
    }
    pub(crate) fn batch(message: &str) -> Self {
        Self::unavailable(message).with_split()
    }
    pub(crate) fn with_split(mut self) -> Self {
        self.split = true;
        self
    }
    pub fn unsupported(&self) -> Option<Unsupported> {
        self.unsupported
    }
    pub fn can_retry(&self) -> bool {
        self.retry
    }
    pub fn can_split(&self) -> bool {
        self.split
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;
pub(crate) fn check(ok: bool, msg: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(Error::bad(msg)) }
}
