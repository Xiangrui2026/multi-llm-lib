use crate::Unsupported;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::time::Duration;

/// Ordered multimodal user content.
pub struct Input(pub(crate) Vec<Part>);
pub(crate) enum Part {
    Text(String),
    Image {
        media_type: &'static str,
        base64: String,
    },
}
impl Input {
    pub fn text(text: impl Into<String>) -> Self {
        Self(vec![Part::Text(text.into())])
    }
    pub fn push_text(&mut self, text: impl Into<String>) {
        self.0.push(Part::Text(text.into()))
    }
    fn image(&mut self, media_type: &'static str, bytes: &[u8]) {
        self.0.push(Part::Image {
            media_type,
            base64: STANDARD.encode(bytes),
        })
    }
    pub fn push_jpeg(&mut self, bytes: &[u8]) {
        self.image("image/jpeg", bytes)
    }
    pub fn push_png(&mut self, bytes: &[u8]) {
        self.image("image/png", bytes)
    }
    pub fn push_webp(&mut self, bytes: &[u8]) {
        self.image("image/webp", bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Thinking {
    /// Omit all reasoning parameters, including on DeepSeek.
    #[default]
    Default,
    Off,
    Low,
    Medium,
    High,
    Budget(u32),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Fallback {
    pub strip_thinking: bool,
    pub strip_json_object: bool,
    pub non_streaming: bool,
}
impl Fallback {
    /// Allow a rejected reasoning parameter or stream flag to be removed.
    /// Always preserve an explicitly requested JSON format.
    pub const fn compatible() -> Self {
        Self {
            strip_thinking: true,
            strip_json_object: false,
            non_streaming: true,
        }
    }
    pub(crate) fn allows(self, feature: Unsupported) -> bool {
        match feature {
            Unsupported::Thinking => self.strip_thinking,
            Unsupported::Streaming => self.non_streaming,
            Unsupported::JsonObject => self.strip_json_object,
        }
    }
}

/// By default require a complete SSE stream and never resubmit a request.
#[derive(Default, Clone)]
pub struct Options {
    pub(crate) json: bool,
    pub(crate) compatibility: bool,
    pub(crate) thinking: Thinking,
    pub(crate) fallback: Fallback,
    pub(crate) timeout: Option<Duration>,
    pub(crate) idle: Option<Duration>,
    pub(crate) max_tokens: Option<u32>,
}
impl Options {
    /// Ask chat protocols for a JSON object. The caller still validates its schema.
    pub fn json_object(mut self) -> Self {
        self.json = true;
        self
    }
    /// Accept a valid stop frame at EOF or a single JSON response to a streaming request.
    pub fn allow_gateway_response(mut self) -> Self {
        self.compatibility = true;
        self
    }
    pub fn thinking(mut self, level: Thinking) -> Self {
        self.thinking = level;
        self
    }
    pub fn allow_fallback(mut self, policy: Fallback) -> Self {
        self.fallback = policy;
        self
    }
    /// One wall clock deadline including DNS, callbacks and all permitted attempts.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
    /// Maximum wait for response headers or the next chunk.
    pub fn idle_timeout(mut self, duration: Duration) -> Self {
        self.idle = Some(duration);
        self
    }
    pub fn max_tokens(mut self, count: u32) -> Self {
        self.max_tokens = Some(count);
        self
    }
}

#[non_exhaustive]
pub struct Received {
    pub text: String,
    pub streamed: bool,
    pub degraded: Vec<Unsupported>,
}
/// Byte counts are cumulative within a request, separately for thinking and visible output.
#[derive(Debug)]
#[non_exhaustive]
pub enum Event {
    Waiting,
    Thinking { bytes: usize },
    Receiving { bytes: usize, delta: String },
    Degraded { feature: Unsupported },
    Received { bytes: usize, streamed: bool },
}
