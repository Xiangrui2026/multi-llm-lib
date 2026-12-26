//! A preset chooses the wire adapter and its optional features independently of transport.
use crate::{Error, Result};

#[derive(Clone, Copy)]
pub(crate) enum WireProtocolKind {
    Chat,
    Messages,
}
#[derive(Clone, Copy)]
pub(crate) enum AuthScheme {
    Bearer,
    AnthropicApiKey,
    #[allow(dead_code)] // Reserved for the Gemini adapter.
    GoogleApiKey,
}
#[derive(Clone, Copy)]
pub(crate) enum ThinkingDialect {
    ReasoningEffort,
    DeepSeekThinking,
    AnthropicBudget,
}

#[derive(Clone, Copy)]
pub(crate) struct ProviderSpec {
    pub wire: WireProtocolKind,
    pub default_endpoint: Option<&'static str>,
    pub allow_custom_base: bool,
    pub auth: AuthScheme,
    pub thinking_dialect: ThinkingDialect,
    pub supports_json_object: bool,
    pub strict_dns: bool,
    pub batch_timeouts: bool,
}

const OPENAI: ProviderSpec = ProviderSpec {
    wire: WireProtocolKind::Chat,
    default_endpoint: Some("https://api.openai.com/v1/chat/completions"),
    allow_custom_base: false,
    auth: AuthScheme::Bearer,
    thinking_dialect: ThinkingDialect::ReasoningEffort,
    supports_json_object: true,
    strict_dns: true,
    batch_timeouts: false,
};
const CUSTOM: ProviderSpec = ProviderSpec {
    default_endpoint: None,
    allow_custom_base: true,
    ..OPENAI
};
pub(crate) fn preset(name: &str) -> Result<ProviderSpec> {
    Ok(match name {
        "openai" => OPENAI,
        "deepseek" => ProviderSpec {
            default_endpoint: Some("https://api.deepseek.com/chat/completions"),
            thinking_dialect: ThinkingDialect::DeepSeekThinking,
            ..OPENAI
        },
        "anthropic" => ProviderSpec {
            wire: WireProtocolKind::Messages,
            default_endpoint: Some("https://api.anthropic.com/v1/messages"),
            auth: AuthScheme::AnthropicApiKey,
            thinking_dialect: ThinkingDialect::AnthropicBudget,
            supports_json_object: false,
            ..OPENAI
        },
        "compatible" => ProviderSpec {
            strict_dns: false,
            batch_timeouts: true,
            ..CUSTOM
        },
        "custom" => CUSTOM,
        _ => return Err(Error::bad("不支持的服务商")),
    })
}
