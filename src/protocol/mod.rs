mod anthropic;
mod openai_chat;

use crate::{
    Error, Input, Options, Result, Unsupported,
    provider::{AuthScheme, ProviderSpec, WireProtocolKind},
};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

pub(crate) trait WireProtocol: Sync {
    fn encode(
        &self,
        spec: ProviderSpec,
        model: &str,
        system: &str,
        input: Input,
        options: &Options,
    ) -> Result<Value>;
    fn frame(&self, data: &str, out: &mut Output) -> Result<()>;
    fn json(&self, value: &Value, out: &mut Output) -> Result<()>;
    fn finished(&self, out: &Output, compatible: bool) -> bool;

    fn headers(&self, auth: AuthScheme, secret: &str) -> Result<HeaderMap> {
        let mut h = HeaderMap::new();
        let (name, value) = match auth {
            AuthScheme::Bearer => (
                AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {secret}")),
            ),
            AuthScheme::AnthropicApiKey => {
                h.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
                (
                    HeaderName::from_static("x-api-key"),
                    HeaderValue::from_str(secret),
                )
            }
            AuthScheme::GoogleApiKey => (
                HeaderName::from_static("x-goog-api-key"),
                HeaderValue::from_str(secret),
            ),
        };
        let mut value = value.map_err(|_| Error::bad("无效的密钥格式"))?;
        value.set_sensitive(true);
        h.insert(name, value);
        Ok(h)
    }
    fn sent(&self, body: &Value, feature: Unsupported) -> bool {
        match feature {
            Unsupported::Streaming => body["stream"] == true,
            Unsupported::Thinking => {
                body.get("thinking").is_some() || body.get("reasoning_effort").is_some()
            }
            Unsupported::JsonObject => body.get("response_format").is_some(),
        }
    }
    fn strip(&self, body: &mut Value, feature: Unsupported) {
        let map = body.as_object_mut().expect("protocol request object");
        match feature {
            Unsupported::Streaming => {
                map.insert("stream".into(), Value::Bool(false));
            }
            Unsupported::Thinking => {
                map.remove("thinking");
                map.remove("reasoning_effort");
            }
            Unsupported::JsonObject => {
                map.remove("response_format");
            }
        }
    }
}
pub(crate) fn adapter(wire: WireProtocolKind) -> &'static dyn WireProtocol {
    match wire {
        WireProtocolKind::Chat => &openai_chat::Chat,
        WireProtocolKind::Messages => &anthropic::Messages,
    }
}

#[derive(Default)]
pub(crate) struct Output {
    pub text: String,
    pub thinking: usize,
    pub stop: bool,
    pub done: bool,
}
impl Output {
    fn visible(&mut self, value: &Value) {
        if let Some(s) = value.as_str() {
            self.text.push_str(s)
        } else if let Some(parts) = value.as_array() {
            for part in parts {
                if matches!(
                    part["type"].as_str(),
                    None | Some("text") | Some("output_text")
                ) && let Some(s) = part["text"].as_str()
                {
                    self.text.push_str(s);
                }
            }
        }
    }
    fn finish(&mut self, reason: &Value) -> Result<()> {
        complete(reason.as_str().unwrap_or_default())?;
        self.stop = true;
        Ok(())
    }
}
pub(crate) fn upstream_error() -> Error {
    Error::unavailable("模型在生成期间返回错误，已保留已完成的部分")
}
pub(crate) fn parse(data: &str) -> Result<Value> {
    let value: Value = serde_json::from_str(data)
        .map_err(|_| Error::invalid("模型返回了无法读取的数据，请检查接口兼容性"))?;
    if value.get("error").is_some_and(|v| !v.is_null()) || value["type"] == "error" {
        return Err(upstream_error());
    }
    Ok(value)
}
pub fn complete(reason: &str) -> Result<()> {
    match reason {
        "stop" | "end_turn" => Ok(()),
        "length" | "max_tokens" => Err(Error::invalid(
            "模型已达到输出长度限制，请减少单次解析内容或调整模型上限",
        )
        .with_split()),
        "content_filter" => Err(Error::invalid(
            "模型的内容策略阻止了本次请求，请核对文件或更换模型",
        )),
        _ => Err(Error::batch("模型响应提前结束，未收到完整结果")),
    }
}
