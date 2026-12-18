use crate::{Error, Event, Kind, Received, Result, endpoints, stream};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::header;
use serde_json::{Value, json};
use std::{future::Future, time::Duration};
use tokio::sync::OnceCell;

#[derive(PartialEq, Copy, Clone)]
enum Protocol {
    DeepSeek,
    OpenAi,
    Anthropic,
    Compatible,
}

/// An ordered sequence of text and JPEG parts. No provider-specific JSON is required.
pub struct Input(Vec<Part>);
enum Part {
    Text(String),
    Jpeg(String),
}
impl Input {
    pub fn text(value: impl Into<String>) -> Self {
        Self(vec![Part::Text(value.into())])
    }
    pub fn push_text(&mut self, text: impl Into<String>) {
        self.0.push(Part::Text(text.into()))
    }
    pub fn push_jpeg(&mut self, bytes: &[u8]) {
        self.0.push(Part::Jpeg(STANDARD.encode(bytes)))
    }
    fn encode(self, protocol: Protocol) -> Value {
        if self.0.len() == 1 && protocol != Protocol::Anthropic {
            let Some(Part::Text(text)) = self.0.into_iter().next() else {
                unreachable!()
            };
            return Value::String(text);
        }
        Value::Array(self.0.into_iter().map(|part|match part {
        Part::Text(text)=>json!({"type":"text","text":text}),
        Part::Jpeg(data) if protocol==Protocol::Anthropic=>json!({"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":data}}),
        Part::Jpeg(data)=>json!({"type":"image_url","image_url":{"url":format!("data:image/jpeg;base64,{data}")}})
    }).collect())
    }
}

/// Defaults require a complete SSE stream. Options never cause a second request.
#[derive(Default, Clone)]
pub struct Options {
    json: bool,
    compatibility: bool,
    timeout: Option<Duration>,
    max_tokens: Option<u32>,
}
impl Options {
    /// Ask built-in chat providers for a JSON object. Custom gateways keep their native defaults.
    pub fn json_object(mut self) -> Self {
        self.json = true;
        self
    }
    /// Accept a terminal stop frame or a single JSON response from gateways that ignore streaming.
    pub fn allow_gateway_response(mut self) -> Self {
        self.compatibility = true;
        self
    }
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
    pub fn max_tokens(mut self, count: u32) -> Self {
        self.max_tokens = Some(count);
        self
    }
}

/// One endpoint and credential pair. Never share a model across different accounts.
pub struct Model {
    protocol: Protocol,
    endpoint: String,
    model: String,
    secret: String,
    strict_network: bool,
    client: OnceCell<reqwest::Client>,
}
impl Model {
    /// Built-ins accept an empty base. Use "compatible" for a gateway or "custom"
    /// for an exact API base restricted to a DNS name and the standard HTTPS port.
    pub fn new(
        provider: &str,
        model: impl Into<String>,
        secret: impl Into<String>,
        base: &str,
    ) -> Result<Self> {
        let model = model.into();
        if model.trim().is_empty() || model.chars().any(char::is_control) {
            return Err(Error::bad("请填写模型名称"));
        }
        let (protocol, endpoint) = match provider {
            "deepseek" => (
                Protocol::DeepSeek,
                "https://api.deepseek.com/chat/completions".into(),
            ),
            "openai" => (
                Protocol::OpenAi,
                "https://api.openai.com/v1/chat/completions".into(),
            ),
            "anthropic" => (
                Protocol::Anthropic,
                "https://api.anthropic.com/v1/messages".into(),
            ),
            "compatible" | "custom" => {
                (Protocol::Compatible, endpoints::normalize(provider, base)?)
            }
            _ => return Err(Error::bad("不支持的服务商")),
        };
        if protocol != Protocol::Compatible && !base.is_empty() {
            return Err(Error::bad("内置服务商不能自定义地址"));
        }
        Ok(Self {
            endpoint,
            secret: secret.into(),
            model,
            protocol,
            strict_network: provider != "compatible",
            client: OnceCell::new(),
        })
    }

    /// The built-in HTTP pool can be reused by unrelated calls. Custom gateways
    /// always have their own DNS-pinned client.
    pub fn with_builtin_pool(mut self, client: reqwest::Client) -> Self {
        if self.protocol != Protocol::Compatible {
            self.client = OnceCell::new_with(Some(client))
        }
        self
    }

    /// Explicitly choose longer batch timeouts for built-in providers.
    pub fn batch_timeouts(mut self) -> Self {
        if self.protocol != Protocol::Compatible {
            self.strict_network = false
        }
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn test_server(mut self, url: reqwest::Url) -> Self {
        assert!(url.scheme() == "http" && url.host_str() == Some("127.0.0.1"));
        self.endpoint = url.to_string();
        self.client = OnceCell::new_with(Some(
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        ));
        self
    }

    /// Inspect the wire body without authorization headers. Contains private inputs.
    pub fn payload(&self, system: &str, input: Input, options: &Options) -> Value {
        let content = input.encode(self.protocol);
        if self.protocol == Protocol::Anthropic {
            return json!({"model":self.model,"stream":true,"max_tokens":options.max_tokens.unwrap_or(16384),"system":system,"messages":[{"role":"user","content":content}]});
        }
        let mut body = json!({"model":self.model,"stream":true,"messages":[{"role":"system","content":system},{"role":"user","content":null}]});
        body["messages"][1]["content"] = content;
        if let Some(n) = options.max_tokens {
            body["max_tokens"] = json!(n)
        }
        if options.json && self.protocol != Protocol::Compatible {
            body["response_format"] = json!({"type":"json_object"});
        }
        if self.protocol == Protocol::DeepSeek {
            if options.json {
                body["reasoning_effort"] = json!("none")
            } else {
                body["thinking"] = json!({"type":"disabled"})
            }
        }
        body
    }
    /// Send one request. Accumulate only after the callback completes, respecting backpressure.
    pub async fn send<F, Fut>(
        &self,
        system: &str,
        input: Input,
        options: &Options,
        mut notify: F,
    ) -> Result<Received>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = ()>,
    {
        let custom = self.protocol == Protocol::Compatible;
        let client = self
            .client
            .get_or_try_init(|| {
                endpoints::client(
                    if custom { &self.endpoint } else { "" },
                    self.strict_network,
                )
            })
            .await?;
        let accept = if options.compatibility {
            "text/event-stream, application/json"
        } else {
            "text/event-stream"
        };
        let mut req = client.post(&self.endpoint).header(header::ACCEPT, accept);
        if let Some(timeout) = options.timeout {
            req = req.timeout(timeout)
        }
        req = if self.protocol == Protocol::Anthropic {
            let mut key = header::HeaderValue::from_str(&self.secret)
                .map_err(|_| Error::bad("无效的密钥格式"))?;
            key.set_sensitive(true);
            req.header("x-api-key", key)
                .header("anthropic-version", "2023-06-01")
        } else {
            req.bearer_auth(&self.secret)
        };
        let req = req.json(&self.payload(system, input, options));
        notify(Event::Waiting).await;
        let res = req.send().await.map_err(stream::transport)?;
        if !res.status().is_success() {
            let code = res.status().as_u16();
            let mut error = http_error(res, custom).await;
            error.kind = Kind::Http(code);
            return Err(error);
        }
        stream::receive(
            res,
            self.protocol == Protocol::Anthropic,
            !options.compatibility,
            notify,
        )
        .await
    }
}

async fn http_error(mut res: reqwest::Response, custom: bool) -> Error {
    // Never silently resubmit a document without streaming. Some gateways
    // reply with a single JSON object anyway. Report that mode to the caller.
    if custom && matches!(res.status().as_u16(), 400 | 422 | 501) {
        let mut reason = Vec::new();
        while let Ok(Some(chunk)) = res.chunk().await {
            if reason.len() + chunk.len() > 16384 {
                break;
            }
            reason.extend_from_slice(&chunk);
        }
        let msg = String::from_utf8_lossy(&reason).to_lowercase();
        if [
            "context_length_exceeded",
            "context length",
            "too many tokens",
            "too many images",
            "maximum context",
            "上下文过长",
            "图片过多",
        ]
        .iter()
        .any(|k| msg.contains(k))
        {
            return Error::bad("模型上下文或图片数量超过上限，请核对模型容量").with_split();
        }
        if msg
            .split(|ch: char| !ch.is_ascii_alphanumeric())
            .any(|v| matches!(v, "stream" | "streaming"))
            || msg.contains("流式")
        {
            return Error::bad(
                "接口拒绝流式请求，请联系管理员启用 Chat Completions 流式输出或切换模型",
            );
        }
    }
    match res.status().as_u16() {
        401 | 403 => Error::bad("模型认证失败，请联系管理员检查密钥"),
        300..=399 => Error::bad("模型地址返回重定向，请直接填写最终接口地址"),
        404 => Error::bad("找不到模型或接口，请检查模型名和 Chat Completions 地址"),
        400 | 422 => Error::bad("模型拒绝输入，请核对模型名称、图片支持和上下文长度"),
        413 => Error::bad("模型请求过大，请减少输入内容").with_split(),
        402 => Error::bad("模型账户余额不足"),
        code @ (408 | 504) => Error::batch(&format!(
            "上游模型网关超时（HTTP {code}），请稍后重试或切换模型"
        )),
        429 => Error::unavailable("模型服务限流（HTTP 429），稍后重试"),
        500..=599 => Error::unavailable("模型服务暂时不可用（HTTP 5xx）"),
        _ => Error::bad("模型拒绝请求，请检查文件和模型配置"),
    }
}
