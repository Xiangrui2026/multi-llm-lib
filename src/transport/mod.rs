pub mod endpoints;
mod rejection;
mod sse;

use crate::{
    Error, Event, Input, Kind, Options, Received, Result, Unsupported,
    protocol::{WireProtocol, adapter},
    provider::{ProviderSpec, preset},
};
use reqwest::header;
use serde_json::Value;
use std::{future::Future, time::Duration};
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout, timeout_at},
};

/// One endpoint and credential pair. Never share a model across accounts.
pub struct Model {
    spec: ProviderSpec,
    endpoint: String,
    model: String,
    secret: String,
    strict_dns: bool,
    batch_timeouts: bool,
    client: OnceCell<reqwest::Client>,
}
impl Model {
    /// Built-ins accept an empty base. Gateways require a public HTTPS endpoint.
    pub fn new(
        provider: &str,
        model: impl Into<String>,
        secret: impl Into<String>,
        base: &str,
    ) -> Result<Self> {
        let model = model.into();
        let secret = secret.into();
        if model.trim().is_empty() || model.chars().any(char::is_control) {
            return Err(Error::bad("请填写模型名称"));
        }
        if secret.trim().is_empty() || secret.chars().any(char::is_control) {
            return Err(Error::bad("无效的密钥格式"));
        }
        let spec = preset(provider)?;
        let endpoint = if spec.allow_custom_base {
            endpoints::normalize(provider, base)?
        } else {
            if !base.is_empty() {
                return Err(Error::bad("内置服务商不能自定义地址"));
            }
            spec.default_endpoint
                .ok_or_else(|| Error::bad("服务地址未配置"))?
                .to_owned()
        };
        Ok(Self {
            spec,
            endpoint,
            model,
            secret,
            strict_dns: spec.strict_dns,
            batch_timeouts: spec.batch_timeouts,
            client: OnceCell::new(),
        })
    }
    /// For built-ins only. Caller-supplied clients must disable redirects, retries
    /// and proxies. Their own (possibly shorter) read timeout still applies.
    pub fn with_builtin_pool(mut self, client: reqwest::Client) -> Self {
        if !self.spec.allow_custom_base {
            self.client = OnceCell::new_with(Some(client));
        }
        self
    }
    /// Select longer deadlines without changing DNS validation.
    pub fn batch_timeouts(mut self) -> Self {
        self.batch_timeouts = true;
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
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
        ));
        self
    }

    /// Preview a valid request without credentials. Invalid configurations yield JSON null.
    pub fn payload(&self, system: &str, input: Input, options: &Options) -> Value {
        self.try_payload(system, input, options)
            .unwrap_or(Value::Null)
    }
    pub fn try_payload(&self, system: &str, input: Input, options: &Options) -> Result<Value> {
        if options.max_tokens == Some(0) {
            return Err(Error::bad("最大输出 token 数必须为正数"));
        }
        adapter(self.spec.wire).encode(self.spec, &self.model, system, input, options)
    }
    pub async fn complete(
        &self,
        system: &str,
        input: Input,
        options: &Options,
    ) -> Result<Received> {
        self.send(system, input, options, |_| async {}).await
    }
    /// Wait for each callback before reading further data. Only an explicit,
    /// deterministic feature rejection can cause another POST.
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
        let total = options
            .timeout
            .unwrap_or(Duration::from_secs(if self.batch_timeouts {
                1200
            } else {
                210
            }));
        let idle = options
            .idle
            .unwrap_or(Duration::from_secs(if self.batch_timeouts {
                320
            } else {
                75
            }))
            .min(total);
        let deadline = Instant::now()
            .checked_add(total)
            .ok_or_else(|| Error::bad("超时设置无效"))?;
        if idle.is_zero() {
            return Err(timed_out());
        }
        timeout_at(deadline, async {
            let wire = adapter(self.spec.wire);
            let mut body = self.try_payload(system, input, options)?;
            let headers = wire.headers(self.spec.auth, &self.secret)?;
            let client = self
                .client
                .get_or_try_init(|| {
                    endpoints::client(
                        if self.spec.allow_custom_base {
                            &self.endpoint
                        } else {
                            ""
                        },
                        self.strict_dns,
                        self.batch_timeouts,
                    )
                })
                .await?;
            let mut degraded = Vec::new();
            notify(Event::Waiting).await;
            loop {
                let stream = wire.sent(&body, Unsupported::Streaming);
                let accept = match (stream, options.compatibility) {
                    (false, _) => "application/json",
                    (true, true) => "text/event-stream, application/json",
                    (true, false) => "text/event-stream",
                };
                let mut req = client
                    .post(&self.endpoint)
                    .headers(headers.clone())
                    .header(header::ACCEPT, accept)
                    .json(&body);
                if stream {
                    req = req.header(header::CACHE_CONTROL, "no-cache");
                }
                // Synchronous encoding and callbacks may exhaust the deadline
                // even if the outer timer has not yet been polled.
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(timed_out());
                }
                let res = read(req.timeout(remaining).send(), idle).await?;
                if res.status().is_success() {
                    let mut received = sse::receive(
                        res,
                        wire,
                        !options.compatibility,
                        !stream,
                        &self.secret,
                        idle,
                        &mut notify,
                    )
                    .await?;
                    received.degraded = degraded;
                    return Ok(received);
                }
                let err = rejection::classify(res, wire, &body, idle).await?;
                let Some(feature) = err.unsupported() else {
                    return Err(err);
                };
                if !options.fallback.allows(feature)
                    || degraded.contains(&feature)
                    || degraded.len() >= 3
                {
                    return Err(err);
                }
                if Instant::now() >= deadline {
                    return Err(timed_out());
                }
                degraded.push(feature);
                notify(Event::Degraded { feature }).await;
                wire.strip(&mut body, feature);
            }
        })
        .await
        .map_err(|_| timed_out())?
    }
}

fn timed_out() -> Error {
    Error::batch("模型响应超时，请检查网关超时设置或换用响应更快的模型")
}
async fn read<T>(request: impl Future<Output = reqwest::Result<T>>, idle: Duration) -> Result<T> {
    timeout(idle, request)
        .await
        .map_err(|_| timed_out())?
        .map_err(|e| {
            if e.is_timeout() {
                timed_out()
            } else if e.is_connect() {
                Error::unavailable("无法连接模型服务，请核对地址和网络")
            } else {
                Error::batch("读取模型响应时连接中断")
            }
        })
}
