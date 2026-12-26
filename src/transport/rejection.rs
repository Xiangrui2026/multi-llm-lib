//! Inspect only bounded diagnostics. Never propagate the raw upstream body.
use super::*;
const LIMIT: usize = 16 * 1024;

pub(super) async fn classify(
    mut res: reqwest::Response,
    wire: &dyn WireProtocol,
    body: &Value,
    idle: Duration,
) -> Result<Error> {
    let code = res.status().as_u16();
    let mut err = generic(code);
    if matches!(code, 400 | 422 | 501) && res.content_length().is_none_or(|n| n <= LIMIT as u64) {
        let mut bytes = Vec::new();
        while let Some(chunk) = read(res.chunk(), idle).await? {
            if chunk.len() > LIMIT - bytes.len() {
                bytes.clear();
                break;
            }
            bytes.extend_from_slice(&chunk);
        }
        if let Ok(msg) = std::str::from_utf8(&bytes)
            && let Some(specific) = identify(msg, wire, body)
        {
            err = specific;
        }
    }
    err.kind = Kind::Http(code);
    Ok(err)
}

fn identify(msg: &str, wire: &dyn WireProtocol, body: &Value) -> Option<Error> {
    // Avoid matching a complete echoed request, e.g. its stream:true field.
    let diagnostic = serde_json::from_str::<Value>(msg).ok();
    let diagnostic_text = match &diagnostic {
        Some(root @ Value::Object(map)) => {
            let value = map.get("error").unwrap_or(root);
            if let Some(s) = value.as_str() {
                s.to_owned()
            } else {
                ["message", "param", "code", "type", "detail", "field"]
                    .iter()
                    .filter_map(|k| value[k].as_str())
                    .collect::<Vec<_>>()
                    .join(" ")
            }
        }
        _ => msg.to_owned(),
    };
    let msg = diagnostic_text.trim().to_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| msg.contains(w));
    if has(&[
        "context_length_exceeded",
        "max_context_length",
        "image count",
        "too many input tokens",
        "payload_too_large",
        "request entity too large",
        "image size limit",
        "context length",
        "too many tokens",
        "too many images",
        "maximum context",
        "context window",
        "prompt is too long",
        "input too long",
        "payload too large",
        "request too large",
        "image too large",
        "image limit",
        "上下文过长",
        "图片过多",
        "图片过大",
        "请求体过大",
    ]) {
        return Some(Error::bad("模型上下文或图片数量超过上限，请核对模型容量").with_split());
    }
    let word = |words: &[&str]| {
        msg.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|w| words.contains(&w))
    };
    let thinking = word(&[
        "reasoning_effort",
        "thinking",
        "budget_tokens",
        "enable_thinking",
        "reasoning",
    ]) || has(&["思考", "推理强度"]);
    let json =
        word(&["response_format", "json_object"]) || has(&["structured output", "结构化输出"]);
    let streaming = word(&["stream", "streaming"]) || has(&["流式"]);
    // A generic error about an upstream connection, an echoed request or
    // multiple unrelated features is insufficient evidence for a new POST.
    if [thinking, json, streaming]
        .into_iter()
        .filter(|v| *v)
        .count()
        != 1
        || has(&[
            "invalid api key",
            "invalid model",
            "connection reset",
            "timed out",
            "already accepted",
        ])
    {
        return None;
    }
    if !has(&[
        "unsupported",
        "not supported",
        "not_support",
        "not_implemented",
        "not a valid",
        "not permitted",
        "extra_forbidden",
        "not support",
        "doesn't support",
        "not implemented",
        "not allowed",
        "unrecognized",
        "unknown",
        "unexpected",
        "invalid parameter",
        "invalid value",
        "invalid field",
        "invalid argument",
        "invalid_parameter",
        "not available",
        "forbidden",
        "must be false",
        "must be disabled",
        "not accept",
        "not enabled",
        "不支持",
        "无效",
        "未知",
        "不允许",
        "未开启",
        "未启用",
    ]) && !matches!(
        msg.trim(),
        "reasoning_effort"
            | "thinking"
            | "budget_tokens"
            | "enable_thinking"
            | "response_format"
            | "json_object"
            | "stream"
            | "streaming"
            | "流式"
    ) {
        return None;
    }
    let (feature, reason) = if thinking {
        (
            Unsupported::Thinking,
            "接口不支持所选思考强度，请调整思考设置或切换模型",
        )
    } else if json {
        (
            Unsupported::JsonObject,
            "接口不支持 JSON 对象格式，请检查模型配置",
        )
    } else if streaming {
        (
            Unsupported::Streaming,
            "接口拒绝流式请求，请联系管理员启用 Chat Completions 流式输出或切换模型",
        )
    } else {
        return None;
    };
    if !wire.sent(body, feature) {
        return None;
    }
    let mut err = Error::bad(reason);
    err.unsupported = Some(feature);
    Some(err)
}

fn generic(code: u16) -> Error {
    match code {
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
