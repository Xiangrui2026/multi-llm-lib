//! Decode OpenAI-compatible and Anthropic Messages SSE without storing or logging private reasoning,
//! request bodies, upstream diagnostics or credentials. JSON-only gateways
//! may ignore stream=true, so both encodings are accepted.
use crate::error::{Error, Result, check};
use serde_json::Value;
use std::future::Future;
const MAX_TEXT: usize = 4 * 1024 * 1024;
const MAX_WIRE: usize = 32 * 1024 * 1024;

pub(crate) fn transport(e: reqwest::Error) -> Error {
    if e.is_timeout() {
        Error::batch("模型响应超时，请检查网关超时设置或换用响应更快的模型")
    } else if e.is_connect() {
        Error::unavailable("无法连接模型服务，请核对地址和网络")
    } else {
        Error::batch("读取模型响应时连接中断")
    }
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
fn invalid() -> Error {
    Error::unavailable("模型返回了无法读取的流式数据，请检查 Chat Completions 兼容性")
}
fn extract(value: &Value, out: &mut String) {
    if let Some(s) = value.as_str() {
        out.push_str(s)
    } else if let Some(parts) = value.as_array() {
        for p in parts {
            if let Some(s) = p.get("text").and_then(Value::as_str) {
                out.push_str(s)
            }
        }
    }
}

#[derive(Default)]
struct Decoder {
    anthropic: bool,
    strict: bool,
    wire: usize,
    buffer: Vec<u8>,
    scanned: usize,
    event: Vec<u8>,
    content: String,
    stop: bool,
    done: bool,
    is_sse: Option<bool>,
}
fn size_ok(ok: bool, msg: &str) -> Result<()> {
    check(ok, msg).map_err(Error::with_split)
}
impl Decoder {
    fn push(&mut self, mut chunk: &[u8]) -> Result<()> {
        self.wire += chunk.len();
        size_ok(
            self.wire <= if self.strict { 16_000_000 } else { MAX_WIRE },
            "模型响应过大，请减少单次输入",
        )?;
        if self.is_sse.is_none() {
            let Some(start) = chunk
                .iter()
                .position(|b| !b.is_ascii_whitespace() && !matches!(b, 0xef | 0xbb | 0xbf))
            else {
                return Ok(());
            };
            // A gateway may split its UTF-8 BOM across several reads.
            chunk = &chunk[start..];
            self.is_sse = Some(!matches!(chunk[0], b'{' | b'['));
        }
        self.buffer.extend_from_slice(chunk);
        if self.is_sse == Some(false) {
            if self.strict {
                return Err(invalid());
            }
            return size_ok(self.buffer.len() <= MAX_TEXT, "模型响应过长");
        }
        let mut start = 0;
        // A large event can arrive one byte at a time. Do not rescan a partial line.
        for end in self.scanned..self.buffer.len() {
            if self.buffer[end] != b'\n' {
                continue;
            }
            let line = self.buffer[start..end]
                .strip_suffix(b"\r")
                .unwrap_or(&self.buffer[start..end]);
            let line = line.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(line);
            if line.is_empty() {
                self.process()?;
            } else if let Some(data) = line.strip_prefix(b"data:") {
                let data = data.strip_prefix(b" ").unwrap_or(data);
                if !self.event.is_empty() {
                    self.event.push(b'\n');
                }
                self.event.extend_from_slice(data);
            }
            start = end + 1;
            if self.done {
                break;
            }
        }
        self.buffer.drain(..start);
        self.scanned = self.buffer.len();
        size_ok(
            self.buffer.len() + self.event.len() <= if self.strict { 512_000 } else { MAX_TEXT },
            "模型的单条流式消息过长",
        )
    }
    fn process(&mut self) -> Result<()> {
        if self.event.is_empty() || self.done {
            return Ok(());
        }
        let input = std::mem::take(&mut self.event);
        if self.strict && input.len() > 512_000 {
            return Err(invalid());
        }
        let line = std::str::from_utf8(&input).map_err(|_| invalid())?.trim();
        if !self.anthropic && line == "[DONE]" {
            self.done = true;
            return Ok(());
        }
        if line.is_empty() {
            return Ok(());
        }
        let value: Value = serde_json::from_str(line).map_err(|_| invalid())?;
        if value.get("error").is_some_and(|err| !err.is_null()) {
            return Err(Error::unavailable(
                "模型在生成期间返回错误，已保留已完成的部分",
            ));
        }
        if self.anthropic {
            match value["type"].as_str().unwrap_or_default() {
                "content_block_start" if value["content_block"]["type"] == "text" => {
                    extract(&value["content_block"]["text"], &mut self.content)
                }
                "content_block_delta" if value["delta"]["type"] == "text_delta" => {
                    extract(&value["delta"]["text"], &mut self.content)
                }
                "message_delta" => {
                    if let Some(reason) = value["delta"]["stop_reason"].as_str() {
                        complete(reason)?;
                        self.stop = true
                    }
                }
                "message_stop" => self.done = true,
                "error" => return Err(Error::batch("模型流式响应中断，请重新处理当前步骤")),
                _ => {}
            }
            return self.check_length();
        }
        let Some(choice) = value["choices"].as_array().and_then(|c| c.first()) else {
            return Ok(());
        };
        if !self.stop {
            if choice["delta"]["content"].is_null() {
                extract(&choice["message"]["content"], &mut self.content)
            } else {
                extract(&choice["delta"]["content"], &mut self.content)
            }
        }
        self.check_length()?;
        if let Some(reason) = choice["finish_reason"].as_str().filter(|s| !s.is_empty()) {
            complete(reason)?;
            self.stop = true;
        }
        Ok(())
    }
    fn check_length(&self) -> Result<()> {
        if self.strict && self.content.len() > 100_000 {
            return Err(Error::invalid("模型输出超过限制").with_split());
        }
        size_ok(self.content.len() <= MAX_TEXT, "模型输出超过限制")
    }
    fn finish(mut self) -> Result<String> {
        if self.is_sse == Some(true) {
            if !self.done {
                self.push(b"\n\n")?;
            }
            if (self.anthropic && !self.stop)
                || (!self.done && (self.anthropic || self.strict || !self.stop))
            {
                return Err(Error::batch("模型流式响应中断，未收到结束标记"));
            }
        } else {
            if self.strict {
                return Err(invalid());
            }
            let bytes = self
                .buffer
                .strip_prefix(&[0xef, 0xbb, 0xbf])
                .unwrap_or(&self.buffer);
            let value: Value = serde_json::from_slice(bytes)
                .map_err(|_| Error::unavailable("模型未返回可用的 JSON 数据"))?;
            if self.anthropic {
                complete(value["stop_reason"].as_str().unwrap_or_default())?;
                extract(&value["content"], &mut self.content);
            } else {
                let choice = &value["choices"][0];
                complete(choice["finish_reason"].as_str().unwrap_or_default())?;
                extract(&choice["message"]["content"], &mut self.content);
            }
        }
        if self.content.trim().is_empty() {
            if self.strict {
                return Err(Error::invalid("模型返回空内容"));
            }
            return Err(Error::unavailable(
                "模型返回空内容，请检查服务商是否支持图文输入与标准输出",
            ));
        }
        Ok(self.content)
    }
}
/// The wire format is reported separately so a gateway ignoring stream=true
/// cannot pass an administrator's streaming capability check unnoticed.
#[non_exhaustive]
pub struct Received {
    pub text: String,
    pub streamed: bool,
}
/// Text only. Private reasoning and tool deltas never enter this channel.
#[derive(Debug)]
#[non_exhaustive]
pub enum Event {
    Waiting,
    Receiving { bytes: usize, delta: String },
    Received { bytes: usize, streamed: bool },
}

pub(crate) async fn receive<F, Fut>(
    mut res: reqwest::Response,
    anthropic: bool,
    strict: bool,
    mut notify: F,
) -> Result<Received>
where
    F: FnMut(Event) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut d = Decoder {
        anthropic,
        strict,
        ..Default::default()
    };
    while let Some(chunk) = res.chunk().await.map_err(transport)? {
        let start = d.content.len();
        d.push(&chunk)?;
        if d.is_sse == Some(true) {
            notify(Event::Receiving {
                bytes: d.content.len(),
                delta: d.content[start..].to_owned(),
            })
            .await;
        }
        if d.done || (!d.strict && !d.anthropic && d.stop) {
            break;
        }
    }
    let streamed = d.is_sse == Some(true);
    let text = d.finish()?;
    notify(Event::Received {
        bytes: text.len(),
        streamed,
    })
    .await;
    Ok(Received { text, streamed })
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn fragmented_stream() {
        let input = concat!(
            ": ping\r\n\r\n",
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"discard\"}}]}\r\n\r\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"{\\\"text\\\":\\\"化\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"学\\\"}\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"choices\":[]}\n\ndata: [DONE]\n\n"
        );
        for n in 1..=input.len() {
            let mut d = Decoder::default();
            for chunk in input.as_bytes().chunks(n) {
                d.push(chunk).unwrap();
            }
            assert_eq!(d.finish().unwrap(), "{\"text\":\"化学\"}");
        }
    }
    #[test]
    fn fragmented_bom_and_long_utf8_events() {
        let expected = "化学结构式".repeat(4000);
        let event = format!(
            "\u{feff}  data: {}\r\n\r\n",
            json!({"choices":[{"delta":{"content":&expected},"finish_reason":"stop"}]})
        );
        for n in [1, 2, 3, 13, 129, 8192] {
            let mut decoder = Decoder::default();
            for chunk in event.as_bytes().chunks(n) {
                decoder.push(chunk).unwrap();
            }
            assert_eq!(decoder.finish().unwrap(), expected);
        }
    }
    #[test]
    fn anthropic_text_blocks_require_valid_completion() {
        let mut d = Decoder {
            anthropic: true,
            ..Default::default()
        };
        let stream = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
            "data: {\"type\":\"ping\"}\n\n",
            "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"ignored\"}}\n\n",
            "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"公式\"}}\n\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        for bytes in stream.as_bytes().chunks(2) {
            d.push(bytes).unwrap()
        }
        assert_eq!(d.finish().unwrap(), "公式");
        let mut d = Decoder {
            anthropic: true,
            ..Default::default()
        };
        d.push(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n").unwrap();
        assert!(d.finish().is_err());
    }
    #[test]
    fn rejects_partial_and_accepts_json_fallback() {
        let mut partial = Decoder::default();
        partial
            .push(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
            .unwrap();
        assert!(partial.finish().is_err());
        let mut done = Decoder::default();
        done.push(
            b"  {\"choices\":[{\"message\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}",
        )
        .unwrap();
        assert_eq!(done.finish().unwrap(), "ok");
        let mut limit = Decoder::default();
        assert!(
            limit
                .push(b"data: {\"choices\":[{\"finish_reason\":\"length\"}]}\n\n")
                .unwrap_err()
                .message
                .contains("长度")
        );
    }

    #[test]
    fn strict_requires_stream_terminator_and_rejects_plain_json() {
        for partial in [
            r#"{"choices":[{"message":{"content":"hi"},"finish_reason":"stop"}]}"#,
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"error\":{\"message\":\"failed\"}}\n\ndata: [DONE]\n\n",
        ] {
            let mut d = Decoder {
                strict: true,
                ..Default::default()
            };
            assert!(d.push(partial.as_bytes()).and_then(|_| d.finish()).is_err());
        }
    }
}
