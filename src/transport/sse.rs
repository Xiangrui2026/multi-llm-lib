//! Incremental SSE framing. Protocol adapters see complete data frames only.
use crate::{
    Error, Event, Received, Result,
    protocol::{self, Output, WireProtocol},
};
use std::{future::Future, time::Duration};

const MAX_TEXT: usize = 4 * 1024 * 1024;
const MAX_WIRE: usize = 32 * 1024 * 1024;

struct Decoder {
    protocol: &'static dyn WireProtocol,
    strict: bool,
    json_only: bool,
    wire: usize,
    buffer: Vec<u8>,
    scanned: usize,
    event: Vec<u8>,
    output: Output,
    is_sse: Option<bool>,
}
fn size_ok(ok: bool, msg: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::invalid(msg).with_split())
    }
}
impl Decoder {
    fn new(protocol: &'static dyn WireProtocol, strict: bool, json_only: bool) -> Self {
        Self {
            protocol,
            strict,
            json_only,
            wire: 0,
            buffer: vec![],
            scanned: 0,
            event: vec![],
            output: Output::default(),
            is_sse: None,
        }
    }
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
            // The UTF-8 BOM itself may span several reads.
            chunk = &chunk[start..];
            let stream = !matches!(chunk[0], b'{' | b'[');
            if (!stream && self.strict && !self.json_only) || (stream && self.json_only) {
                return Err(Error::invalid("模型返回的响应格式与请求不符"));
            }
            self.is_sse = Some(stream);
        }
        self.buffer.extend_from_slice(chunk);
        if self.is_sse == Some(false) {
            return size_ok(self.buffer.len() <= MAX_TEXT, "模型响应过长");
        }
        let limit = if self.strict { 512_000 } else { MAX_TEXT };
        let mut start = 0;
        // Never rescan a partial line when a large frame trickles in byte by byte.
        for end in self.scanned..self.buffer.len() {
            if self.buffer[end] != b'\n' {
                continue;
            }
            let line = &self.buffer[start..end];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let line = line.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(line);
            size_ok(line.len() <= limit, "模型的单条流式消息过长")?;
            if line.is_empty() {
                self.process()?;
            } else if let Some(data) = line.strip_prefix(b"data:") {
                if !self.event.is_empty() {
                    self.event.push(b'\n');
                }
                self.event
                    .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                size_ok(self.event.len() <= limit, "模型的单条流式消息过长")?;
            } else if let Some(name) = line.strip_prefix(b"event:")
                && name.trim_ascii() == b"error"
            {
                return Err(protocol::upstream_error());
            }
            start = end + 1;
            if self.output.done {
                break;
            }
        }
        self.buffer.drain(..start);
        self.scanned = self.buffer.len();
        size_ok(
            self.buffer.len() + self.event.len() <= limit,
            "模型的单条流式消息过长",
        )
    }
    fn process(&mut self) -> Result<()> {
        if self.event.is_empty() || self.output.done {
            return Ok(());
        }
        let input = std::mem::take(&mut self.event);
        let data = std::str::from_utf8(&input)
            .map_err(|_| Error::invalid("模型流式数据编码无效"))?
            .trim();
        if !data.is_empty() {
            self.protocol.frame(data, &mut self.output)?;
            self.check_length()?;
        }
        Ok(())
    }
    fn check_length(&self) -> Result<()> {
        size_ok(
            self.output.text.len() <= if self.strict { 100_000 } else { MAX_TEXT },
            "模型输出超过限制",
        )
    }
    fn finish(&mut self) -> Result<()> {
        if self.is_sse == Some(true) {
            if !self.output.done {
                self.push(b"\n\n")?;
            }
            if !self.protocol.finished(&self.output, !self.strict) {
                return Err(Error::batch("模型流式响应中断，未收到结束标记"));
            }
        } else {
            let data = std::str::from_utf8(&self.buffer)
                .map_err(|_| Error::invalid("模型未返回可用的 JSON 数据"))?;
            self.protocol
                .json(&protocol::parse(data)?, &mut self.output)?;
            self.check_length()?;
        }
        if self.output.text.trim().is_empty() {
            return Err(Error::invalid("模型返回空内容"));
        }
        Ok(())
    }
}

// Hold back only a suffix that could still become a credential. The prefix
// table keeps the scan linear even if the secret or output is highly repetitive.
struct Progress<'a> {
    secret: &'a [u8],
    prefix: Vec<usize>,
    matched: usize,
    scanned: usize,
    visible: usize,
    thinking: usize,
}
impl<'a> Progress<'a> {
    fn new(secret: &'a str) -> Self {
        let secret = if secret.len() >= 8 {
            secret.as_bytes()
        } else {
            &[]
        };
        let mut prefix = vec![0; secret.len()];
        for i in 1..secret.len() {
            let mut j = prefix[i - 1];
            while j > 0 && secret[j] != secret[i] {
                j = prefix[j - 1];
            }
            if secret[i] == secret[j] {
                j += 1;
            }
            prefix[i] = j;
        }
        Self {
            secret,
            prefix,
            matched: 0,
            scanned: 0,
            visible: 0,
            thinking: 0,
        }
    }
    async fn emit<F, Fut>(&mut self, out: &Output, final_chunk: bool, notify: &mut F) -> Result<()>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = ()>,
    {
        if !self.secret.is_empty() {
            for &byte in &out.text.as_bytes()[self.scanned..] {
                while self.matched > 0 && self.secret[self.matched] != byte {
                    self.matched = self.prefix[self.matched - 1];
                }
                if self.secret[self.matched] == byte {
                    self.matched += 1;
                }
                if self.matched == self.secret.len() {
                    return Err(Error::invalid("模型输出包含密钥，已拦截"));
                }
            }
        }
        self.scanned = out.text.len();
        if out.thinking > self.thinking {
            self.thinking = out.thinking;
            notify(Event::Thinking {
                bytes: self.thinking,
            })
            .await;
        }
        let end = if final_chunk {
            self.scanned
        } else {
            self.scanned - self.matched
        };
        if end > self.visible {
            notify(Event::Receiving {
                bytes: end,
                delta: out.text[self.visible..end].to_owned(),
            })
            .await;
            self.visible = end;
        }
        Ok(())
    }
}

pub(super) async fn receive<F, Fut>(
    mut res: reqwest::Response,
    protocol: &'static dyn WireProtocol,
    strict: bool,
    json_only: bool,
    secret: &str,
    idle: Duration,
    notify: &mut F,
) -> Result<Received>
where
    F: FnMut(Event) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut d = Decoder::new(protocol, strict, json_only);
    let mut progress = Progress::new(secret);
    while let Some(chunk) = super::read(res.chunk(), idle).await? {
        d.push(&chunk)?;
        progress.emit(&d.output, false, notify).await?;
        if d.output.done {
            break;
        }
    }
    d.finish()?;
    progress.emit(&d.output, true, notify).await?;
    let streamed = d.is_sse == Some(true);
    let text = d.output.text;
    notify(Event::Received {
        bytes: text.len(),
        streamed,
    })
    .await;
    Ok(Received {
        text,
        streamed,
        degraded: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::WireProtocolKind::{Chat, Messages};
    fn chat() -> Decoder {
        Decoder::new(protocol::adapter(Chat), false, false)
    }
    fn messages() -> Decoder {
        Decoder::new(protocol::adapter(Messages), false, false)
    }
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
            let mut d = chat();
            for chunk in input.as_bytes().chunks(n) {
                d.push(chunk).unwrap();
            }
            d.finish().unwrap();
            assert_eq!(d.output.text, "{\"text\":\"化学\"}");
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
            let mut decoder = chat();
            for chunk in event.as_bytes().chunks(n) {
                decoder.push(chunk).unwrap();
            }
            decoder.finish().unwrap();
            assert_eq!(decoder.output.text, expected);
        }
    }
    #[test]
    fn anthropic_text_blocks_require_valid_completion() {
        let mut d = messages();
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
        d.finish().unwrap();
        assert_eq!(d.output.text, "公式");
        let mut d = messages();
        d.push(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n").unwrap();
        assert!(d.finish().is_err());
    }
    #[test]
    fn rejects_partial_and_accepts_json_fallback() {
        let mut partial = chat();
        partial
            .push(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
            .unwrap();
        assert!(partial.finish().is_err());
        let mut done = chat();
        done.push(
            b"  {\"choices\":[{\"message\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}",
        )
        .unwrap();
        done.finish().unwrap();
        assert_eq!(done.output.text, "ok");
        let mut limit = chat();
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
                ..chat()
            };
            assert!(d.push(partial.as_bytes()).and_then(|_| d.finish()).is_err());
        }
    }
}
