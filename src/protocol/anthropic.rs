use super::*;
use crate::{Thinking, types::Part};
use serde_json::json;

pub(super) struct Messages;
impl WireProtocol for Messages {
    fn encode(
        &self,
        _: ProviderSpec,
        model: &str,
        system: &str,
        input: Input,
        options: &Options,
    ) -> Result<Value> {
        let max = options.max_tokens.unwrap_or(16384);
        let mut body = json!({"model":model,"stream":true,"max_tokens":max,"system":system,"messages":[{"role":"user","content":null}]});
        let budget = match options.thinking {
            Thinking::Default => None,
            Thinking::Off => {
                body["thinking"] = json!({"type":"disabled"});
                None
            }
            Thinking::Low => Some(1024),
            Thinking::Medium => Some(4096),
            Thinking::High => Some(8192),
            Thinking::Budget(n) => Some(n),
        };
        if let Some(n) = budget {
            if n < 1024 || n >= max {
                return Err(Error::bad("思考预算须至少为 1024 且小于最大输出 token 数"));
            }
            body["thinking"] = json!({"type":"enabled","budget_tokens":n});
        }
        body["messages"][0]["content"]=Value::Array(input.0.into_iter().map(|part|match part {
            Part::Text(text)=>json!({"type":"text","text":text}),
            Part::Image{media_type,base64}=>json!({"type":"image","source":{"type":"base64","media_type":media_type,"data":base64}}),
        }).collect());
        Ok(body)
    }
    fn frame(&self, data: &str, out: &mut Output) -> Result<()> {
        let value = parse(data)?;
        let delta = &value["delta"];
        match value["type"].as_str().unwrap_or_default() {
            "content_block_start" if value["content_block"]["type"] == "text" => {
                out.visible(&value["content_block"]["text"])
            }
            "content_block_delta" if delta["type"] == "text_delta" => out.visible(&delta["text"]),
            "content_block_delta" if delta["type"] == "thinking_delta" => {
                out.thinking += delta["thinking"].as_str().map_or(0, str::len)
            }
            "message_delta" if !delta["stop_reason"].is_null() => {
                out.finish(&delta["stop_reason"])?
            }
            "message_stop" => out.done = true,
            _ => {}
        }
        Ok(())
    }
    fn json(&self, value: &Value, out: &mut Output) -> Result<()> {
        out.finish(&value["stop_reason"])?;
        out.visible(&value["content"]);
        Ok(())
    }
    fn finished(&self, out: &Output, compatible: bool) -> bool {
        out.stop && (out.done || compatible)
    }
}
