use super::*;
use crate::{Thinking, provider::ThinkingDialect, types::Part};
use serde_json::json;

pub(super) struct Chat;

fn content(input: Input) -> Value {
    let mut parts = input.0;
    if let [Part::Text(text)] = parts.as_mut_slice() {
        return Value::String(std::mem::take(text));
    }
    let encode = |part| match part {
        Part::Text(text) => json!({"type":"text","text":text}),
        Part::Image { media_type, base64 } => {
            let url = format!("data:{media_type};base64,{base64}");
            json!({"type":"image_url","image_url":{"url":url}})
        }
    };
    Value::Array(parts.into_iter().map(encode).collect())
}

impl WireProtocol for Chat {
    fn encode(
        &self,
        spec: ProviderSpec,
        model: &str,
        system: &str,
        input: Input,
        options: &Options,
    ) -> Result<Value> {
        let mut body = json!({"model":model,"stream":true,"messages":[{"role":"system","content":system},{"role":"user","content":null}]});
        if let Some(n) = options.max_tokens {
            body["max_tokens"] = json!(n);
        }
        if options.json && spec.supports_json_object {
            body["response_format"] = json!({"type":"json_object"});
        }
        match (spec.thinking_dialect, options.thinking) {
            (_, Thinking::Default) => {}
            (ThinkingDialect::DeepSeekThinking, Thinking::Off) if options.json => {
                body["reasoning_effort"] = json!("none")
            }
            (ThinkingDialect::DeepSeekThinking, Thinking::Off) => {
                body["thinking"] = json!({"type":"disabled"})
            }
            (ThinkingDialect::DeepSeekThinking, _) => {
                if options.json {
                    return Err(Error::bad("DeepSeek 开启思考时无法同时强制 JSON 格式"));
                }
                body["thinking"] = json!({"type":"enabled"});
            }
            (_, Thinking::Budget(_)) => return Err(Error::bad("该服务商不支持指定思考预算")),
            (_, Thinking::Off) => body["reasoning_effort"] = json!("none"),
            (_, level) => body["reasoning_effort"] = json!(level),
        }
        body["messages"][1]["content"] = content(input);
        Ok(body)
    }
    fn frame(&self, data: &str, out: &mut Output) -> Result<()> {
        if data == "[DONE]" {
            out.done = true;
            return Ok(());
        }
        let value = parse(data)?;
        let choice = &value["choices"][0];
        if !out.stop {
            let delta = &choice["delta"];
            for key in ["reasoning_content", "reasoning"] {
                out.thinking += delta[key].as_str().map_or(0, str::len);
            }
            if delta["content"].is_null() {
                out.visible(&choice["message"]["content"]);
            } else {
                out.visible(&delta["content"]);
            }
        }
        if choice["finish_reason"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
        {
            out.finish(&choice["finish_reason"])?;
        }
        Ok(())
    }
    fn json(&self, value: &Value, out: &mut Output) -> Result<()> {
        let choice = &value["choices"][0];
        out.finish(&choice["finish_reason"])?;
        out.visible(&choice["message"]["content"]);
        Ok(())
    }
    fn finished(&self, out: &Output, compatible: bool) -> bool {
        out.done || (compatible && out.stop)
    }
}
