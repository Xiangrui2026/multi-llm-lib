# multi-llm-lib

A small Rust library for streaming text and images to DeepSeek, OpenAI, Anthropic Messages and OpenAI-compatible gateways. Extracted from [Maggot Judge](https://github.com/Xiangrui2026/maggot-judge) and [Personal OS](https://github.com/Xiangrui2026/personal-os).

```toml
[dependencies]
multi-llm-lib = { git = "https://github.com/Xiangrui2026/multi-llm-lib", version = "0.2" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use multi_llm_lib::{Event, Input, Model, Options};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = Model::new("openai", std::env::var("MODEL")?,
                           std::env::var("API_KEY")?, "")?;
    let output = model.send("Answer in Chinese", Input::text("What is a DOI?"),
                            &Options::default(), |event| async move {
        if let Event::Receiving { delta, .. } = event {
            print!("{delta}");
        }
    }).await?;
    assert!(output.streamed);
    Ok(())
}
```

## Integration

- Construct a separate `Model` for each provider, model name, credential and endpoint. Resolve account permissions, feature assignments and key storage in your application.
- Built-ins use `deepseek`, `openai` or `anthropic` with an empty base. `compatible` accepts a public HTTPS gateway or a full chat completions path. `custom` appends `/chat/completions` to an exact base and requires a DNS name on port 443. Credentials never follow redirects on the default clients.
- Append text and images in order with `Input::push_text`, `Input::push_jpeg`, `Input::push_png` and `Input::push_webp`. The provider adapter chooses the wire format.
- The initial request sets `stream=true`. Streaming events are provisional. Commit only the successful final result. The default expects a completed SSE stream and caps visible text at 100,000 bytes. `Options::allow_gateway_response()` also accepts a terminal stop frame or a JSON-only reply, reports the actual wire mode and supports larger batch outputs. The default never automatically resubmits.
- Use `Options::json_object()` for structured replies on Chat Completions providers. Validate domain schemas in your application. Use `Error::can_retry()` and `Error::can_split()` for recovery decisions. Avoid logging prompts, inputs, generated bodies and secrets.
- The optional `test-support` feature adds a loopback-only fixture endpoint for integration tests. Enable it only on development dependencies.

## Migrating to 0.2

- `Thinking::Default` omits reasoning parameters on every provider. Explicitly choose `Off` for the former fast DeepSeek default. OpenAI and compatible endpoints receive reasoning effort none, low, medium or high. DeepSeek maps all enabled levels to on. Requesting enabled thinking and JSON mode together on DeepSeek fails locally. Use a JSON instruction and keep validating the result in that case.
- Anthropic maps Low, Medium and High to 1,024, 4,096 and 8,192 tokens. `Budget(n)` must be at least 1,024 and below max_tokens (16,384 by default). DeepSeek maps a budget to enabled. Other adapters reject explicit budgets. Use `Model::try_payload` for preflight checks.
- `Event::Thinking` reports cumulative UTF-8 bytes only. Receiving deltas are provisional. A credential echo (at least eight bytes) is rejected even across fragments. `Model::complete` uses the same transport without a callback.
- `allow_gateway_response()` only relaxes response framing. Separately, `allow_fallback(Fallback::compatible())` allows dropping a rejected thinking parameter or switching to JSON transport. Dropping an explicit response_format requires `strip_json_object`. The library acts only on a clear 400, 422 or 501 rejection of a field actually sent, once per field. It reports changes through `Event::Degraded` and `Received.degraded`. Inspect `Error::unsupported()` when no fallback was allowed.
- Total / idle defaults are 210 / 75 seconds, or 1,200 / 320 seconds for batch mode and compatible gateways. Use `timeout` and `idle_timeout` independently. Keepalives and fallback attempts share one total deadline. A custom built-in pool must disable HTTP retries, redirects and proxies. Custom endpoints always use their own DNS-pinned client.

## Compatibility

Keep service-specific prompts, queues, IAM and billing outside this crate. Add optional behavior through builders. Match streaming events and error kinds with a wildcard. Preserve the default request and completion semantics within 0.2.x. Incompatible changes require a new minor version before 1.0 and a migration note. `tests/public_api.rs` compiles against only the public surface.

```sh
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
cargo test --locked --all-features
```

MIT. Includes code adapted from Maggot Judge by XiangruiKong.
