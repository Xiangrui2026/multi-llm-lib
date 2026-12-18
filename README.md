# multi-llm-lib

A small Rust library for streaming text and images to DeepSeek, OpenAI, Anthropic Messages and OpenAI-compatible gateways. Extracted from [Maggot Judge](https://github.com/Xiangrui2026/maggot-judge) and [Personal OS](https://github.com/Xiangrui2026/personal-os).

```toml
[dependencies]
multi-llm-lib = "0.1"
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
- Append text and images in order with `Input::push_text` and `Input::push_jpeg`. The provider adapter chooses the wire format.
- Every request sets `stream=true`. Streaming events are provisional. Commit only the successful final result. The default expects a completed SSE stream and caps visible text at 100,000 bytes. `Options::allow_gateway_response()` also accepts a terminal stop frame or a JSON-only reply, reports the actual wire mode and supports larger batch outputs. A failed request is never automatically resubmitted.
- Use `Options::json_object()` for structured replies on supported built-ins. Validate domain schemas in your application. Use `Error::can_retry()` and `Error::can_split()` for recovery decisions. Avoid logging prompts, inputs, generated bodies and secrets.
- The optional `test-support` feature adds a loopback-only fixture endpoint for integration tests. Enable it only on development dependencies.

## Compatibility

Keep service-specific prompts, queues, IAM and billing outside this crate. Add optional behavior through builders. Match streaming events and error kinds with a wildcard. Preserve the default request and completion semantics within 0.1.x. Incompatible changes require a new minor version before 1.0 and a migration note. `tests/public_api.rs` compiles against only the public surface.

```sh
cargo fmt --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --locked
```

MIT. Includes code adapted from Maggot Judge by XiangruiKong.
