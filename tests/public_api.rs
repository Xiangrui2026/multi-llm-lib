use multi_llm_lib::{Event, Input, Model, Options};

#[test]
fn stable_request_api_supports_all_protocols() {
    for provider in ["deepseek", "openai", "anthropic", "compatible", "custom"] {
        let base = if matches!(provider, "custom" | "compatible") {
            "https://example.org/v1"
        } else {
            ""
        };
        let m = Model::new(provider, "model", "test-key", base).unwrap();
        let mut input = Input::text("question");
        input.push_text("figure");
        input.push_jpeg(&[1, 2, 3]);
        let payload = m.payload("system", input, &Options::default().json_object());
        assert_eq!(payload["stream"], true);
        assert_eq!(payload["model"], "model");
        let value = payload.to_string();
        assert!(value.contains("AQID"));
        assert!(!value.contains("test-key"));
        assert_eq!(value.contains("image_url"), provider != "anthropic");
        let payload = m.payload("system", Input::text("hello"), &Options::default());
        assert!(payload.get("response_format").is_none());
        let opts = Options::default();
        let _future = m.send("system", Input::text("hello"), &opts, |event| async move {
            if let Event::Receiving { delta, .. } = event {
                drop(delta)
            }
        });
    }
}
