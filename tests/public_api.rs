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

#[test]
fn headers_reject_control_characters_and_blank_keys() {
    for provider in ["openai", "anthropic", "deepseek"] {
        for key in [
            "",
            "  ",
            "key\r",
            "first\nsecond",
            "bad\tkey",
            "key\u{7f}",
            "key\u{0085}",
        ] {
            let err = Model::new(provider, "model", key, "").err().unwrap();
            assert_eq!(err.kind, multi_llm_lib::Kind::Configuration);
        }
    }
}

#[test]
fn all_levels_and_image_media_types() {
    use multi_llm_lib::Thinking::*;
    for (level, effort, budget) in [
        (Off, "none", 0),
        (Low, "low", 1024),
        (Medium, "medium", 4096),
        (High, "high", 8192),
    ] {
        for provider in ["custom", "compatible", "openai", "anthropic"] {
            let base = if matches!(provider, "custom" | "compatible") {
                "https://example.com/v1"
            } else {
                ""
            };
            let m = Model::new(provider, "test", "secret", base).unwrap();
            let mut input = Input::text("hello");
            input.push_png(&[1, 2, 3]);
            input.push_webp(&[1, 2, 3]);
            let p = m
                .try_payload("system", input, &Options::default().thinking(level))
                .unwrap();
            for media in ["image/png", "image/webp"] {
                assert!(p.to_string().contains(media));
            }
            if provider == "anthropic" {
                if budget == 0 {
                    assert_eq!(p["thinking"]["type"], "disabled");
                } else {
                    assert_eq!(p["thinking"]["budget_tokens"], budget);
                }
            } else {
                assert_eq!(p["reasoning_effort"], effort);
            }
        }
    }
}
