use super::{Localizer, load};
use crate::{CatalogResource, Language, Value};

fn fixture(english: &str, translated: &str) -> Localizer {
    Localizer {
        language: Language::SimplifiedChinese,
        english: load(
            Language::English,
            &[CatalogResource {
                name: "en.ftl",
                source: english,
            }],
        ),
        selected: load(
            Language::SimplifiedChinese,
            &[CatalogResource {
                name: "zh.ftl",
                source: translated,
            }],
        ),
    }
}

#[test]
fn malformed_translated_term_arguments_use_english_without_placeholders() {
    let localizer = fixture(
        "message = English fallback\n",
        "-greeting = Hello, { $name }\nmessage = { -greeting }\n",
    );
    assert_eq!(localizer.text("message"), "English fallback");
}

#[test]
fn missing_or_unformattable_translation_uses_matching_english_message_and_args() {
    for translated in [
        "other = Other\n",
        "message = { $missing }\n",
        "message = {\n",
    ] {
        let localizer = fixture("message = Hello, { $name }!\n", translated);
        assert_eq!(
            localizer.format("message", &[("name", Value::Text("MQTT"))]),
            "Hello, MQTT!"
        );
    }
}

#[test]
fn user_text_that_resembles_fluent_syntax_remains_unmodified() {
    let localizer = fixture("message = { $name }\n", "message = { $name }\n");
    assert_eq!(
        localizer.format("message", &[("name", Value::Text("{$topic}"))]),
        "{$topic}"
    );
}
