use crate::{Language, Localizer, Value};

#[test]
fn named_arguments_and_attributes_use_the_selected_language() {
    let en = Localizer::new(Language::English);
    let zh = Localizer::new(Language::SimplifiedChinese);
    assert_eq!(
        en.format("common-example-named", &[("name", Value::Text("MQTT"))]),
        "Hello, MQTT!"
    );
    assert_eq!(
        zh.format("common-example-named", &[("name", Value::Text("MQTT"))]),
        "你好，MQTT！"
    );
    assert_eq!(
        en.text("common-example-named.description"),
        "A named greeting"
    );
    assert_eq!(zh.text("common-example-named.description"), "带名字的问候");
    assert_eq!(en.language().tag(), "en");
    assert_eq!(zh.language().tag(), "zh-CN");
}

#[test]
fn numeric_arguments_select_plurals_and_keep_decimal_values() {
    let en = Localizer::new(Language::English);
    let zh = Localizer::new(Language::SimplifiedChinese);
    for (count, english, chinese) in [
        (0, "0 messages", "0 条消息"),
        (1, "1 message", "1 条消息"),
        (2, "2 messages", "2 条消息"),
    ] {
        assert_eq!(
            en.format("common-example-plural", &[("count", Value::Number(count))]),
            english
        );
        assert_eq!(
            zh.format("common-example-plural", &[("count", Value::Number(count))]),
            chinese
        );
    }
    assert_eq!(
        en.format("common-example-plural", &[("count", Value::Decimal(1.5))]),
        "1.5 messages"
    );
}

#[test]
fn missing_ids_arguments_attributes_and_invalid_numbers_return_clean_english() {
    for language in [Language::English, Language::SimplifiedChinese] {
        let localizer = Localizer::new(language);
        for result in [
            localizer.text("does-not-exist"),
            localizer.text("common-example-named"),
            localizer.text("common-example-named.missing"),
            localizer.format(
                "common-example-plural",
                &[("count", Value::Decimal(f64::NAN))],
            ),
            localizer.format(
                "common-example-plural",
                &[("count", Value::Decimal(f64::INFINITY))],
            ),
        ] {
            assert_eq!(result, "An internal localization error occurred.");
            assert!(!result.contains('{') && !result.contains('$'));
        }
    }
}

#[test]
fn cloned_contexts_are_send_sync_and_concurrent_languages_stay_independent() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Localizer>();
    let en = Localizer::new(Language::English);
    let zh = Localizer::new(Language::SimplifiedChinese);
    let mut workers = Vec::new();
    for _ in 0..8 {
        let en = en.clone();
        let zh = zh.clone();
        workers.push(std::thread::spawn(move || {
            for _ in 0..100 {
                assert_eq!(
                    en.format("common-example-plural", &[("count", Value::Number(1))]),
                    "1 message"
                );
                assert_eq!(
                    zh.format("common-example-plural", &[("count", Value::Number(1))]),
                    "1 条消息"
                );
            }
        }));
    }
    for worker in workers {
        assert!(worker.join().is_ok());
    }
}
