use super::Presenter;
use mqtt_i18n::{Language, Localizer};

mod broker;
mod client;
mod protocol;
mod transport;

fn bilingual(error: &(dyn std::error::Error + 'static), en: &str, zh: &str) {
    for (language, expected) in [(Language::English, en), (Language::SimplifiedChinese, zh)] {
        let localizer = Localizer::new(language);
        let actual = Presenter(&localizer).cause(error);
        assert!(
            actual.contains(expected),
            "{language:?}: {actual:?}, expected {expected:?}"
        );
        assert!(
            !actual.contains("{ $"),
            "unresolved Fluent arguments: {actual}"
        );
    }
}
