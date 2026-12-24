use crate::{Language, LocaleInputs, resolve};

mod catalog;
mod localizer;
mod orphans;

#[test]
fn aliases_preserve_script_and_c_locale_meaning() {
    for alias in ["en", "EN-us", "en_GB.UTF-8", "C", "POSIX", "C.UTF-8"] {
        assert_eq!(Language::parse(alias), Ok(Language::English), "{alias}");
    }
    for alias in [
        "zh",
        "zh-CN",
        "zh_CN.UTF-8",
        "zh-Hans",
        "zh-Hans-CN",
        "zh-SG",
    ] {
        assert_eq!(
            Language::parse(alias),
            Ok(Language::SimplifiedChinese),
            "{alias}"
        );
    }
    for alias in [
        "zh-TW",
        "zh-HK",
        "zh-MO",
        "zh-Hant",
        "zh-Hant-CN",
        "fr",
        "",
        "auto",
        "english",
    ] {
        assert!(Language::parse(alias).is_err(), "{alias}");
    }
}

#[test]
fn precedence_selects_each_first_present_candidate() {
    let mut inputs = LocaleInputs {
        explicit: Some("zh".into()),
        application: Some("en".into()),
        lc_all: Some("zh".into()),
        lc_messages: Some("en".into()),
        lang: Some("zh".into()),
        platform: Some("en".into()),
        language: None,
    };
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.explicit = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.application = None;
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.lc_all = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.lc_messages = None;
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.lang = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.platform = Some("zh".into());
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.platform = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
}

#[test]
fn auto_and_empty_selections_defer_but_explicit_unsupported_is_an_error() {
    let mut inputs = LocaleInputs {
        explicit: Some(" auto ".into()),
        application: Some("AUTO".into()),
        lc_all: Some("  ".into()),
        lang: Some("zh_CN.UTF-8".into()),
        ..LocaleInputs::default()
    };
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.application = Some("fr".into());
    let error = resolve(&inputs).err().map(|error| error.to_string());
    assert!(error.is_some_and(|error| error.contains("fr") && error.contains("zh-CN")));
    inputs.explicit = Some("en".into());
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.explicit = Some("zh-TW".into());
    assert!(resolve(&inputs).is_err());
}

#[test]
fn language_preferences_apply_only_below_non_c_automatic_selection() {
    let mut inputs = LocaleInputs {
        lang: Some("en_US.UTF-8".into()),
        language: Some("fr:zh_CN:en".into()),
        ..LocaleInputs::default()
    };
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    for c in ["C", "C.UTF-8", "POSIX"] {
        inputs.lc_all = Some(c.into());
        assert_eq!(resolve(&inputs), Ok(Language::English));
    }
    inputs.explicit = Some("en".into());
    inputs.lc_all = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.explicit = None;
    inputs.lang = Some("de_DE.UTF-8".into());
    assert_eq!(resolve(&inputs), Ok(Language::SimplifiedChinese));
    inputs.language = Some("fr:zh-Hant".into());
    assert_eq!(resolve(&inputs), Ok(Language::English));
    inputs.lang = Some("unknown".into());
    inputs.platform = Some("zh".into());
    inputs.language = None;
    assert_eq!(resolve(&inputs), Ok(Language::English));
}
