use std::fmt;

/// A supported translation language.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Language {
    /// English (`en`).
    English,
    /// Simplified Chinese (`zh-CN`).
    SimplifiedChinese,
}

impl Language {
    /// Parse a supported locale name or alias.
    pub fn parse(value: &str) -> Result<Self, LocaleError> {
        let normalized = locale_base(value);
        if is_c_locale(value) {
            return Ok(Self::English);
        }
        let parsed = normalized
            .parse::<unic_langid::LanguageIdentifier>()
            .map_err(|_| LocaleError(value.to_owned()))?;
        let language = parsed.language.as_str();
        if language == "en" {
            return Ok(Self::English);
        }
        let script = parsed.script.map(|script| script.to_string());
        let region = parsed.region.map(|region| region.to_string());
        let traditional = matches!(script.as_deref(), Some("Hant"))
            || matches!(region.as_deref(), Some("TW" | "HK" | "MO"));
        let simplified = matches!(script.as_deref(), Some("Hans"))
            || (script.is_none() && matches!(region.as_deref(), None | Some("CN" | "SG")));
        if language == "zh" && simplified && !traditional && !value.contains('@') {
            Ok(Self::SimplifiedChinese)
        } else {
            Err(LocaleError(value.to_owned()))
        }
    }

    /// Return the canonical language tag.
    pub fn tag(self) -> &'static str {
        match self {
            Self::English => "en",
            Self::SimplifiedChinese => "zh-CN",
        }
    }
}

/// An unsupported explicitly selected locale.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocaleError(String);

impl fmt::Display for LocaleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Unsupported language {:?}; use en, zh-CN, or auto.",
            self.0
        )
    }
}

impl std::error::Error for LocaleError {}

/// Snapshot of locale configuration, injectable without environment mutation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LocaleInputs {
    /// Explicitly selected language or `auto`.
    pub explicit: Option<String>,
    /// Application-level language setting.
    pub application: Option<String>,
    /// `LC_ALL` value.
    pub lc_all: Option<String>,
    /// `LC_MESSAGES` value.
    pub lc_messages: Option<String>,
    /// `LANG` value.
    pub lang: Option<String>,
    /// `LANGUAGE` preference list.
    pub language: Option<String>,
    /// Platform or OS locale fallback.
    pub platform: Option<String>,
}

/// Resolve a language using documented configuration precedence.
pub fn resolve(inputs: &LocaleInputs) -> Result<Language, LocaleError> {
    for selection in [&inputs.explicit, &inputs.application]
        .into_iter()
        .filter_map(nonempty)
    {
        if !selection.eq_ignore_ascii_case("auto") {
            return Language::parse(selection);
        }
    }
    let selected = [
        &inputs.lc_all,
        &inputs.lc_messages,
        &inputs.lang,
        &inputs.platform,
    ]
    .into_iter()
    .find_map(nonempty);
    let Some(selected) = selected else {
        return Ok(Language::English);
    };
    if is_c_locale(selected) {
        return Ok(Language::English);
    }
    if let Some(preferences) = nonempty(&inputs.language) {
        for preference in preferences.split(':') {
            if let Ok(language) = Language::parse(preference) {
                return Ok(language);
            }
        }
    }
    Ok(match Language::parse(selected) {
        Ok(language) => language,
        Err(_) => Language::English,
    })
}

/// Safely snapshot the environment and platform UI locale.
pub fn system_inputs() -> LocaleInputs {
    let read = |name| std::env::var(name).ok();
    LocaleInputs {
        explicit: None,
        application: read("MQTT_LANG"),
        lc_all: read("LC_ALL"),
        lc_messages: read("LC_MESSAGES"),
        lang: read("LANG"),
        language: read("LANGUAGE"),
        platform: sys_locale::get_locale(),
    }
}

fn nonempty(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn locale_base(value: &str) -> String {
    value
        .trim()
        .split(['.', '@'])
        .next()
        .map_or_else(String::new, |base| base.replace('_', "-"))
}

fn is_c_locale(value: &str) -> bool {
    let base = locale_base(value);
    base.eq_ignore_ascii_case("C") || base.eq_ignore_ascii_case("POSIX")
}
