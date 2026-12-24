use crate::{
    CatalogResource, Language, embedded_catalogs, validate_catalogs, validate_embedded_catalogs,
};

fn check(english: &str, translated: &str) -> Result<(), Vec<crate::CatalogError>> {
    validate_catalogs(
        &[CatalogResource {
            name: "en.ftl",
            source: english,
        }],
        &[CatalogResource {
            name: "zh.ftl",
            source: translated,
        }],
        Language::SimplifiedChinese,
    )
}

#[test]
fn embedded_catalogs_have_valid_resources_and_localized_plural_rules() {
    assert_eq!(validate_embedded_catalogs(), Ok(()));
    for language in [Language::English, Language::SimplifiedChinese] {
        assert!(
            embedded_catalogs(language)
                .iter()
                .any(|resource| resource.name == "common.ftl")
        );
    }
    assert_eq!(
        check(
            "items = { $count ->\n [one] One\n *[other] Many\n}\n",
            "items = { $count ->\n *[other] 多条\n}\n"
        ),
        Ok(())
    );
}

#[test]
fn key_attribute_and_term_parity_are_exact() {
    for (english, translated) in [
        ("one = One\n", "two = 二\n"),
        ("one = One\n .help = Help\n", "one = 一\n"),
        ("one = One\n", "one = 一\n .help = 帮助\n"),
        ("-brand = MQTT\none = { -brand }\n", "one = 一\n"),
        (
            "-brand = MQTT\n .case = Upper\none = One\n",
            "-brand = MQTT\none = 一\n",
        ),
        ("one = One\n", "one =\n .help = 帮助\n"),
    ] {
        assert!(
            check(english, translated).is_err(),
            "{english:?} / {translated:?}"
        );
    }
}

#[test]
fn arguments_include_references_and_nondefault_branches() {
    for (english, translated) in [
        ("one = { $name }\n", "one = { $renamed }\n"),
        (
            "one = { two }\ntwo = { $name }\n",
            "one = 一\ntwo = { $name }\n",
        ),
        (
            "one = { $n ->\n [one] { $rare }\n *[other] Many\n}\n",
            "one = { $n ->\n *[other] 多条\n}\n",
        ),
        (
            "one = { $n ->\n [one] One\n *[other] Many\n}\n",
            "one = { $n ->\n [online] 在线\n *[other] 离线\n}\n",
        ),
        (
            "one = { $state ->\n [online] Online\n *[offline] Offline\n}\n",
            "one = { $state ->\n [online] 在线\n *[other] 离线\n}\n",
        ),
    ] {
        assert!(
            check(english, translated).is_err(),
            "{english:?} / {translated:?}"
        );
    }
}

#[test]
fn malformed_duplicate_and_empty_entries_are_actionable_errors() {
    for broken in [
        "one = {\n",
        "one = One\none = Again\n",
        "one = One\n .help = A\n .help = B\n",
        "one = { \"\" }\n",
        "-brand = MQTT\n-brand = Again\none = One\n",
    ] {
        let result = check("one = One\n", broken);
        assert!(result.is_err(), "{broken:?}");
        assert!(
            result
                .err()
                .is_some_and(|errors| errors.iter().any(|error| {
                    let text = error.to_string();
                    text.contains("zh-CN") && text.contains("zh.ftl") && !error.message.is_empty()
                }))
        );
    }
    let resources = [
        CatalogResource {
            name: "first.ftl",
            source: "one = One\n",
        },
        CatalogResource {
            name: "second.ftl",
            source: "one = Two\n",
        },
    ];
    assert!(validate_catalogs(&resources, &resources, Language::English).is_err());
}

#[test]
fn dangling_references_cycles_and_hidden_formatting_errors_are_rejected() {
    for broken in [
        "one = { -missing }\n",
        "one = { missing }\n",
        "one = { one }\n",
        "one = { -a }\n-a = { -b }\n-b = { -a }\n",
        "one = { $state ->\n [rare] { UNKNOWN() }\n *[other] Okay\n}\n",
        "one = { $state ->\n [rare] { missing }\n *[other] Okay\n}\n",
        "one = One\n-unused = { UNKNOWN() }\n",
    ] {
        assert!(check(broken, broken).is_err(), "{broken:?}");
    }
}

#[test]
fn valid_term_arguments_attributes_and_message_references_render() {
    let source = "-brand = MQTT\n .case = MQTT\n-form = { $case ->\n [upper] UPPER\n *[other] lower\n}\none = { -brand } { -form(case: \"upper\") } { two }\ntwo = { $name }\n .help = Help\n";
    assert_eq!(check(source, source), Ok(()));
}

#[test]
fn missing_required_term_arguments_are_not_silently_accepted_by_fluent() {
    let broken = "-greeting = Hello, { $name }\none = { -greeting }\n";
    assert!(check(broken, broken).is_err());
    let optional = "-form = { $case ->\n [upper] UPPER\n *[other] lower\n}\none = { -form }\n";
    assert_eq!(check(optional, optional), Ok(()));
}

#[test]
fn selector_usage_merges_all_referenced_patterns() {
    let shared = "a = { $state ->\n [up] Up\n *[down] Down\n}\nb = { $state ->\n [left] Left\n *[right] Right\n}\n";
    assert!(
        check(
            &format!("{shared}one = {{ a }} {{ b }}\n"),
            &format!("{shared}one = {{ a }}\n")
        )
        .is_err()
    );
}

#[test]
fn misspelled_term_parameters_are_rejected_even_when_a_default_branch_exists() {
    let source = "-form = { $case ->\n [upper] UPPER\n *[other] lower\n}\none = { -form(typo: \"upper\") }\n";
    assert!(check(source, source).is_err());
}
