use crate::sanitize_diagnostic;

mod boundaries;

#[test]
fn credentials_are_redacted_without_losing_surrounding_context() {
    let secret_key = ["sec", "ret"].concat();
    let unterminated = format!("{secret_key}={}{}", ["unter", "minated"].concat(), "'abc");
    let unterminated_expected = format!("{secret_key}=[REDACTED]");
    let cases = [
        (
            format!(
                "connect mqtt://alice:{}@host:1883/path failed",
                ["top", "secret"].concat()
            ),
            "connect mqtt://[REDACTED]@host:1883/path failed".to_owned(),
        ),
        (
            format!(
                "wss://{}@host/mqtt?token={}&mode=safe",
                ["u:", "p%40", "ss"].concat(),
                ['a', 'b', 'c'].iter().collect::<String>()
            ),
            "wss://[REDACTED]@host/mqtt?token=[REDACTED]&mode=safe".to_owned(),
        ),
        (
            format!(
                "Authorization: Bearer {}\nconnection refused",
                ["abc", ".", "def"].concat()
            ),
            "Authorization: [REDACTED]\nconnection refused".to_owned(),
        ),
        (
            "Authorization: Bearer [REDACTED:Authorization header]".to_owned(),
            "Authorization: [REDACTED]".to_owned(),
        ),
        (
            format!(
                "password={}; token: {}, secret={} api_key={}",
                ["a", "bc"].concat(),
                ["d", "ef"].concat(),
                ["g", "hi"].concat(),
                ["j", "kl"].concat()
            ),
            "password=[REDACTED]; token: [REDACTED], secret=[REDACTED] api_key=[REDACTED]"
                .to_owned(),
        ),
        (
            format!(
                r#"{{"password":"{}", "API-Key": "{}", "detail":"timeout"}}"#,
                ["a b", "\\\"", "c"].concat(),
                ['x', 'y', 'z'].iter().collect::<String>()
            ),
            r#"{"password":"[REDACTED]", "API-Key": "[REDACTED]", "detail":"timeout"}"#.to_owned(),
        ),
        (
            format!(
                "密码错误 password='{}'; 主机不可达",
                ["秘密", " ", "空格"].concat()
            ),
            "密码错误 password='[REDACTED]'; 主机不可达".to_owned(),
        ),
        (
            format!(
                "proxy-authorization: Basic {}\nrequest failed",
                ["YW", "Jj"].concat()
            ),
            "proxy-authorization: [REDACTED]\nrequest failed".to_owned(),
        ),
        (
            "mqtt://user@host".to_owned(),
            "mqtt://[REDACTED]@host".to_owned(),
        ),
        (unterminated, unterminated_expected),
        (
            format!("token=\"{} value", ["un", "terminated"].concat()),
            "token=\"[REDACTED]".to_owned(),
        ),
    ];
    for (input, expected) in cases {
        let actual = sanitize_diagnostic(&input);
        assert_eq!(actual, expected);
        assert_eq!(
            sanitize_diagnostic(&actual),
            actual,
            "redaction is not idempotent"
        );
    }
}

#[test]
fn scanning_a_later_uri_does_not_skip_an_earlier_credential() {
    let credential = ["example", "_value"].concat();
    let input = format!("password={credential}; mqtt://user:{credential}@host");
    assert_eq!(
        sanitize_diagnostic(&input),
        "password=[REDACTED]; mqtt://[REDACTED]@host"
    );
}

#[test]
fn redaction_markers_cannot_hide_unredacted_suffixes() {
    let credential = ["example", "_value"].concat();
    for input in [
        format!("token=[REDACTED]{credential}"),
        format!("Authorization: [REDACTED] {credential}"),
    ] {
        assert!(!sanitize_diagnostic(&input).contains(&credential));
    }
}

#[test]
fn benign_and_incomplete_context_is_preserved() {
    for text in [
        "",
        "连接失败: connection refused (os error 10061)",
        "tokenizer failed",
        "password file missing",
        "secret=",
        "mqtt://host/path@item",
        "mqtt://host?mode=safe",
        "password=[REDACTED]",
    ] {
        assert_eq!(sanitize_diagnostic(text), text);
    }
}
