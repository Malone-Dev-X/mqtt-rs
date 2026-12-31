#![allow(clippy::unwrap_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::acl_file::{FileAcl, filter_covers, load_acl_file};
use crate::{Acl, AclDecision, Identity};
use mqtt_proto::topic::{TopicFilter, TopicName};

static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

struct PolicyFile(PathBuf);

impl PolicyFile {
    fn new(contents: &str) -> Self {
        let id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("mqtt-rs-acl-{}-{id}.json", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for PolicyFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn load_policy(contents: &str) -> FileAcl {
    let file = PolicyFile::new(contents);
    load_acl_file(&file.0).unwrap()
}

fn load_policy_result(contents: &str) -> Result<FileAcl, crate::BrokerError> {
    let file = PolicyFile::new(contents);
    load_acl_file(&file.0)
}

fn alice() -> Identity {
    Identity {
        principal: "alice".into(),
        client_id: "client-1".into(),
        groups: Vec::new(),
    }
}

#[test]
fn denylist_rejects_overlapping_and_invalid_filters() {
    let acl = load_policy(
        r#"{"mode":"denylist","principals":[{"principal":"alice","subscribe":["a/+/secret","b/#"]}]}"#,
    );
    for filter in [
        "#",
        "a/#",
        "+/x/secret",
        "$share/g/a/x/+",
        "b",
        "a/#/b",
        "$share//a",
    ] {
        assert_eq!(
            acl.allow_subscribe(&alice(), filter),
            AclDecision::Deny,
            "{filter}"
        );
    }
    for filter in ["$SYS/#", "a/+", "a/+/public", "a/x/secret/more"] {
        assert_eq!(
            acl.allow_subscribe(&alice(), filter),
            AclDecision::Allow,
            "{filter}"
        );
    }
}

#[test]
fn explicit_denial_precedes_broad_grants() {
    let acl = load_policy(
        r##"{"principals":[{"principal":"alice","publish":["#"],"subscribe":["#"],"deny_publish":["a/#"],"deny_subscribe":["a/+/secret"]}]}"##,
    );
    assert_eq!(acl.allow_publish(&alice(), "a/x"), AclDecision::Deny);
    assert_eq!(acl.allow_subscribe(&alice(), "a/#"), AclDecision::Deny);
    assert_eq!(acl.allow_subscribe(&alice(), "b/#"), AclDecision::Allow);
}

#[test]
fn denylist_rejects_missing_principal_and_unknown_fields() {
    for entry in [
        r#"{}"#,
        r#"{"principal":""}"#,
        r#"{"principal":" "}"#,
        r#"{"principal":" alice"}"#,
        r#"{"principal":"alice "}"#,
        r#"{"principal":"alice","publsh":["x"]}"#,
    ] {
        assert!(
            load_policy_result(&format!(r#"{{"mode":"denylist","principals":[{entry}]}}"#))
                .is_err()
        );
    }
}

#[test]
fn file_acl_denylist_denies_explicit_rule_and_allows_other_topics() {
    let acl = load_policy(
        r#"{"mode":"denylist","principals":[{"principal":"alice","publish":["sensors/#"],"subscribe":["sensors/#"]}]}"#,
    );

    assert_eq!(acl.allow_publish(&alice(), "sensors/a"), AclDecision::Deny);
    assert_eq!(acl.allow_publish(&alice(), "other/a"), AclDecision::Allow);
    assert_eq!(
        acl.allow_subscribe(&alice(), "sensors/+"),
        AclDecision::Deny
    );
    assert_eq!(acl.allow_subscribe(&alice(), "other/+"), AclDecision::Allow);
}

#[test]
fn file_acl_denylist_requires_identity_and_rejects_invalid_mode() {
    let acl = load_policy(
        r###"{"mode":"denylist","principals":[{"principal":"alice","publish":["#"],"subscribe":["#"]}]}"###,
    );
    let unknown = Identity {
        principal: "bob".into(),
        client_id: "client-2".into(),
        groups: Vec::new(),
    };
    assert_eq!(acl.allow_publish(&unknown, "any/topic"), AclDecision::Deny);
    assert!(load_policy_result(r#"{"mode":"other","principals":[]}"#).is_err());
}

#[test]
fn file_acl_allowlist_remains_deny_by_default() {
    let acl = load_policy(
        r#"{"mode":"allowlist","principals":[{"principal":"alice","publish":["sensors/#"],"subscribe":["sensors/#"]}]}"#,
    );
    assert_eq!(acl.allow_publish(&alice(), "sensors/a"), AclDecision::Allow);
    assert_eq!(acl.allow_publish(&alice(), "other/a"), AclDecision::Deny);
}

#[test]
fn file_acl_allows_matching_publish_topic() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":["sensors/alice/#"],"subscribe":[]}]}"#,
    );

    assert_eq!(
        acl.allow_publish(&alice(), "sensors/alice/temp"),
        AclDecision::Allow
    );
}

#[test]
fn file_acl_denies_unknown_principal() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":["sensors/alice/#"],"subscribe":["sensors/alice/#"]}]}"#,
    );
    let unknown = Identity {
        principal: "bob".into(),
        client_id: "client-2".into(),
        groups: Vec::new(),
    };

    assert_eq!(
        acl.allow_publish(&unknown, "sensors/alice/temp"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&unknown, "sensors/alice/#"),
        AclDecision::Deny
    );
}

#[test]
fn file_acl_denies_unlisted_publish_topic() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":["sensors/alice/#"],"subscribe":[]}]}"#,
    );

    assert_eq!(
        acl.allow_publish(&alice(), "sensors/bob/temp"),
        AclDecision::Deny
    );
}

#[test]
fn file_acl_allows_exact_subscription_filter() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":[],"subscribe":["sensors/alice/+"]}]}"#,
    );

    assert_eq!(
        acl.allow_subscribe(&alice(), "sensors/alice/+"),
        AclDecision::Allow
    );
}

#[test]
fn file_acl_denies_broader_subscription_filter() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":[],"subscribe":["sensors/alice/+"]}]}"#,
    );

    assert_eq!(
        acl.allow_subscribe(&alice(), "sensors/#"),
        AclDecision::Deny
    );
}

#[test]
fn file_acl_denies_principal_with_empty_grants() {
    let acl = load_policy(r#"{"principals":[{"principal":"alice"}]}"#);

    assert_eq!(
        acl.allow_publish(&alice(), "sensors/alice/temp"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&alice(), "sensors/alice/#"),
        AclDecision::Deny
    );
}

#[test]
fn load_acl_file_rejects_invalid_json() {
    let file = PolicyFile::new("{invalid json");

    assert!(load_acl_file(&file.0).is_err());
}

#[test]
fn load_acl_file_rejects_invalid_topic_filter() {
    let file = PolicyFile::new(
        r#"{"principals":[{"principal":"alice","publish":["sensors/#/temp"],"subscribe":[]}] }"#,
    );

    assert!(load_acl_file(&file.0).is_err());
}

#[test]
fn load_acl_file_rejects_duplicate_principals() {
    let file = PolicyFile::new(
        r#"{"principals":[{"principal":"alice","publish":["sensors/a/#"]},{"principal":"alice","subscribe":["sensors/a/#"]}]}"#,
    );

    assert!(load_acl_file(&file.0).is_err());
}

fn allows(grant: &str, request: &str) -> bool {
    let policy = format!(
        r#"{{"principals":[{{"principal":"alice","publish":[],"subscribe":["{grant}"]}}]}}"#
    );
    load_policy(&policy).allow_subscribe(&alice(), request) == AclDecision::Allow
}

#[test]
fn subscription_grants_cover_narrower_filters() {
    for (grant, request, expected) in [
        ("sensors/#", "sensors/#", true),
        ("sensors/#", "sensors/+", true),
        ("sensors/#", "sensors/room1", true),
        ("sensors/#", "sensors/room1/#", true),
        ("sensors/#", "sensors/+/temp", true),
        ("sensors/#", "#", false),
        ("sensors/#", "+/+", false),
        ("sensors/#", "other/#", false),
        ("sensors/+", "sensors/room1", true),
        ("sensors/+", "sensors/#", false),
        ("sensors/+", "sensors/room1/temp", false),
        ("#", "$SYS/#", false),
        ("#", "$SYS/+", false),
        ("$SYS/#", "$SYS/+", true),
        ("$SYS/#", "$SYS/sys/load", true),
        ("$SYS/#", "other/#", false),
        ("sensors/room1", "sensors/room1", true),
        ("sensors/room1", "sensors/room1/temp", false),
        ("sensors/room1", "sensors/+", false),
        ("+/#", "#", true),
        ("/+/#", "/#", true),
        ("/#", "/+/#", true),
        ("/#", "/+", true),
        ("sensors/+/temp", "sensors/room1/temp", true),
        ("sensors/+/temp", "sensors/+/temp", true),
        ("sensors/+/temp", "sensors/+/#", false),
    ] {
        assert_eq!(
            allows(grant, request),
            expected,
            "grant {grant:?} -> request {request:?}"
        );
    }
}

#[test]
fn subscription_grants_handle_shared_subscriptions() {
    let acl = load_policy(
        r#"{"principals":[{"principal":"alice","publish":[],"subscribe":["sensors/#"]}]}"#,
    );
    assert_eq!(
        acl.allow_subscribe(&alice(), "$share/workers/sensors/+"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_subscribe(&alice(), "$share/workers/other/+"),
        AclDecision::Deny
    );

    let legacy = load_policy(
        r#"{"principals":[{"principal":"alice","publish":[],"subscribe":["$share/workers/sensors/#"]}]}"#,
    );
    assert_eq!(
        legacy.allow_subscribe(&alice(), "$share/workers/sensors/#"),
        AclDecision::Allow
    );
    assert_eq!(
        legacy.allow_subscribe(&alice(), "$share/other/sensors/#"),
        AclDecision::Deny
    );
}

fn filter(text: &str) -> TopicFilter {
    TopicFilter::new(text).unwrap()
}

fn candidate_topics() -> Vec<TopicName> {
    let levels = ["a", "b", "$s", ""];
    let mut topics = Vec::new();
    for first in levels {
        let one = [first];
        if let Ok(topic) = TopicName::new(one.join("/")) {
            topics.push(topic);
        }
        for second in levels {
            let two = [first, second];
            if let Ok(topic) = TopicName::new(two.join("/")) {
                topics.push(topic);
            }
            for third in levels {
                let three = [first, second, third];
                if let Ok(topic) = TopicName::new(three.join("/")) {
                    topics.push(topic);
                }
            }
        }
    }
    topics
}

#[test]
fn filter_coverage_never_accepts_a_counterexample_topic() {
    let filters = [
        "#", "+", "+/+", "+/#", "a", "a/+", "a/#", "a/+/b", "a//#", "/+", "/#", "/+/#", "$s",
        "$s/+", "$s/#", "+/b", "+/+/b",
    ];
    let topics = candidate_topics();
    for grant in filters {
        for request in filters {
            if filter_covers(&filter(grant), &filter(request)) {
                for topic in &topics {
                    if filter(request).matches(topic) {
                        assert!(
                            filter(grant).matches(topic),
                            "grant {grant:?} claimed to cover {request:?} but topic {topic:?} escaped"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn filter_coverage_respects_topic_depth_limit() {
    let prefix = vec!["a"; 63].join("/");
    let grant = filter(&format!("{prefix}/#"));
    let request = filter(&vec!["a"; 64].join("/"));
    assert!(filter_covers(&grant, &request));

    let too_wide = filter("/+");
    let empty_root = filter("/#");
    assert!(!filter_covers(&too_wide, &empty_root));
}

#[test]
fn filter_coverage_accepts_equivalent_root_wildcards() {
    assert!(filter_covers(&filter("#"), &filter("+/#")));
    assert!(filter_covers(&filter("+/#"), &filter("#")));
    assert!(filter_covers(&filter("/#"), &filter("/+/#")));
    assert!(filter_covers(&filter("/+/#"), &filter("/#")));
}

fn with_groups(principal: &str, groups: &[&str]) -> Identity {
    Identity {
        principal: principal.into(),
        client_id: "client-g".into(),
        groups: groups.iter().map(|group| (*group).to_owned()).collect(),
    }
}

#[test]
fn group_grants_merge_with_principal_and_deny_wins() {
    let acl = load_policy(
        r##"{
            "principals":[{"principal":"alice","publish":["principal/#"],"subscribe":["principal/#"]}],
            "groups":[
                {"group":"ops","publish":["shared/#"],"subscribe":["shared/#"],"deny_publish":["shared/secret/#"],"deny_subscribe":["shared/secret/#"]},
                {"group":"auditors","publish":["audit/#"],"subscribe":["audit/#"],"deny_publish":["shared/#"]}
            ]
        }"##,
    );
    let identity = with_groups("alice", &["ops", "auditors", "missing"]);
    assert_eq!(
        acl.allow_publish(&identity, "principal/x"),
        AclDecision::Allow
    );
    assert_eq!(acl.allow_publish(&identity, "shared/x"), AclDecision::Deny);
    assert_eq!(
        acl.allow_publish(&identity, "shared/secret/x"),
        AclDecision::Deny
    );
    assert_eq!(acl.allow_publish(&identity, "audit/x"), AclDecision::Allow);
    assert_eq!(
        acl.allow_subscribe(&identity, "principal/+"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_subscribe(&identity, "shared/+"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&identity, "shared/secret/+"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&identity, "audit/+"),
        AclDecision::Allow
    );

    let ops_only = with_groups("bob", &["ops"]);
    assert_eq!(
        acl.allow_publish(&ops_only, "principal/x"),
        AclDecision::Deny
    );
    assert_eq!(acl.allow_publish(&ops_only, "shared/x"), AclDecision::Allow);
    assert_eq!(
        acl.allow_publish(&ops_only, "shared/secret/x"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&ops_only, "shared/+"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&ops_only, "shared/public/+"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_subscribe(&ops_only, "shared/secret/+"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&ops_only, "$share/w/shared/public/+"),
        AclDecision::Allow
    );
}

#[test]
fn validated_topic_acl_matches_string_path() -> Result<(), Box<dyn std::error::Error>> {
    let acl = load_policy(
        r#"{
            "groups":[{"group":"ops","publish":["shared/#"],"deny_publish":["shared/secret/#"]}]
        }"#,
    );
    let identity = with_groups("bob", &["ops"]);
    let allowed = TopicName::new("shared/public")?;
    let denied = TopicName::new("shared/secret/a")?;
    assert_eq!(
        acl.allow_publish_topic(&identity, &allowed),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_publish_topic(&identity, &denied),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_publish(&identity, "shared/public"),
        AclDecision::Allow
    );
    assert_eq!(acl.allow_publish(&identity, "shared/#"), AclDecision::Deny);
    Ok(())
}

#[test]
fn duplicate_group_memberships_are_idempotent() {
    let acl = load_policy(
        r#"{
            "groups":[{"group":"ops","publish":["shared/#"],"subscribe":["shared/#"],"deny_publish":["shared/secret/#"],"deny_subscribe":["shared/secret/#"]}]
        }"#,
    );
    let identity = with_groups("bob", &["ops", "ops", "other"]);
    assert_eq!(
        acl.allow_publish(&identity, "shared/public"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_publish(&identity, "shared/secret/a"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&identity, "shared/public/+"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_subscribe(&identity, "shared/secret/+"),
        AclDecision::Deny
    );
}

#[test]
fn group_rules_require_known_identity_or_known_group() {
    let acl = load_policy(
        r#"{"groups":[{"group":"ops","publish":["shared/#"],"subscribe":["shared/#"]}]}"#,
    );
    assert_eq!(
        acl.allow_publish(&with_groups("bob", &["ops"]), "shared/a"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_publish(&with_groups("bob", &["other"]), "shared/a"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_publish(&with_groups("bob", &[]), "shared/a"),
        AclDecision::Deny
    );
    assert_eq!(
        acl.allow_subscribe(&with_groups("bob", &["ops"]), "shared/+"),
        AclDecision::Allow
    );
    assert_eq!(
        acl.allow_subscribe(&with_groups("bob", &["other"]), "shared/+"),
        AclDecision::Deny
    );
}

#[test]
fn group_rules_preserve_denylist_semantics() {
    let acl = load_policy(
        r#"{
            "mode":"denylist",
            "principals":[{"principal":"alice","publish":["p/blocked/#"],"subscribe":["s/blocked/#"]}],
            "groups":[{"group":"ops","publish":["blocked/#","deny/#"],"subscribe":["blocked/#"],"deny_publish":["explicit/#"]}]
        }"#,
    );
    let alice = with_groups("alice", &["ops"]);
    assert_eq!(acl.allow_publish(&alice, "blocked/x"), AclDecision::Deny);
    assert_eq!(acl.allow_publish(&alice, "deny/x"), AclDecision::Deny);
    assert_eq!(acl.allow_publish(&alice, "explicit/x"), AclDecision::Deny);
    assert_eq!(acl.allow_publish(&alice, "p/blocked/x"), AclDecision::Deny);
    assert_eq!(acl.allow_publish(&alice, "free/x"), AclDecision::Allow);
    assert_eq!(acl.allow_subscribe(&alice, "blocked/+"), AclDecision::Deny);
    assert_eq!(
        acl.allow_subscribe(&alice, "s/blocked/+"),
        AclDecision::Deny
    );
    assert_eq!(acl.allow_subscribe(&alice, "free/+"), AclDecision::Allow);

    let bob = with_groups("bob", &["ops"]);
    assert_eq!(acl.allow_publish(&bob, "free/x"), AclDecision::Allow);
    assert_eq!(acl.allow_publish(&bob, "blocked/x"), AclDecision::Deny);
    assert_eq!(
        acl.allow_publish(&with_groups("carol", &["unknown"]), "free/x"),
        AclDecision::Deny
    );
}

#[test]
fn load_acl_file_rejects_invalid_or_duplicate_groups() {
    for policy in [
        r#"{"groups":[{"group":"","publish":["a/#"]}]}"#,
        r#"{"groups":[{"group":" ops ","publish":["a/#"]}]}"#,
        r#"{"groups":[{"group":"ops","publish":["a/#"]},{"group":"ops","subscribe":["b/#"]}]}"#,
        r#"{"groups":[{"group":"ops","publish":["a/#/b"]}]}"#,
        r#"{"groups":[{"group":"ops","subscribe":["$share//a"]}]}"#,
        r#"{"groups":[{"group":"ops","unknown":[]}]}"#,
    ] {
        assert!(load_policy_result(policy).is_err(), "accepted {policy}");
    }
    assert!(matches!(
        load_policy_result(
            r#"{"groups":[{"group":"ops","publish":["a/#"]},{"group":"ops","subscribe":["b/#"]}]}"#
        ),
        Err(crate::BrokerError::Protocol(
            crate::BrokerProtocolError::AclFileDuplicateGroup
        ))
    ));
    assert!(matches!(
        load_policy_result(r#"{"groups":[{"group":" "}]}"#),
        Err(crate::BrokerError::Protocol(
            crate::BrokerProtocolError::AclFileInvalidGroupName
        ))
    ));
}
