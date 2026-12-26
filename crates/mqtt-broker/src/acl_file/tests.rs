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
        r#"{"principal":" "}"#,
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
