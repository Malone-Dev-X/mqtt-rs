#![allow(clippy::unwrap_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::acl_file::{FileAcl, load_acl_file};
use crate::{Acl, AclDecision, Identity};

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

fn alice() -> Identity {
    Identity {
        principal: "alice".into(),
        client_id: "client-1".into(),
    }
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
