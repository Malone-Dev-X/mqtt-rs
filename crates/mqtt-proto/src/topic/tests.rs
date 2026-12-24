#![allow(clippy::unwrap_used, clippy::panic)]
use super::*;
use crate::{ProtoError, ProtocolErrorDetail};

fn name(s: &str) -> TopicName {
    TopicName::new(s).unwrap()
}

#[test]
fn topic_name_accessors_and_display() {
    let t = name("a/b/c");
    assert_eq!(t.as_str(), "a/b/c");
    assert_eq!(t.as_bytes(), b"a/b/c");
    assert_eq!(t.levels(), 3);
    assert!(!t.is_system());
    assert_eq!(format!("{t}"), "a/b/c");
    // Count empty levels (`a//c` has three).
    assert_eq!(name("a//c").levels(), 3);
    // TryFrom<Bytes>
    let via: TopicName = bytes::Bytes::from_static(b"x/y").try_into().unwrap();
    assert_eq!(via.as_str(), "x/y");
}

#[test]
fn topic_name_system_and_limits() {
    assert!(name("$SYS/conn").is_system());
    assert!(!name("SYS/conn").is_system());
    // Depth limit (> 64).
    let deep = "a/".repeat(65);
    assert!(TopicName::new(deep).is_err());
}

#[test]
fn depth_boundary_and_validation_precedence() {
    let boundary = vec!["a"; 64].join("/");
    assert_eq!(TopicName::new(&boundary).unwrap().levels(), 64);
    assert_eq!(TopicFilter::new(&boundary).unwrap().levels(), 64);
    let deep = format!("{boundary}/+");
    assert_eq!(
        TopicName::new(&deep),
        Err(ProtoError::WildcardInTopicName(deep.clone()))
    );
    assert_eq!(
        TopicFilter::new(&deep),
        Err(ProtoError::ProtocolError(
            ProtocolErrorDetail::TopicFilterLayerLimitExceeded
        ))
    );
    assert_eq!(TopicName::new("\0+"), Err(ProtoError::InvalidUtf8));
    assert_eq!(TopicFilter::new("\0/#/x"), Err(ProtoError::InvalidUtf8));
    assert_eq!(
        TopicName::new(""),
        Err(ProtoError::InvalidTopicLayer(String::new()))
    );
    assert_eq!(
        TopicFilter::new(""),
        Err(ProtoError::InvalidTopicLayer(String::new()))
    );
    assert_eq!(TopicName::new("/").unwrap().levels(), 2);
    assert!(TopicFilter::new("+/#").unwrap().matches(&name("/")));
}

#[test]
fn topic_filter_new_error_paths() {
    // Empty filters are invalid.
    assert!(TopicFilter::new("").is_err());
    // Reject non-final `#`.
    assert!(TopicFilter::new("a/#/b").is_err());
    assert!(TopicFilter::new("a/b#").is_err());
    // Reject `+`/`#` embedded in literal levels.
    assert!(TopicFilter::new("a+b").is_err());
    assert!(TopicFilter::new("a#b").is_err());
    // Depth limit.
    let deep = ("a/".repeat(65)) + "b";
    assert!(TopicFilter::new(deep).is_err());
    // Valid.
    assert!(TopicFilter::new("#").is_ok());
    assert!(TopicFilter::new("+/#").is_ok());
    assert!(TopicFilter::new("a/+/+").is_ok());
}

#[test]
fn topic_filter_matches_all_branches() {
    // Without `#`: match equal depths, reject unequal depths.
    let f = TopicFilter::new("a/+/c").unwrap();
    assert!(f.matches(&name("a/x/c")));
    assert!(f.matches(&name("a/b/c"))); // `+` matches middle level b.
    assert!(!f.matches(&name("a/x/y/c"))); // Different depths.
    let fl = TopicFilter::new("a/x/c").unwrap();
    assert!(!fl.matches(&name("a/b/c"))); // Literal level x≠b.
    // No `#`, but first-level `$` isolation: `+/x` rejects `$x`, matches `a/x`.
    let fw = TopicFilter::new("+/x").unwrap();
    assert!(fw.first_layer_is_wildcard());
    assert!(!fw.matches(&name("$x"))); // First-level wildcard rejects system topics.
    assert!(fw.matches(&name("a/x")));
    // Final `#`: `a/#` matches `a` itself (# matches zero levels).
    let fh = TopicFilter::new("a/#").unwrap();
    assert!(fh.has_multi_wildcard());
    assert!(!fh.has_single_wildcard());
    assert!(fh.matches(&name("a")));
    assert!(fh.matches(&name("a/b")));
    assert!(fh.matches(&name("a/b/c/d")));
    assert!(!fh.matches(&name("b")));
    // Reject `#` when a literal parent prefix differs.
    assert!(!fh.matches(&name("x/y")));
    // First-level `#` rejects system topics; explicit `$SYS/#` matches.
    assert!(!TopicFilter::new("#").unwrap().matches(&name("$SYS/x")));
    let fs = TopicFilter::new("$SYS/#").unwrap();
    assert!(!fs.first_layer_is_wildcard());
    assert!(fs.matches(&name("$SYS/a/b")));
}

#[test]
fn topic_filter_misc_accessors() {
    let f = TopicFilter::new("a/+/b/#").unwrap();
    assert_eq!(f.as_str(), "a/+/b/#");
    assert_eq!(f.as_bytes(), b"a/+/b/#");
    assert!(f.has_single_wildcard());
    assert!(f.has_multi_wildcard());
    assert!(!f.first_layer_is_wildcard());
    let via: TopicFilter = bytes::Bytes::from_static(b"a/#").try_into().unwrap();
    assert!(via.has_multi_wildcard());
}
