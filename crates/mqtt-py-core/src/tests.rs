//! Core tests: pure logic, **no Python interpreter required** (no pyo3 dependency).

use std::sync::{Arc, Mutex};

use crate::{build_props, lock_or_recover, parse_protocol_version, user_props};

/// Version parsing: all paho aliases and invalid-value rejection.
#[test]
fn protocol_version_parse() {
    use mqtt_proto::ProtocolVersion::*;
    assert_eq!(parse_protocol_version("3").ok(), Some(V31));
    assert_eq!(parse_protocol_version("3.1").ok(), Some(V31));
    assert_eq!(parse_protocol_version("3.1.1").ok(), Some(V311));
    assert_eq!(parse_protocol_version("4").ok(), Some(V311));
    assert_eq!(parse_protocol_version("5").ok(), Some(V5));
    assert_eq!(parse_protocol_version("5.0").ok(), Some(V5));
    assert!(parse_protocol_version("9.9").is_err());
    assert!(parse_protocol_version("").is_err());
}

/// User Property round-trip (build_props ↔ user_props).
#[test]
fn user_property_roundtrip() {
    let props = build_props(&[("k".into(), "v".into()), ("a".into(), "b".into())]);
    let back = user_props(&props);
    assert!(back.contains(&("k".to_string(), "v".to_string())));
    assert_eq!(back.len(), 2);
}

/// build_props with an empty list → empty Properties (no entries inserted).
#[test]
fn build_props_empty() {
    assert_eq!(build_props(&[]).iter().count(), 0);
}

/// Recovery: a healthy lock can be acquired.
#[test]
fn lock_or_recover_clean() {
    let m = Mutex::new(false);
    let mut g = lock_or_recover(&m);
    *g = true;
    assert!(*g);
}

/// Recovery: after a thread panic poisons the lock, lock_or_recover retrieves its value without panic.
#[test]
#[allow(clippy::panic)]
fn lock_or_recover_poisoned() {
    let m = Arc::new(Mutex::new(0));
    let m2 = Arc::clone(&m);
    let _ = std::thread::spawn(move || {
        // Acquire via lock_or_recover (no unwrap), then panic to poison the mutex;
        // this test needs panic: only unwind poisons locks (abort would kill the process).
        let _g = lock_or_recover(&m2);
        panic!("poison the lock");
    })
    .join();
    // Lock is poisoned; recover the value without panic.
    let mut g = lock_or_recover(&m);
    *g += 1;
    assert_eq!(*g, 1);
}
