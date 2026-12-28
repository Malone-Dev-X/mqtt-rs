use super::*;
use crate::auth::{AclDecision, AuthResult, Identity};
use crate::config::StoreBackend;
use crate::error::BrokerError;
use crate::store::{InMemorySessionStore, StoredSession};
use mqtt_proto::packet::{Connect, SubRequest, SubscribeOptions};
use mqtt_proto::{ProtocolVersion, QoS, TopicFilter};
use mqtt_router::SharedStrategy;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

type TestResult = Result<(), Box<dyn std::error::Error>>;
type Factory = fn(BrokerConfig) -> Result<Arc<BrokerShared>, BrokerError>;

static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

struct ConfigFile(PathBuf);

impl ConfigFile {
    fn new(contents: &str) -> Result<Self, std::io::Error> {
        let id = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("mqtt-rs-factory-{}-{id}.json", std::process::id()));
        std::fs::write(&path, contents)?;
        Ok(Self(path))
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn factories() -> [Factory; 2] {
    [default_shared, shared_with_backend]
}

#[test]
fn both_factories_apply_auth_and_acl_profiles() -> TestResult {
    let entry =
        crate::auth_hash::new_auth_entry("alice", "s1", crate::auth_hash::AUTH_HASH_ITERATIONS);
    let auth = ConfigFile::new(&format!("{{\"users\":[{entry}]}}"))?;
    let acl = ConfigFile::new(
        r#"{"principals":[{"principal":"alice","publish":["safe/#"],"subscribe":["safe/+"]}]}"#,
    )?;
    for factory in factories() {
        let shared = factory(BrokerConfig {
            auth_file: Some(auth.0.to_string_lossy().into_owned()),
            acl_file: Some(acl.0.to_string_lossy().into_owned()),
            ..BrokerConfig::default()
        })?;
        let mut connect = Connect::new(ProtocolVersion::V311, "factory");
        assert_eq!(shared.auth.authenticate(&connect), AuthResult::Reject);
        connect.username = Some("alice".into());
        connect.password = Some("s1".into());
        assert_eq!(shared.auth.authenticate(&connect), AuthResult::Allow);
        let identity = Identity {
            principal: "alice".into(),
            client_id: "factory".into(),
            groups: Vec::new(),
        };
        assert_eq!(
            shared.acl.allow_publish(&identity, "safe/a"),
            AclDecision::Allow
        );
        assert_eq!(
            shared.acl.allow_publish(&identity, "private/a"),
            AclDecision::Deny
        );
        assert_eq!(
            shared.acl.allow_subscribe(&identity, "safe/+"),
            AclDecision::Allow
        );
        assert_eq!(
            shared.acl.allow_subscribe(&identity, "safe/#"),
            AclDecision::Deny
        );
    }
    Ok(())
}

#[test]
fn listener_security_overrides_global_authenticator_and_reload_is_atomic() -> TestResult {
    let users = ConfigFile::new(&format!(
        "{{\"users\":[{} , {}]}}",
        crate::auth_hash::new_auth_entry("alice", "s1", crate::auth_hash::AUTH_HASH_ITERATIONS),
        crate::auth_hash::new_auth_entry("bob", "s2", crate::auth_hash::AUTH_HASH_ITERATIONS),
    ))?;
    let listener = "mqtt://127.0.0.1:18830";
    let mut config = BrokerConfig {
        listeners: vec![listener.into()],
        allow_insecure_listener: true,
        listener_security: std::collections::BTreeMap::from([(
            listener.into(),
            crate::config::ListenerSecurityConfig {
                require_auth: Some(true),
                auth_file: Some(users.0.to_string_lossy().into_owned()),
                ..crate::config::ListenerSecurityConfig::default()
            },
        )]),
        ..BrokerConfig::default()
    };
    let shared = default_shared(config.clone())?;
    let mut connect = Connect::new(ProtocolVersion::V311, "listener");
    connect.username = Some("alice".into());
    connect.password = Some("s1".into());
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .authenticate(&connect),
        AuthResult::Allow
    );
    assert_eq!(
        shared.listener_security(None).0.authenticate(&connect),
        AuthResult::Allow
    );

    config.auth_file = Some("missing-auth.json".into());
    assert!(shared.apply_reload(&config).is_err());
    let replacement = ConfigFile::new(&format!(
        "{{\"users\":[{}]}}",
        crate::auth_hash::new_auth_entry(
            "alice",
            "changed",
            crate::auth_hash::AUTH_HASH_ITERATIONS
        ),
    ))?;
    let mut next = config.clone();
    next.auth_file = Some(replacement.0.to_string_lossy().into_owned());
    next.listener_security
        .get_mut(listener)
        .ok_or("missing listener override")?
        .auth_file = Some(replacement.0.to_string_lossy().into_owned());
    shared.apply_reload(&next)?;
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .authenticate(&connect),
        AuthResult::Reject
    );
    assert_eq!(
        shared.listener_security(None).0.authenticate(&connect),
        AuthResult::Reject
    );
    next.listener_security.clear();
    next.auth_file = Some(users.0.to_string_lossy().into_owned());
    shared.apply_reload(&next)?;
    next.listeners.clear();
    assert!(shared.apply_reload(&next).is_err());
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .authenticate(&connect),
        AuthResult::Allow
    );
    Ok(())
}

#[test]
fn apply_reload_rejects_startup_setting_changes_without_applying_security() -> TestResult {
    let original = ConfigFile::new(&format!(
        "{{\"users\":[{}]}}",
        crate::auth_hash::new_auth_entry("alice", "old", crate::auth_hash::AUTH_HASH_ITERATIONS),
    ))?;
    let replacement = ConfigFile::new(&format!(
        "{{\"users\":[{}]}}",
        crate::auth_hash::new_auth_entry("alice", "new", crate::auth_hash::AUTH_HASH_ITERATIONS),
    ))?;
    let config = BrokerConfig {
        listeners: vec!["mqtt://127.0.0.1:18833".into()],
        allow_insecure_listener: true,
        auth_file: Some(original.0.to_string_lossy().into_owned()),
        ..BrokerConfig::default()
    };
    let shared = default_shared(config.clone())?;
    let mut old = Connect::new(ProtocolVersion::V311, "reload-fixed");
    old.username = Some("alice".into());
    old.password = Some(b"old".to_vec().into());
    assert_eq!(
        shared.listener_security(None).0.authenticate(&old),
        AuthResult::Allow
    );

    let mut rejected = config.clone();
    rejected.auth_file = Some(replacement.0.to_string_lossy().into_owned());
    rejected.max_clients += 1;
    assert!(matches!(
        shared.apply_reload(&rejected),
        Err(BrokerError::Protocol(
            crate::error::BrokerProtocolError::InvalidReloadConfig
        ))
    ));
    assert_eq!(
        shared.listener_security(None).0.authenticate(&old),
        AuthResult::Allow
    );
    let mut new = Connect::new(ProtocolVersion::V311, "reload-fixed");
    new.username = Some("alice".into());
    new.password = Some(b"new".to_vec().into());
    assert_eq!(
        shared.listener_security(None).0.authenticate(&new),
        AuthResult::Reject
    );

    let mut security_only = config.clone();
    security_only.auth_file = Some(replacement.0.to_string_lossy().into_owned());
    shared.apply_reload(&security_only)?;
    assert_eq!(
        shared.listener_security(None).0.authenticate(&old),
        AuthResult::Reject
    );
    assert_eq!(
        shared.listener_security(None).0.authenticate(&new),
        AuthResult::Allow
    );
    Ok(())
}

#[test]
fn both_factories_reject_unreadable_or_malformed_profiles() -> TestResult {
    let invalid = ConfigFile::new("{invalid")?;
    let paths = [invalid.0.clone(), invalid.0.join("missing.json")];
    for factory in factories() {
        for path in &paths {
            for auth in [true, false] {
                let mut config = BrokerConfig::default();
                let field = if auth {
                    &mut config.auth_file
                } else {
                    &mut config.acl_file
                };
                *field = Some(path.to_string_lossy().into_owned());
                let error = factory(config).err().ok_or("invalid profile accepted")?;
                let BrokerError::Protocol(detail) = &error else {
                    return Err("profile failure changed category".into());
                };
                let source = std::error::Error::source(detail).ok_or("profile source lost")?;
                if path == &invalid.0 {
                    assert!(source.downcast_ref::<serde_json::Error>().is_some());
                } else {
                    assert!(source.downcast_ref::<std::io::Error>().is_some());
                }
            }
        }
    }
    Ok(())
}

#[test]
fn default_factory_ignores_backend_but_backend_factory_reports_open_failure() -> TestResult {
    let file = ConfigFile::new("not a directory")?;
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(file.0.join("broker.redb")),
        ..BrokerConfig::default()
    };
    let shared = default_shared(config.clone())?;
    shared
        .sessions
        .save_session(&StoredSession::new("memory", false))?;
    assert!(shared.sessions.load_session("memory")?.is_some());
    let error = shared_with_backend(config)
        .err()
        .ok_or("invalid backend accepted")?;
    assert!(matches!(error, BrokerError::Store(_)));
    #[cfg(feature = "redb-store")]
    assert!(
        std::error::Error::source(&error)
            .and_then(std::error::Error::source)
            .is_some()
    );
    Ok(())
}

#[test]
#[cfg(feature = "redb-store")]
fn replacing_any_store_handle_disables_the_joint_transaction() -> TestResult {
    let path = std::env::temp_dir().join(format!(
        "mqtt-rs-handle-replace-{}.redb",
        std::process::id()
    ));
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    };
    let mut shared = shared_with_backend(config.clone())?;
    assert!(shared.recovery_db().is_some());
    Arc::get_mut(&mut shared)
        .ok_or("shared not uniquely held")?
        .sessions = Arc::new(crate::store::InMemorySessionStore::default());
    assert!(shared.recovery_db().is_none());
    drop(shared);
    let mut shared = shared_with_backend(config.clone())?;
    Arc::get_mut(&mut shared)
        .ok_or("shared not uniquely held")?
        .messages = Arc::new(crate::store::InMemoryMessageStore::default());
    assert!(shared.recovery_db().is_none());
    drop(shared);
    let mut shared = shared_with_backend(config)?;
    Arc::get_mut(&mut shared)
        .ok_or("shared not uniquely held")?
        .retained = Arc::new(crate::store::InMemoryRetainedStore::default());
    assert!(shared.recovery_db().is_none());
    std::fs::remove_file(path)?;
    Ok(())
}

struct CountingAcl(AtomicU64);

impl Acl for CountingAcl {
    fn allow_publish(&self, _: &Identity, _: &str) -> AclDecision {
        AclDecision::Allow
    }

    fn allow_subscribe(&self, _: &Identity, _: &str) -> AclDecision {
        self.0.fetch_add(1, Ordering::Relaxed);
        AclDecision::Allow
    }
}

#[test]
fn builder_restores_each_subscription_once() -> TestResult {
    let sessions = Arc::new(InMemorySessionStore::default());
    sessions.save_session(
        &StoredSession::new("saved", false)
            .principal("alice")
            .subscriptions(vec![SubRequest {
                filter: TopicFilter::new("safe/+")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }]),
    )?;
    let acl = Arc::new(CountingAcl(AtomicU64::new(0)));
    let shared = BrokerShared::builder(BrokerConfig::default())
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .sessions(sessions)
        .acl(acl.clone())
        .build()?;
    assert_eq!(acl.0.load(Ordering::Relaxed), 1);
    assert_eq!(shared.router.client_filters("saved"), ["safe/+"]);
    Ok(())
}

struct ExternalAuth {
    groups: Vec<String>,
    deny_all: bool,
}

impl crate::auth::Authenticator for ExternalAuth {
    fn authenticate(&self, connect: &Connect) -> crate::auth::AuthResult {
        if self.deny_all || connect.username.as_deref() != Some("external") {
            crate::auth::AuthResult::Reject
        } else {
            crate::auth::AuthResult::Allow
        }
    }

    fn identity_groups(&self, _connect: &Connect, _principal: &str) -> Vec<String> {
        self.groups.clone()
    }
}

#[test]
fn injected_listener_auth_overrides_config_and_survives_reload() -> TestResult {
    let listener = "mqtt://127.0.0.1:18831";
    let mut config = BrokerConfig {
        listeners: vec![listener.into()],
        allow_insecure_listener: true,
        listener_security: std::collections::BTreeMap::from([(
            listener.into(),
            crate::config::ListenerSecurityConfig {
                require_auth: Some(true),
                auth_file: Some("missing-listener-auth.json".into()),
                ..crate::config::ListenerSecurityConfig::default()
            },
        )]),
        ..BrokerConfig::default()
    };
    let external: Arc<dyn crate::auth::Authenticator> = Arc::new(ExternalAuth {
        groups: vec!["ops".into()],
        deny_all: false,
    });
    let shared = BrokerShared::builder(config.clone())
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .listener_auth(listener, Arc::clone(&external))
        .build()?;
    let mut connect = Connect::new(ProtocolVersion::V311, "listener-ext");
    connect.username = Some("external".into());
    connect.password = Some(b"ignored".to_vec().into());
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .authenticate(&connect),
        AuthResult::Allow
    );
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .identity_groups(&connect, "external"),
        vec!["ops".to_string()]
    );

    // Reload keeps the injected listener authenticator even while the config path stays missing.
    shared.apply_reload(&config)?;
    assert_eq!(
        shared
            .listener_security(Some(listener))
            .0
            .authenticate(&connect),
        AuthResult::Allow
    );

    config.listeners.push("mqtt://127.0.0.1:18832".into());
    assert!(shared.apply_reload(&config).is_err());
    Ok(())
}

#[test]
fn unknown_injected_listener_is_a_typed_builder_error() -> TestResult {
    let error = BrokerShared::builder(BrokerConfig::default())
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .listener_auth(
            "mqtt://127.0.0.1:19999",
            Arc::new(ExternalAuth {
                groups: Vec::new(),
                deny_all: true,
            }),
        )
        .build()
        .err()
        .ok_or("unknown listener accepted")?;
    assert!(matches!(
        error,
        BrokerError::Builder(crate::BrokerBuilderError::UnknownListener(_))
    ));
    Ok(())
}

#[test]
fn production_guard_recognizes_injected_auth_and_acl() -> TestResult {
    let listener = "mqtt://127.0.0.1:18833";
    let config = BrokerConfig {
        listeners: vec![listener.into()],
        require_auth: true,
        ..BrokerConfig::default()
    };
    let shared = BrokerShared::builder(config)
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .auth(Arc::new(ExternalAuth {
            groups: Vec::new(),
            deny_all: true,
        }))
        .acl(Arc::new(crate::AllowAllAcl))
        .listener_auth(
            listener,
            Arc::new(ExternalAuth {
                groups: Vec::new(),
                deny_all: false,
            }),
        )
        .build()?;
    // Loopback + injected auth + configured ACL path counts as production-safe.
    assert!(shared.is_production_safe());

    let unsafe_config = BrokerConfig {
        listeners: vec!["mqtt://0.0.0.0:18834".into()],
        require_auth: true,
        acl_file: None,
        ..BrokerConfig::default()
    };
    let shared = BrokerShared::builder(unsafe_config)
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .auth(Arc::new(ExternalAuth {
            groups: Vec::new(),
            deny_all: true,
        }))
        .acl(Arc::new(crate::AllowAllAcl))
        .build()?;
    assert!(!shared.is_production_safe());
    Ok(())
}
