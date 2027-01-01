use super::*;

#[test]
fn zero_alias_is_rejected_even_with_a_nonempty_topic() {
    let mut session = Session::new(SessionConfig {
        inbound_topic_alias_max: 4,
        ..SessionConfig::new(SessionRole::Server)
    });
    let actions = session.handle(Event::Inbound(alias_publish("alias/zero", Some(0))), base());
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Close(CloseReason::TopicAliasInvalid)))
    );
}

#[test]
fn reconnect_does_not_restore_inbound_alias_mappings() {
    let config = SessionConfig {
        inbound_topic_alias_max: 4,
        ..SessionConfig::new(SessionRole::Server)
    };
    let mut session = Session::new(config.clone());
    let now = base();
    session.handle(Event::Inbound(alias_publish("alias/old", Some(1))), now);
    session.reconnect(config, true, now);
    let actions = session.handle(Event::Inbound(empty_topic_alias(1)), now);
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Close(CloseReason::ProtocolError)))
    );
}
