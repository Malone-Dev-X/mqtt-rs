//! Transport connection, CONNECT/CONNACK negotiation, and Session reconciliation.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{Connack, Connect, PacketId, SubRequest, Subscribe};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_session::{Action, Session, SessionConfig, SessionRole};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::authentication::{Authentication, finish, validate_config};
use super::connection::Connection;
use super::subscriptions::PendingSubscriptions;
use crate::config::ClientConfig;
use crate::error::{ClientConnectError, ClientError};
use crate::persistence::{PersistenceHandle, StoredSubscription};

type ClientRead =
    FramedRead<tokio::io::ReadHalf<Box<dyn mqtt_transport::Stream>>, mqtt_codec::MqttCodec>;
type ClientWrite =
    FramedWrite<tokio::io::WriteHalf<Box<dyn mqtt_transport::Stream>>, mqtt_codec::MqttCodec>;

/// Authenticate one connection before reconciling any retained delivery state.
#[cfg(test)]
pub(super) async fn connect_once(
    cfg: &ClientConfig,
    previous: &mut Option<Session>,
) -> Result<(Connection, Vec<Action>), ClientError> {
    let persistence = crate::persistence::disabled_handle();
    connect_once_with_persistence(cfg, previous, &persistence)
        .await
        .map(|(connection, actions, _)| (connection, actions))
}

pub(super) async fn connect_once_with_persistence(
    cfg: &ClientConfig,
    previous: &mut Option<Session>,
    persistence: &PersistenceHandle,
) -> Result<(Connection, Vec<Action>, Option<String>), ClientError> {
    validate_config(cfg)?;
    let uri = mqtt_transport::MqttUri::parse(&cfg.uri).map_err(ClientError::from)?;
    let stream = mqtt_transport::connect(&uri, &cfg.transport_config)
        .await
        .map_err(ClientError::from)?;

    // Both read and write codecs use the configured protocol version; MQTT 5 CONNECT includes a separate properties section.
    let (rd, wr) = tokio::io::split(stream);
    let mut write = FramedWrite::new(
        wr,
        mqtt_codec::MqttCodec::with_default_limit(cfg.protocol_version),
    );
    let mut read = FramedRead::new(
        rd,
        mqtt_codec::MqttCodec::new(cfg.protocol_version, cfg.max_packet_size),
    );
    let ack = perform_handshake(cfg, &uri, &mut read, &mut write).await?;
    if ack.session_present && cfg.clean_start {
        return Err(ClientError::ProtocolViolation);
    }
    let assigned_client_id = adopt_assigned_client_id(cfg, &ack)?;
    if let Some(client_id) = &assigned_client_id {
        crate::persistence::lock(persistence).set_assigned_client_id(client_id)?;
    }

    // Continue with the negotiated version (MQTT 5 uses v5 readers/writers; MQTT 3.1.1 retains existing behavior).
    let scfg = session_config(cfg, &ack);
    write
        .encoder_mut()
        .set_outbound_max_packet_size(scfg.max_packet_size);
    let fresh_session = previous.is_none();
    let mut session = previous
        .take()
        .unwrap_or_else(|| Session::new(scfg.clone()));
    let now = std::time::Instant::now();
    if fresh_session {
        let saved = crate::persistence::lock(persistence);
        for state in saved.outbound() {
            session.restore_outbound(state, now)?;
        }
        for publish in saved.inbound() {
            session.restore_inbound(publish);
        }
    }
    let session_present = ack.session_present && !cfg.clean_start;
    if !session_present {
        crate::persistence::lock(persistence).requeue_session_exchanges()?;
    }
    let mut actions = session.reconnect(scfg, session_present, now);
    let mut connection = Connection {
        session,
        subscriptions: PendingSubscriptions::default(),
        persistence: persistence.clone(),
        write,
        read,
    };
    if !session_present {
        let saved = crate::persistence::lock(persistence).subscriptions();
        restore_subscriptions(&mut connection, saved, &mut actions, cfg)?;
    }
    Ok((connection, actions, assigned_client_id))
}

/// Validate and return an MQTT 5 Assigned Client Identifier for adoption on reconnect.
fn adopt_assigned_client_id(
    cfg: &ClientConfig,
    ack: &Connack,
) -> Result<Option<String>, ClientError> {
    if cfg.protocol_version != ProtocolVersion::V5 {
        return Ok(None);
    }
    let assigned = match ack.props.get(PropertyId::AssignedClientIdentifier) {
        Some(Property::AssignedClientIdentifier(id)) => Some(id),
        _ => None,
    };
    if cfg.client_id.is_empty() {
        return match assigned {
            Some(id) if id.is_empty() => Err(ClientError::ProtocolViolation),
            Some(id) => Ok(Some(id.clone())),
            None => Ok(None),
        };
    }
    if assigned.is_some() {
        return Err(ClientError::ProtocolViolation);
    }
    Ok(None)
}

fn restore_subscriptions(
    conn: &mut Connection,
    saved: Vec<StoredSubscription>,
    actions: &mut Vec<Action>,
    cfg: &ClientConfig,
) -> Result<(), ClientError> {
    for entry in saved {
        let StoredSubscription { filter, options } = entry;
        // Keep locally saved subscriptions out of the wire when the current CONNACK disables
        // a feature they require; a later connection with compatible capabilities restores them.
        if conn
            .session
            .server_capabilities()
            .validate_subscribe(&filter, &options)
            .is_err()
        {
            continue;
        }
        let props = if cfg.protocol_version == ProtocolVersion::V5 {
            options
                .subscription_id
                .map(Property::SubscriptionIdentifier)
                .into_iter()
                .collect()
        } else {
            Properties::new()
        };
        let mut packet = Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: filter.clone(),
                options,
            }],
            props,
        };
        conn.validate_packet(&Packet::Subscribe(packet.clone()))?;
        let Some(packet_id) =
            conn.subscriptions
                .register_restore(&mut conn.session, filter, options)
        else {
            continue;
        };
        packet.packet_id = packet_id;
        actions.push(Action::Send(Packet::Subscribe(packet)));
    }
    Ok(())
}

fn connect_properties(cfg: &ClientConfig) -> Properties {
    // Advertise local capabilities in MQTT 5 CONNECT (bidirectional flow control and Topic Alias, ADR-0017); ignored by v3.
    let mut props = Properties::new();
    if cfg.protocol_version == ProtocolVersion::V5 {
        let _ = props.insert(Property::ReceiveMaximum(cfg.receive_maximum));
        let _ = props.insert(Property::MaximumPacketSize(cfg.max_packet_size));
        if let Some(secs) = cfg.session_expiry_interval {
            let _ = props.insert(Property::SessionExpiryInterval(secs));
        }
        if let Some(max) = cfg.topic_alias_max {
            let _ = props.insert(Property::TopicAliasMaximum(max));
        }
    }
    props
}

fn connect_packet(cfg: &ClientConfig, uri: &mqtt_transport::MqttUri, props: Properties) -> Connect {
    let mut connect = Connect::new(cfg.protocol_version, cfg.client_id.clone())
        .clean_start(cfg.clean_start)
        .keep_alive(cfg.keep_alive)
        .props(props);
    // An explicit pair must not inherit the URI's password for another username.
    let explicit = cfg.username.is_some() || cfg.password.is_some();
    connect.username = if explicit {
        cfg.username.clone()
    } else {
        uri.username.clone()
    };
    connect.password = if explicit {
        cfg.password.clone()
    } else {
        uri.password.clone()
    }
    .map(bytes::Bytes::from);
    connect.will = cfg.will.clone();
    connect
}

async fn perform_handshake(
    cfg: &ClientConfig,
    uri: &mqtt_transport::MqttUri,
    read: &mut ClientRead,
    write: &mut ClientWrite,
) -> Result<Connack, ClientError> {
    let mut connect_props = connect_properties(cfg);
    // One budget covers CONNECT and every AUTH round, including stalled writes.
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut auth = cfg
            .enhanced_auth
            .as_ref()
            .map(|config| Authentication::start(config, &mut connect_props))
            .transpose()?;
        let connect = connect_packet(cfg, uri, connect_props);
        write
            .send(Packet::Connect(connect))
            .await
            .map_err(ClientError::from)?;
        exchange_handshake(&mut auth, read, write).await
    })
    .await
    .map_err(|_| {
        ClientError::Connect(ClientConnectError::Opaque(
            "authentication handshake timeout".into(),
        ))
    })?
}

async fn exchange_handshake(
    auth: &mut Option<Authentication<'_>>,
    read: &mut ClientRead,
    write: &mut ClientWrite,
) -> Result<Connack, ClientError> {
    loop {
        let packet = read
            .next()
            .await
            .ok_or_else(|| ClientError::Connect(ClientConnectError::Opaque("connack eof".into())))?
            .map_err(|_| ClientError::ProtocolViolation)?;
        match packet {
            Packet::Connack(ack) => {
                if matches!(
                    ack.props.get(PropertyId::MaximumPacketSize),
                    Some(Property::MaximumPacketSize(0))
                ) {
                    return Err(ClientError::ProtocolViolation);
                }
                finish(auth, &ack)?;
                return Ok(ack);
            }
            Packet::Auth(challenge) => {
                let response = auth
                    .as_mut()
                    .ok_or(ClientError::ProtocolViolation)?
                    .respond(challenge)?;
                write
                    .send(Packet::Auth(response))
                    .await
                    .map_err(ClientError::from)?;
            }
            _ => return Err(ClientError::ProtocolViolation),
        }
    }
}

fn session_config(cfg: &ClientConfig, ack: &Connack) -> SessionConfig {
    let mut scfg = SessionConfig::new(SessionRole::Client);
    scfg.protocol_version = cfg.protocol_version;
    if let Some(Property::MaximumPacketSize(max)) = ack.props.get(PropertyId::MaximumPacketSize) {
        scfg.max_packet_size = *max;
    }
    scfg.keep_alive = Duration::from_secs(u64::from(cfg.keep_alive));
    if let Some(Property::ServerKeepAlive(secs)) = ack.props.get(PropertyId::ServerKeepAlive) {
        scfg.keep_alive = Duration::from_secs(u64::from(*secs));
    }
    scfg.receive_maximum = cfg.receive_maximum;
    scfg.max_outbound_entries = cfg.outbound_queue_max_entries;
    scfg.max_outbound_bytes = cfg.outbound_queue_max_bytes;
    // CONNECT limits broker-to-client aliases; CONNACK independently limits client-to-broker aliases.
    if cfg.protocol_version == ProtocolVersion::V5 {
        scfg.inbound_topic_alias_max = cfg.topic_alias_max.unwrap_or(0);
        scfg.server_capabilities = mqtt_proto::ServerCapabilities::from_connack(&ack.props);
    }
    if let Some(Property::TopicAliasMaximum(max)) = ack.props.get(PropertyId::TopicAliasMaximum) {
        scfg.topic_alias_max = *max;
    }
    if let Some(Property::ReceiveMaximum(max)) = ack.props.get(PropertyId::ReceiveMaximum) {
        scfg.send_quota = *max;
    }
    scfg
}
