//! Authenticate and serialize an authorized connection handoff before changing session state.

use std::sync::Arc;

use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Connack, Connect};
use mqtt_proto::properties::{Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion, ReasonCode};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::handshake::{assign_client_id, connack_properties};
use super::initial_auth::{authenticate, packet_fits, reject};
use crate::auth::{Acl, AclDecision, Authenticator, Identity};
use crate::broker_shared::BrokerShared;
use crate::error::{BrokerError, BrokerProtocolError};
use crate::registry::AdmissionLease;

pub(super) struct Admission<'a> {
    pub identity: Identity,
    pub lease: AdmissionLease<'a>,
    pub slot: tokio::sync::OwnedSemaphorePermit,
    pub connack: Connack,
}

pub(super) async fn admit<'a>(
    shared: &'a BrokerShared,
    connect: &Connect,
    remote: &str,
    read: &mut FramedRead<impl AsyncRead + Unpin, MqttCodec>,
    write: &mut FramedWrite<impl AsyncWrite + Unpin, MqttCodec>,
    auth: &Arc<dyn Authenticator>,
    acl: &Arc<dyn Acl>,
) -> Result<Admission<'a>, BrokerError> {
    tokio::select! {
        biased;
            _ = shared.stopping() => Err(BrokerError::Protocol(BrokerProtocolError::ConnectionAdmissionStopped)),
        result = tokio::time::timeout(shared.config.connect_timeout,
            authorize(shared, connect, remote, read, write, auth, acl)) => {
                result.map_err(|_| BrokerError::Protocol(BrokerProtocolError::ConnectionAdmissionTimeout))?
        }
    }
}

async fn authorize<'a>(
    shared: &'a BrokerShared,
    connect: &Connect,
    remote: &str,
    read: &mut FramedRead<impl AsyncRead + Unpin, MqttCodec>,
    write: &mut FramedWrite<impl AsyncWrite + Unpin, MqttCodec>,
    auth: &Arc<dyn Authenticator>,
    acl: &Arc<dyn Acl>,
) -> Result<Admission<'a>, BrokerError> {
    if connect.protocol_version == ProtocolVersion::V5 {
        let max = match connect.props.get(PropertyId::MaximumPacketSize) {
            Some(Property::MaximumPacketSize(0)) => {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::ZeroMaximumPacketSize,
                ));
            }
            Some(Property::MaximumPacketSize(max)) => *max,
            _ => u32::MAX,
        };
        write.encoder_mut().set_outbound_max_packet_size(max);
    }
    // The exchange must finish before acquiring a lease or disturbing an old connection.
    let auth_data = authenticate(shared, connect, read, write, auth).await?;
    if connect.validate_client_id().is_err() {
        return reject(connect, write, ReasonCode::ClientIdNotValid).await;
    }
    let assigned_client_id = connect.client_id.is_empty();
    let mut identity = Identity {
        principal: connect
            .username
            .clone()
            .unwrap_or_else(|| "anonymous".into()),
        client_id: if assigned_client_id {
            assign_client_id(remote)
        } else {
            connect.client_id.clone()
        },
        groups: Vec::new(),
    };
    identity.groups =
        crate::auth::normalize_groups(auth.identity_groups(connect, &identity.principal));
    let mut props = connack_properties(shared, connect, assigned_client_id, &identity.client_id);
    if !auth_data.is_empty() {
        let _ = props.insert(Property::AuthenticationData(auth_data));
    }
    let connack = Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props,
    };
    // Session Present changes no length; reject an unsendable proof before takeover or recovery.
    if !packet_fits(connect, &Packet::Connack(connack.clone()))? {
        return reject(connect, write, ReasonCode::PacketTooLarge).await;
    }
    let lease = shared.registry.admission(&identity.client_id).await;
    if connect
        .will
        .as_ref()
        .is_some_and(|will| acl.allow_publish_topic(&identity, &will.topic) == AclDecision::Deny)
    {
        return reject(connect, write, ReasonCode::NotAuthorized).await;
    }
    let active = shared.registry.get(&identity.client_id);
    if active
        .as_ref()
        .is_some_and(|old| old.principal != identity.principal)
        || !owns_stored_session(shared, &identity).await?
    {
        return reject(connect, write, ReasonCode::NotAuthorized).await;
    }
    let slot = if let Some(old) = active {
        old.disconnect(0x8e);
        old.wait_finished().await;
        // The old actor's final snapshot is now stable, including its principal.
        if !owns_stored_session(shared, &identity).await? {
            return reject(connect, write, ReasonCode::NotAuthorized).await;
        }
        shared
            .connection_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| BrokerError::Protocol(BrokerProtocolError::ConnectionAdmissionClosed))?
    } else {
        match shared.connection_slots.clone().try_acquire_owned() {
            Ok(slot) => slot,
            Err(_) => {
                crate::metrics::incr_counter("mqtt_connections_rejected_total", &[]);
                return reject(connect, write, ReasonCode::ServerUnavailable).await;
            }
        }
    };
    Ok(Admission {
        identity,
        lease,
        slot,
        connack,
    })
}

async fn owns_stored_session(
    shared: &BrokerShared,
    identity: &Identity,
) -> Result<bool, BrokerError> {
    let client_id = identity.client_id.clone();
    Ok(shared
        .sessions_off_thread(move |s| s.load_session(&client_id))
        .await?
        .is_none_or(|stored| {
            stored
                .expiry_at
                .is_some_and(|at| std::time::Instant::now() >= at)
                || stored.principal.as_deref() == Some(identity.principal.as_str())
        }))
}
