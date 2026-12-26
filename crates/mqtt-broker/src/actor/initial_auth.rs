//! Initial authentication runs before admission can alter any connection or Session.

use bytes::Bytes;
use futures::StreamExt;
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Auth, Connack, Connect};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{Packet, ProtocolVersion, ReasonCode};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::actions::send_packet;

use std::sync::Arc;

use crate::auth::{AuthResult, Authenticator};
use crate::broker_shared::BrokerShared;
use crate::error::{BrokerError, BrokerProtocolError};

pub(super) async fn authenticate(
    _shared: &BrokerShared,
    connect: &Connect,
    read: &mut FramedRead<impl AsyncRead + Unpin, MqttCodec>,
    write: &mut FramedWrite<impl AsyncWrite + Unpin, MqttCodec>,
    auth: &Arc<dyn Authenticator>,
) -> Result<Bytes, BrokerError> {
    let method = match connect.props.get(PropertyId::AuthenticationMethod) {
        Some(Property::AuthenticationMethod(method))
            if connect.protocol_version == ProtocolVersion::V5 =>
        {
            Some(method)
        }
        _ => None,
    };
    if method.is_none() && connect.props.get(PropertyId::AuthenticationData).is_some() {
        return reject(connect, write, ReasonCode::ProtocolError).await;
    }
    let exchange = method.and_then(|_| auth.begin_enhanced_auth(connect));
    let Some(mut exchange) = exchange else {
        return if auth.authenticate(connect) == AuthResult::Allow {
            Ok(Bytes::new())
        } else {
            reject(
                connect,
                write,
                if connect.protocol_version == ProtocolVersion::V5 {
                    ReasonCode::NotAuthorized
                } else {
                    ReasonCode::BadUserNamePassword
                },
            )
            .await
        };
    };
    let mut data = match connect.props.get(PropertyId::AuthenticationData) {
        Some(Property::AuthenticationData(data)) => data.clone(),
        _ => Bytes::new(),
    };
    loop {
        let reply = exchange.step(&data);
        if reply.result != AuthResult::Reject && reply.data.len() > usize::from(u16::MAX) {
            return reject(connect, write, ReasonCode::ImplementationSpecificError).await;
        }
        match reply.result {
            AuthResult::Allow => return Ok(reply.data),
            AuthResult::Reject => return reject(connect, write, ReasonCode::NotAuthorized).await,
            AuthResult::Continue => {}
        }
        let props = connect
            .props
            .get(PropertyId::AuthenticationMethod)
            .cloned()
            .into_iter()
            .collect();
        let challenge = Packet::Auth(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props,
            data: reply.data,
        });
        if !packet_fits(connect, &challenge)? {
            return reject(connect, write, ReasonCode::PacketTooLarge).await;
        }
        send_packet(write, challenge).await?;
        match read.next().await {
            Some(Ok(Packet::Auth(auth)))
                if auth.reason == ReasonCode::ContinueAuthentication
                    && auth.props.get(PropertyId::AuthenticationMethod)
                        == connect.props.get(PropertyId::AuthenticationMethod) =>
            {
                data = auth.data;
            }
            Some(Ok(Packet::Disconnect(_))) | None => {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::InitialAuthenticationCancelled,
                ));
            }
            Some(Err(_)) => {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::MalformedAuthenticationPacket,
                ));
            }
            _ => return reject(connect, write, ReasonCode::ProtocolError).await,
        }
    }
}

pub(super) async fn reject<T>(
    connect: &Connect,
    write: &mut FramedWrite<impl AsyncWrite + Unpin, MqttCodec>,
    reason: ReasonCode,
) -> Result<T, BrokerError> {
    let packet = Packet::Connack(Connack {
        session_present: false,
        reason,
        props: Properties::new(),
    });
    if packet_fits(connect, &packet)? {
        let _ = send_packet(write, packet).await;
    }
    Err(BrokerError::AuthenticationFailed)
}

pub(super) fn packet_fits(connect: &Connect, packet: &Packet) -> Result<bool, BrokerError> {
    if connect.protocol_version != ProtocolVersion::V5 {
        return Ok(true);
    }
    let Some(Property::MaximumPacketSize(max)) = connect.props.get(PropertyId::MaximumPacketSize)
    else {
        return Ok(true);
    };
    let size = mqtt_codec::encoded_packet_len(packet, ProtocolVersion::V5)
        .map_err(|_| BrokerError::Protocol(BrokerProtocolError::InvalidAuthenticationOutput))?;
    Ok(size as u64 <= u64::from(*max))
}
