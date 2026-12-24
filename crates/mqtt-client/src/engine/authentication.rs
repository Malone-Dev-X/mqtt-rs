//! Initial handshake validation keeps untrusted packets outside algorithm callbacks.

use bytes::Bytes;
use mqtt_proto::packet::{Auth, Connack};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::{ProtocolVersion, ReasonCode};

use crate::auth::{AuthSession, EnhancedAuth};
use crate::{ClientConfig, ClientConnectError, ClientError};

pub(super) fn validate_config(config: &ClientConfig) -> Result<(), ClientError> {
    if config.max_packet_size == 0 {
        return Err(
            mqtt_proto::ProtoError::MalformedProperty(PropertyId::MaximumPacketSize).into(),
        );
    }
    if config.receive_maximum == 0 {
        return Err(mqtt_proto::ProtoError::MalformedProperty(PropertyId::ReceiveMaximum).into());
    }
    // A zero byte budget rejects every QoS>0 publication (online and offline);
    // fail at connect instead of at the first publish.
    if config.outbound_queue_max_bytes == 0 || config.offline_queue_max_bytes == 0 {
        return Err(
            mqtt_proto::ProtoError::MalformedProperty(PropertyId::MaximumPacketSize).into(),
        );
    }
    if config.enhanced_auth.is_some() && config.protocol_version != ProtocolVersion::V5 {
        return Err(ClientError::Connect(ClientConnectError::Opaque(
            "enhanced authentication requires MQTT 5".into(),
        )));
    }
    if let Some(auth) = &config.enhanced_auth {
        mqtt_proto::validate::validate_utf8_string(auth.method().as_bytes())?;
    }
    Ok(())
}

pub(super) struct Authentication<'a> {
    config: &'a EnhancedAuth,
    session: Box<dyn AuthSession>,
}

impl<'a> Authentication<'a> {
    pub(super) fn start(
        config: &'a EnhancedAuth,
        props: &mut Properties,
    ) -> Result<Self, ClientError> {
        let mut session = config.start();
        let data = session.initial_data().map_err(|_| failed())?;
        validate_data(&data)?;
        let _ = props.insert(Property::AuthenticationMethod(config.method().into()));
        if !data.is_empty() {
            let _ = props.insert(Property::AuthenticationData(data));
        }
        Ok(Self { config, session })
    }

    pub(super) fn respond(&mut self, auth: Auth) -> Result<Auth, ClientError> {
        if auth.reason != ReasonCode::ContinueAuthentication || !self.matches(&auth.props) {
            return Err(ClientError::ProtocolViolation);
        }
        let data = self.session.respond(&auth.data).map_err(|_| failed())?;
        validate_data(&data)?;
        Ok(Auth {
            reason: ReasonCode::ContinueAuthentication,
            props: [Property::AuthenticationMethod(self.config.method().into())]
                .into_iter()
                .collect(),
            data,
        })
    }

    fn matches(&self, props: &Properties) -> bool {
        matches!(props.get(PropertyId::AuthenticationMethod),
            Some(Property::AuthenticationMethod(method)) if method == self.config.method())
    }
}

pub(super) fn finish(
    auth: &mut Option<Authentication<'_>>,
    ack: &Connack,
) -> Result<(), ClientError> {
    if ack.reason != ReasonCode::Success {
        return Err(ClientError::Rejected { reason: ack.reason });
    }
    if let Some(auth) = auth {
        if !auth.matches(&ack.props) {
            return Err(ClientError::ProtocolViolation);
        }
        let data = match ack.props.get(PropertyId::AuthenticationData) {
            Some(Property::AuthenticationData(data)) => data.clone(),
            _ => Bytes::new(),
        };
        auth.session.finish(&data).map_err(|_| failed())
    } else if ack.props.get(PropertyId::AuthenticationMethod).is_some()
        || ack.props.get(PropertyId::AuthenticationData).is_some()
    {
        Err(ClientError::ProtocolViolation)
    } else {
        Ok(())
    }
}

fn failed() -> ClientError {
    ClientError::Connect(ClientConnectError::Opaque(
        "enhanced authentication failed".into(),
    ))
}

fn validate_data(data: &Bytes) -> Result<(), ClientError> {
    // MQTT binary data has a two-byte length; the codec must never truncate it.
    if data.len() > usize::from(u16::MAX) {
        Err(failed())
    } else {
        Ok(())
    }
}
