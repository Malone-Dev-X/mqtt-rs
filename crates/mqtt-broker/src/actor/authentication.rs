//! Connection-scoped MQTT 5 reauthentication ordering and authenticator dispatch.

use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Auth, Connect, Disconnect};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::{Packet, ProtocolVersion};
use std::sync::Arc;
use tokio_util::codec::FramedWrite;

use super::actions::send_packet;

use crate::auth::{AuthResult, Authenticator, Identity};
use crate::error::BrokerError;

enum Phase {
    Ready,
    Challenged,
}

pub(super) struct Reauthentication {
    method: Option<String>,
    phase: Phase,
}

impl Reauthentication {
    pub(super) fn new(connect: &Connect) -> Self {
        let method = match connect.props.get(PropertyId::AuthenticationMethod) {
            Some(Property::AuthenticationMethod(method))
                if connect.protocol_version == ProtocolVersion::V5 =>
            {
                Some(method.clone())
            }
            _ => None,
        };
        Self {
            method,
            phase: Phase::Ready,
        }
    }

    fn accepts(&self, auth: &Auth) -> bool {
        let Some(method) = &self.method else {
            return false;
        };
        let expected = match self.phase {
            Phase::Ready => ReasonCode::Reauthenticate,
            Phase::Challenged => ReasonCode::ContinueAuthentication,
        };
        auth.reason == expected
            && matches!(auth.props.get(PropertyId::AuthenticationMethod),
                Some(Property::AuthenticationMethod(received)) if received == method)
    }

    /// Validate protocol state before exposing client data to the credential policy.
    pub(super) async fn handle(
        &mut self,
        authenticator: &Arc<dyn Authenticator>,
        identity: &Identity,
        auth: &Auth,
        write: &mut FramedWrite<impl tokio::io::AsyncWrite + Unpin, MqttCodec>,
    ) -> Result<bool, BrokerError> {
        let (response, close) = if !self.accepts(auth) {
            crate::metrics::incr_counter("mqtt_protocol_errors_total", &[]);
            (disconnect(ReasonCode::ProtocolError), true)
        } else {
            let reply = authenticator.auth_challenge(identity, auth.data.as_ref());
            match reply.result {
                AuthResult::Reject => (disconnect(ReasonCode::NotAuthorized), true),
                _ if reply.data.len() > usize::from(u16::MAX) => {
                    (disconnect(ReasonCode::ImplementationSpecificError), true)
                }
                verdict => {
                    let reason = match verdict {
                        AuthResult::Continue => {
                            self.phase = Phase::Challenged;
                            ReasonCode::ContinueAuthentication
                        }
                        _ => {
                            self.phase = Phase::Ready;
                            ReasonCode::Success
                        }
                    };
                    // AUTH requires the same method on every round.
                    let props = auth
                        .props
                        .get(PropertyId::AuthenticationMethod)
                        .cloned()
                        .into_iter()
                        .collect();
                    (
                        Packet::Auth(Auth {
                            reason,
                            props,
                            data: reply.data,
                        }),
                        false,
                    )
                }
            }
        };
        send_packet(write, response).await?;
        Ok(close)
    }
}

fn disconnect(reason: ReasonCode) -> Packet {
    Packet::Disconnect(Disconnect {
        reason,
        props: Properties::new(),
    })
}
