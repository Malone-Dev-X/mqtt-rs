//! Typed domain errors adapted to the selected presentation language.
mod broker;
mod client;
mod protocol;
mod transport;

use mqtt_i18n::{Localizer, Value, sanitize_diagnostic};

struct Presenter<'a>(&'a Localizer);

impl Presenter<'_> {
    fn text(&self, id: &str) -> String {
        self.0.text(id)
    }

    fn detail(&self, id: &str, detail: &str) -> String {
        let detail = sanitize_diagnostic(detail);
        self.0.format(id, &[("detail", Value::Text(&detail))])
    }

    fn cause(&self, error: &(dyn std::error::Error + 'static)) -> String {
        macro_rules! typed {
            ($type:ty, $method:ident) => {
                if let Some(error) = error.downcast_ref::<$type>() {
                    return self.$method(error);
                }
            };
        }
        typed!(mqtt_client::ClientError, client);
        typed!(mqtt_client::ClientConnectError, connect);
        typed!(mqtt_client::ClientCodecError, client_codec);
        typed!(mqtt_codec::CodecError, codec);
        typed!(mqtt_session::SessionError, session);
        typed!(mqtt_transport::TransportError, transport);
        typed!(mqtt_transport::TlsConfigError, tls_config);
        typed!(mqtt_broker::BrokerError, broker);
        typed!(mqtt_broker::BrokerProtocolError, broker_protocol);
        typed!(mqtt_broker::BrokerTransportError, broker_transport);
        typed!(mqtt_broker::BrokerStoreError, store);
        typed!(mqtt_broker::BrokerBuilderError, builder);
        typed!(mqtt_proto::ProtoError, proto);
        sanitize_diagnostic(&error.to_string())
    }
}

pub fn proto(error: &mqtt_proto::ProtoError) -> String {
    Presenter(super::localizer()).proto(error)
}

pub fn client(error: &mqtt_client::ClientError) -> String {
    Presenter(super::localizer()).client(error)
}

pub fn broker(error: &mqtt_broker::BrokerError) -> String {
    Presenter(super::localizer()).broker(error)
}

pub fn transport(error: &mqtt_transport::TransportError) -> String {
    Presenter(super::localizer()).transport(error)
}

pub(crate) fn cause(error: &(dyn std::error::Error + 'static)) -> String {
    Presenter(super::localizer()).cause(error)
}

/// Authentication and ACL internals remain inspectable but are never rendered.
pub(crate) fn hide_sources(error: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(mqtt_broker::BrokerError::Protocol(error)) = error.downcast_ref() {
        broker::private_protocol(error)
    } else if let Some(error) = error.downcast_ref::<mqtt_broker::BrokerProtocolError>() {
        broker::private_protocol(error)
    } else {
        false
    }
}

#[cfg(test)]
mod tests;
