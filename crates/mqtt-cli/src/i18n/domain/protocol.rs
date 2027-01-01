use super::Presenter;

impl Presenter<'_> {
    pub(super) fn proto(&self, error: &mqtt_proto::ProtoError) -> String {
        use mqtt_proto::ProtoError as E;
        use mqtt_proto::{MalformedErrorDetail as M, ProtocolErrorDetail as P};
        let (id, data) = match error {
            E::WildcardInTopicName(v) => ("cli-proto-wildcard", v.clone()),
            E::InvalidTopicLayer(v) => ("cli-proto-layer", v.clone()),
            E::InvalidHashPosition(v) => ("cli-proto-hash", v.clone()),
            E::InvalidUtf8 => return self.text("cli-proto-utf8"),
            E::StringTooLong => return self.text("cli-proto-string-length"),
            E::MalformedVarint => return self.text("cli-proto-varint"),
            E::ZeroPacketId => return self.text("cli-proto-packet-id"),
            E::UnsupportedProtocol { name, level } => {
                ("cli-proto-unsupported", format!("{name}/{level}"))
            }
            E::LegacyMqtt31Rejected => return self.text("cli-proto-legacy"),
            E::ReasonNotAllowed { code, kind } => ("cli-proto-reason", format!("{code} ({kind})")),
            E::PropertyNotAllowed(id) => ("cli-proto-property", format!("{id:?}")),
            E::DuplicateProperty(id) => ("cli-proto-duplicate", format!("{id:?}")),
            E::MalformedProperty(id) => ("cli-proto-property-value", format!("{id:?}")),
            E::ProtocolError(detail) => {
                return self.text(match detail {
                    P::TopicLayerLimitExceeded => "cli-proto-topic-depth",
                    P::TopicFilterLayerLimitExceeded => "cli-proto-filter-depth",
                    P::PublishQosReserved => "cli-proto-publish-qos-reserved",
                    P::InvalidQosValue => "cli-proto-invalid-qos",
                    P::NoSubscriptionPacketId => "cli-proto-subscription-packet-id",
                    _ => return self.text("cli-proto-protocol"),
                });
            }
            E::Malformed(detail) => {
                return self.text(match detail {
                    M::UnreachableQosBits => "cli-proto-qos-bits",
                    M::PublishQosReserved => "cli-proto-publish-qos-reserved",
                    M::UnknownPacketType => "cli-proto-unknown-packet-type",
                    M::UnknownPropertyId => "cli-proto-unknown-property-id",
                    M::PayloadFormatIndicatorOutOfRange => "cli-proto-payload-format",
                    M::ConnectReservedFlag => "cli-proto-connect-reserved",
                    M::ConnectPasswordWithoutUsername => "cli-proto-connect-password",
                    M::ConnectWillFlagsWithoutWill => "cli-proto-connect-will-flags",
                    M::ConnackReservedFlags => "cli-proto-connack-reserved",
                    M::ConnackSessionPresentWithError => "cli-proto-connack-session-present",
                    M::ConnackReasonCode => "cli-proto-connack-reason",
                    M::SubscribeReservedBits => "cli-proto-subscribe-reserved",
                    M::UnknownSubackReasonCode => "cli-proto-suback-reason",
                    M::SubackReasonCodeOutOfRange => "cli-proto-suback-reason-range",
                    M::SubackEntryCountMismatch => "cli-proto-suback-count",
                    M::UnsubackEntryCountMismatch => "cli-proto-unsuback-count",
                    M::AuthV5Only => "cli-proto-auth-v5",
                    M::PublishPacketIdRequired => "cli-proto-publish-packet-id",
                    M::PublishDupWithQos0 => "cli-proto-publish-dup-qos0",
                    M::TrailingPacketData => "cli-proto-trailing-data",
                    M::EmptySubscriptionPayload => "cli-proto-empty-subscription",
                    M::InvalidSubscriptionOptions => "cli-proto-subscription-options",
                    _ => return self.text("cli-proto-protocol"),
                });
            }
            E::ClientIdNotValid => return self.text("cli-proto-client-id"),
            _ => {
                return self.detail("cli-unexpected-error", &error.to_string());
            }
        };
        self.detail(id, &data)
    }
}
