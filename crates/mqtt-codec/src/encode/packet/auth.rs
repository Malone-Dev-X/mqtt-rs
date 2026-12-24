//! Explicit Authentication Data properties take precedence over convenience data.

use mqtt_proto::packet::Auth;
use mqtt_proto::properties::Property;

use crate::encode::properties::encode_properties;
use crate::encode::wire::WireSink;
use crate::error::CodecError;

pub(super) fn encode_auth<S: WireSink>(a: &Auth, body: &mut S) -> Result<(), CodecError> {
    let mut props = a.props.clone();
    if !a.data.is_empty()
        && props
            .get(mqtt_proto::PropertyId::AuthenticationData)
            .is_none()
    {
        props.insert(Property::AuthenticationData(a.data.clone()))?;
    }
    body.put_u8(a.reason as u8);
    encode_properties(&props, body);
    Ok(())
}
