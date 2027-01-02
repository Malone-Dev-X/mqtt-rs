//! Validation and decoding of persisted payloads into observable store state.

use std::collections::VecDeque;

use bytes::Bytes;
use mqtt_codec::properties_from_bytes;
use mqtt_proto::packet::{Publish, SubscribeOptions};
use mqtt_proto::properties::validate_packet_properties;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Message, Packet, PacketId, Properties, QoS, checked_str};
use mqtt_session::{OutboundPhase, StoredOutbound};

use super::super::StoredSubscription;
use super::reader::Reader;
use super::{
    Decoded, HEADER_LEN, IDENTITY_LEN, LEGACY_MAGIC, MAGIC, MAX_SUBSCRIPTION_ID, MAX_TOPIC_LEVELS,
    fnv1a,
};

fn phase_from_tag(tag: u8) -> Result<OutboundPhase, String> {
    match tag {
        0 => Ok(OutboundPhase::AwaitingPuback),
        1 => Ok(OutboundPhase::AwaitingPubrec),
        2 => Ok(OutboundPhase::AwaitingPubcomp),
        other => Err(format!("invalid outbound phase {other}")),
    }
}

fn decode_message(
    reader: &mut Reader<'_>,
    require_qos_nonzero: bool,
) -> Result<(TopicName, Bytes, QoS, bool, Properties), String> {
    let topic_text = reader.string()?;
    if topic_text.is_empty() {
        return Err("empty publication topic".into());
    }
    let topic = TopicName::new(&topic_text)
        .map_err(|error| format!("invalid publication topic {topic_text:?}: {error}"))?;
    if topic.levels() > MAX_TOPIC_LEVELS {
        return Err("publication topic exceeds level limit".into());
    }
    let payload = Bytes::copy_from_slice(reader.blob()?);
    let qos = QoS::parse_strict(reader.u8()?).map_err(|error| error.to_string())?;
    if require_qos_nonzero && qos == QoS::AtMostOnce {
        return Err("persisted QoS 1/2 publication has QoS 0".into());
    }
    let retain = reader.boolean()?;
    let properties = properties_from_bytes(reader.blob()?)
        .map_err(|error| format!("invalid publication properties: {error}"))?;
    Ok((topic, payload, qos, retain, properties))
}

fn validate_properties(
    topic: TopicName,
    payload: Bytes,
    qos: QoS,
    retain: bool,
    properties: Properties,
    packet_id: Option<PacketId>,
) -> Result<Publish, String> {
    let publish = Publish::new(topic, payload, qos)
        .packet_id(packet_id)
        .retain(retain)
        .props(properties);
    validate_packet_properties(&Packet::Publish(publish.clone()))
        .map_err(|error| format!("invalid publication properties: {error}"))?;
    Ok(publish)
}

pub(in crate::persistence) fn decode(
    bytes: &[u8],
    expected_identity: &[u8; IDENTITY_LEN],
) -> Result<Decoded, String> {
    if bytes.len() < HEADER_LEN {
        return Err("file is shorter than the header".into());
    }
    let legacy = if &bytes[..MAGIC.len()] == MAGIC {
        false
    } else if &bytes[..MAGIC.len()] == LEGACY_MAGIC {
        true
    } else {
        return Err("unrecognized magic or version".into());
    };
    let identity = &bytes[MAGIC.len()..MAGIC.len() + IDENTITY_LEN];
    if identity != expected_identity {
        return Err("store belongs to a different client configuration".into());
    }
    let checksum_start = MAGIC.len() + IDENTITY_LEN;
    let checksum_bytes: [u8; 8] = bytes[checksum_start..HEADER_LEN]
        .try_into()
        .map_err(|_| "truncated checksum".to_owned())?;
    let expected = u64::from_le_bytes(checksum_bytes);
    let payload = &bytes[HEADER_LEN..];
    if fnv1a(payload) != expected {
        return Err("checksum mismatch".into());
    }

    let mut reader = Reader::new(payload);
    let assigned_client_id = if legacy {
        None
    } else {
        match reader.u8()? {
            0 => None,
            1 => {
                let id = reader.string()?;
                if id.is_empty() {
                    return Err("empty assigned client identifier".into());
                }
                checked_str(id.as_bytes())
                    .map_err(|error| format!("invalid assigned client identifier: {error}"))?;
                Some(id)
            }
            other => return Err(format!("invalid assigned client identifier tag {other}")),
        }
    };
    let subscription_count = reader.count()?;
    let mut subscriptions = Vec::new();
    for _ in 0..subscription_count {
        let filter_text = reader.string()?;
        let filter = TopicFilter::new(&filter_text)
            .map_err(|error| format!("invalid subscription filter {filter_text:?}: {error}"))?;
        let qos = QoS::parse_strict(reader.u8()?).map_err(|error| error.to_string())?;
        let no_local = reader.boolean()?;
        let retain_as_published = reader.boolean()?;
        let retain_handling = reader.u8()?;
        let subscription_id = match reader.u8()? {
            0 => {
                let _ = reader.u32()?;
                None
            }
            1 => Some(reader.u32()?),
            other => return Err(format!("invalid subscription id tag {other}")),
        };
        if subscription_id.is_some_and(|id| !(1..=MAX_SUBSCRIPTION_ID).contains(&id)) {
            return Err("invalid subscription identifier".into());
        }
        let options = SubscribeOptions {
            qos,
            no_local,
            retain_as_published,
            retain_handling,
            subscription_id,
        };
        options
            .validate_for(&filter)
            .map_err(|error| format!("invalid subscription options: {error}"))?;
        subscriptions.push(StoredSubscription { filter, options });
    }

    let offline_count = reader.count()?;
    let mut offline = VecDeque::new();
    for _ in 0..offline_count {
        let (topic, payload, qos, retain, properties) = decode_message(&mut reader, true)?;
        let _ = validate_properties(
            topic.clone(),
            payload.clone(),
            qos,
            retain,
            properties.clone(),
            None,
        )?;
        offline.push_back(Message {
            topic,
            payload,
            qos,
            retain,
            properties,
        });
    }

    let outbound_count = reader.count()?;
    let mut outbound = Vec::new();
    for _ in 0..outbound_count {
        let (topic, payload, qos, retain, properties) = decode_message(&mut reader, true)?;
        let pid = reader.u16()?;
        if pid == 0 {
            return Err("outbound exchange has zero packet id".into());
        }
        let phase = phase_from_tag(reader.u8()?)?;
        let sequence = reader.u64()?;
        let publish =
            validate_properties(topic, payload, qos, retain, properties, Some(PacketId(pid)))?;
        outbound.push(StoredOutbound {
            publish,
            phase,
            sequence,
        });
    }

    let inbound_count = reader.count()?;
    let mut inbound = Vec::new();
    for _ in 0..inbound_count {
        let (topic, payload, qos, retain, properties) = decode_message(&mut reader, true)?;
        let pid = reader.u16()?;
        if pid == 0 || qos != QoS::ExactlyOnce {
            return Err("invalid persisted inbound exchange".into());
        }
        let publish =
            validate_properties(topic, payload, qos, retain, properties, Some(PacketId(pid)))?;
        inbound.push(publish);
    }
    if reader.remaining() != 0 {
        return Err("unexpected trailing data".into());
    }
    Ok(Decoded {
        assigned_client_id,
        offline,
        subscriptions,
        outbound,
        inbound,
    })
}
