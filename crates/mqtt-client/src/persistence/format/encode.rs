//! Binary encoding of persisted subscriptions, offline messages, and exchanges.

use std::collections::VecDeque;
use std::io;

use bytes::Bytes;
use mqtt_codec::properties_to_bytes;
use mqtt_proto::packet::Publish;
use mqtt_proto::properties::Properties;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{Message, QoS};
use mqtt_session::{OutboundPhase, StoredOutbound};

use super::super::StoredSubscription;

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "persisted value too large"))?;
    put_u32(out, length);
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_message(
    out: &mut Vec<u8>,
    topic: &TopicName,
    payload: &Bytes,
    qos: QoS,
    retain: bool,
    properties: &Properties,
) -> io::Result<()> {
    put_blob(out, topic.as_str().as_bytes())?;
    put_blob(out, payload)?;
    out.push(qos.bits());
    out.push(u8::from(retain));
    put_blob(out, &properties_to_bytes(properties))?;
    Ok(())
}

fn phase_tag(phase: OutboundPhase) -> u8 {
    match phase {
        OutboundPhase::AwaitingPuback => 0,
        OutboundPhase::AwaitingPubrec => 1,
        OutboundPhase::AwaitingPubcomp => 2,
        _ => u8::MAX,
    }
}

pub(in crate::persistence) fn encode(
    assigned_client_id: Option<&str>,
    subscriptions: &[StoredSubscription],
    offline: &VecDeque<Message>,
    outbound: &[StoredOutbound],
    inbound: &[Publish],
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    match assigned_client_id {
        Some(client_id) => {
            out.push(1);
            put_blob(&mut out, client_id.as_bytes())?;
        }
        None => out.push(0),
    }
    let sub_count = u32::try_from(subscriptions.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many subscriptions"))?;
    put_u32(&mut out, sub_count);
    for saved in subscriptions {
        put_blob(&mut out, saved.filter.as_str().as_bytes())?;
        out.push(saved.options.qos.bits());
        out.push(u8::from(saved.options.no_local));
        out.push(u8::from(saved.options.retain_as_published));
        out.push(saved.options.retain_handling);
        match saved.options.subscription_id {
            Some(id) => {
                out.push(1);
                put_u32(&mut out, id);
            }
            None => {
                out.push(0);
                put_u32(&mut out, 0);
            }
        }
    }
    let offline_count = u32::try_from(offline.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many offline messages"))?;
    put_u32(&mut out, offline_count);
    for message in offline {
        put_message(
            &mut out,
            &message.topic,
            &message.payload,
            message.qos,
            message.retain,
            &message.properties,
        )?;
    }
    let outbound_count = u32::try_from(outbound.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many outbound messages"))?;
    put_u32(&mut out, outbound_count);
    for state in outbound {
        let pid = state
            .publish
            .packet_id
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "outbound missing packet id")
            })?
            .0;
        put_message(
            &mut out,
            &state.publish.topic,
            &state.publish.payload,
            state.publish.qos,
            state.publish.retain,
            &state.publish.props,
        )?;
        out.extend_from_slice(&pid.to_le_bytes());
        out.push(phase_tag(state.phase));
        put_u64(&mut out, state.sequence);
    }
    let inbound_count = u32::try_from(inbound.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many inbound exchanges"))?;
    put_u32(&mut out, inbound_count);
    for publish in inbound {
        let pid = publish
            .packet_id
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "inbound missing packet id")
            })?
            .0;
        put_message(
            &mut out,
            &publish.topic,
            &publish.payload,
            publish.qos,
            publish.retain,
            &publish.props,
        )?;
        out.extend_from_slice(&pid.to_le_bytes());
    }
    Ok(out)
}
