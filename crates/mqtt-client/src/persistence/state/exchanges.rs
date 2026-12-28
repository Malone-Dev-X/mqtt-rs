//! Transactional outbound and inbound QoS exchange persistence.

use std::io;

use mqtt_proto::packet::Publish;
use mqtt_proto::{Message, PacketId};
use mqtt_session::StoredOutbound;

use super::super::Persistence;

impl Persistence {
    pub(super) fn put_outbound(&mut self, state: &StoredOutbound) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let Some(pid) = state.publish.packet_id else {
            return Ok(());
        };
        if let Some(index) = self
            .outbound
            .iter()
            .position(|saved| saved.publish.packet_id == Some(pid))
        {
            let previous = std::mem::replace(&mut self.outbound[index], state.clone());
            if let Err(error) = self.save() {
                self.outbound[index] = previous;
                return Err(error);
            }
            return Ok(());
        }
        let promoted = self
            .offline
            .front()
            .is_some_and(|message| same_publication(message, &state.publish));
        let removed = if promoted {
            self.offline.pop_front()
        } else {
            None
        };
        self.outbound.push(state.clone());
        if let Err(error) = self.save() {
            self.outbound.pop();
            if let Some(message) = removed {
                self.offline.push_front(message);
            }
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn clear_outbound(&mut self, pid: u16) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let Some(index) = self
            .outbound
            .iter()
            .position(|state| state.publish.packet_id == Some(PacketId(pid)))
        else {
            return Ok(());
        };
        let removed = self.outbound.remove(index);
        if let Err(error) = self.save() {
            self.outbound.insert(index, removed);
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn put_inbound(&mut self, pid: PacketId, publish: &Publish) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let mut saved = publish.clone();
        saved.packet_id = Some(pid);
        if let Some(index) = self
            .inbound
            .iter()
            .position(|saved| saved.packet_id == Some(pid))
        {
            let previous = std::mem::replace(&mut self.inbound[index], saved);
            if let Err(error) = self.save() {
                self.inbound[index] = previous;
                return Err(error);
            }
            return Ok(());
        }
        self.inbound.push(saved);
        if let Err(error) = self.save() {
            self.inbound.pop();
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn clear_inbound(&mut self, pid: u16) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let Some(index) = self
            .inbound
            .iter()
            .position(|publish| publish.packet_id == Some(PacketId(pid)))
        else {
            return Ok(());
        };
        let removed = self.inbound.remove(index);
        if let Err(error) = self.save() {
            self.inbound.insert(index, removed);
            return Err(error);
        }
        Ok(())
    }
}

fn same_publication(message: &Message, publish: &Publish) -> bool {
    message.topic == publish.topic
        && message.payload == publish.payload
        && message.qos == publish.qos
        && message.retain == publish.retain
}
