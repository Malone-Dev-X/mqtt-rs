//! Optional local persistence for offline publications, outbound exchanges, and subscriptions.
//!
//! The store is a versioned binary file written atomically with a checksum.
//! A missing file starts empty; malformed or unsupported files return an
//! `InvalidData` error without panicking.

use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use bytes::Bytes;
use mqtt_codec::{properties_from_bytes, properties_to_bytes};
use mqtt_proto::packet::{Publish, SubscribeOptions};
use mqtt_proto::properties::validate_packet_properties;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Message, Packet, PacketId, Properties, QoS};
use mqtt_session::{OutboundPhase, PersistRecord, StoredOutbound};
use sha2::{Digest, Sha256};

use crate::config::ClientConfig;

#[cfg(test)]
mod tests;

const MAGIC: &[u8; 8] = b"MQTTCS02";
const IDENTITY_LEN: usize = 32;
const HEADER_LEN: usize = MAGIC.len() + IDENTITY_LEN + 8;
const MAX_TOPIC_LEVELS: usize = 64;
const MAX_SUBSCRIPTION_ID: u32 = 268_435_455;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static ACTIVE_STORES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

fn active_stores() -> &'static Mutex<HashSet<PathBuf>> {
    ACTIVE_STORES.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Shared handle used by the connection and offline queue on one driver task.
pub(crate) type PersistenceHandle = Arc<Mutex<Persistence>>;

/// Access the shared store while recovering from a poisoned lock (no panic propagation).
pub(crate) fn lock(store: &PersistenceHandle) -> MutexGuard<'_, Persistence> {
    store.lock().unwrap_or_else(|error| error.into_inner())
}

/// A disabled handle for paths that are not configured or low-level tests.
#[cfg(test)]
pub(crate) fn disabled_handle() -> PersistenceHandle {
    Arc::new(Mutex::new(Persistence::disabled()))
}

/// One saved subscription: the complete option set is reused for re-SUBSCRIBE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredSubscription {
    pub(crate) filter: TopicFilter,
    pub(crate) options: SubscribeOptions,
}

/// Persistent client state, or an inert empty store when no path is configured.
#[derive(Debug, Default)]
pub(crate) struct Persistence {
    path: Option<PathBuf>,
    lock_key: Option<PathBuf>,
    identity: [u8; IDENTITY_LEN],
    offline: VecDeque<Message>,
    subscriptions: Vec<StoredSubscription>,
    outbound: Vec<StoredOutbound>,
    inbound: Vec<Publish>,
}

impl Persistence {
    /// Create a disabled store that never touches the filesystem.
    #[cfg(test)]
    pub(crate) fn disabled() -> Self {
        Self::default()
    }

    /// Open the store, enforcing exclusive ownership and configurations identity.
    ///
    /// A missing file starts empty and is created; an existing corrupt file or a store
    /// belonging to another client configuration is rejected without modifying it.
    pub(crate) fn open(path: Option<PathBuf>, cfg: &ClientConfig) -> io::Result<Self> {
        let identity = identity_hash(cfg);
        let Some(path) = path else {
            return Ok(Self {
                path: None,
                lock_key: None,
                identity,
                offline: VecDeque::new(),
                subscriptions: Vec::new(),
                outbound: Vec::new(),
                inbound: Vec::new(),
            });
        };
        let key = absolute_key(&path)?;
        let inserted = active_stores()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(key.clone());
        if !inserted {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("local persistence {} is already in use", path.display()),
            ));
        }
        let opened = Self::load_locked(path, key.clone(), identity);
        if opened.is_err() {
            release_key(&key);
        }
        opened
    }

    fn load_locked(path: PathBuf, key: PathBuf, identity: [u8; IDENTITY_LEN]) -> io::Result<Self> {
        let bytes = match fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let store = if let Some(bytes) = bytes {
            match decode(&bytes, &identity) {
                Ok(decoded) => Self {
                    path: Some(path),
                    lock_key: Some(key),
                    identity,
                    offline: decoded.offline,
                    subscriptions: decoded.subscriptions,
                    outbound: decoded.outbound,
                    inbound: decoded.inbound,
                },
                Err(reason) => return Err(corrupt(&path, &reason)),
            }
        } else {
            Self {
                path: Some(path.clone()),
                lock_key: Some(key),
                identity,
                offline: VecDeque::new(),
                subscriptions: Vec::new(),
                outbound: Vec::new(),
                inbound: Vec::new(),
            }
        };
        store.save()?;
        Ok(store)
    }

    /// Discard all state, used when a clean start replaces any previous local session.
    pub(crate) fn clear_all(&mut self) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let previous = (
            std::mem::take(&mut self.offline),
            std::mem::take(&mut self.subscriptions),
            std::mem::take(&mut self.outbound),
            std::mem::take(&mut self.inbound),
        );
        if let Err(error) = self.save() {
            self.offline = previous.0;
            self.subscriptions = previous.1;
            self.outbound = previous.2;
            self.inbound = previous.3;
            return Err(error);
        }
        Ok(())
    }

    /// Whether a backing path is configured.
    #[cfg(test)]
    pub(crate) fn is_enabled(&self) -> bool {
        self.path.is_some()
    }

    /// Drop releases the in-process exclusive store key.
    #[cfg(test)]
    pub(crate) fn is_busy(path: &Path) -> bool {
        absolute_key(path).is_ok_and(|key| {
            active_stores()
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains(&key)
        })
    }

    /// Saved subscriptions in insertion order.
    pub(crate) fn subscriptions(&self) -> Vec<StoredSubscription> {
        self.subscriptions.clone()
    }

    /// Saved outbound exchanges in insertion order.
    pub(crate) fn outbound(&self) -> Vec<StoredOutbound> {
        self.outbound.clone()
    }

    /// Saved inbound QoS 2 exchanges in insertion order.
    pub(crate) fn inbound(&self) -> Vec<Publish> {
        self.inbound.clone()
    }

    /// Persist a successful subscription, replacing options for the same filter.
    pub(crate) fn set_subscription(
        &mut self,
        filter: TopicFilter,
        options: SubscribeOptions,
    ) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        if let Some(index) = self
            .subscriptions
            .iter()
            .position(|saved| saved.filter == filter)
        {
            if self.subscriptions[index].options == options {
                return Ok(());
            }
            let previous = std::mem::replace(&mut self.subscriptions[index].options, options);
            if let Err(error) = self.save() {
                self.subscriptions[index].options = previous;
                return Err(error);
            }
            return Ok(());
        }
        self.subscriptions
            .push(StoredSubscription { filter, options });
        if let Err(error) = self.save() {
            self.subscriptions.pop();
            return Err(error);
        }
        Ok(())
    }

    /// Remove a successfully unsubscribed filter.
    pub(crate) fn remove_subscription(&mut self, filter: &TopicFilter) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        let Some(index) = self
            .subscriptions
            .iter()
            .position(|saved| saved.filter == *filter)
        else {
            return Ok(());
        };
        let removed = self.subscriptions.remove(index);
        if let Err(error) = self.save() {
            self.subscriptions.insert(index, removed);
            return Err(error);
        }
        Ok(())
    }

    /// Loaded offline publications in original queue order.
    pub(crate) fn offline_messages(&self) -> Vec<Message> {
        self.offline.iter().cloned().collect()
    }

    /// Persist a newly accepted offline publication.
    pub(crate) fn push_offline(&mut self, message: &Message) -> io::Result<()> {
        if self.path.is_none() {
            return Ok(());
        }
        self.offline.push_back(message.clone());
        if let Err(error) = self.save() {
            self.offline.pop_back();
            return Err(error);
        }
        Ok(())
    }

    /// Apply a session persistence record for outbound or inbound QoS exchanges.
    pub(crate) fn apply_record(&mut self, record: &PersistRecord) -> io::Result<()> {
        match record {
            PersistRecord::Outbound(state) => self.put_outbound(state),
            PersistRecord::ClearOutbound(pid) => self.clear_outbound(pid.0),
            PersistRecord::Inbound(pid, publish) => self.put_inbound(*pid, publish),
            PersistRecord::ClearInbound(pid) => self.clear_inbound(pid.0),
            _ => Err(io::Error::other("unknown persistence record")),
        }
    }

    /// Clear exchanges tied to a broker session after CONNACK reports it is absent.
    pub(crate) fn clear_session_exchanges(&mut self) -> io::Result<()> {
        if self.path.is_none() || (self.outbound.is_empty() && self.inbound.is_empty()) {
            return Ok(());
        }
        let outbound = std::mem::take(&mut self.outbound);
        let inbound = std::mem::take(&mut self.inbound);
        if let Err(error) = self.save() {
            self.outbound = outbound;
            self.inbound = inbound;
            return Err(error);
        }
        Ok(())
    }

    fn put_outbound(&mut self, state: &StoredOutbound) -> io::Result<()> {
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

    fn clear_outbound(&mut self, pid: u16) -> io::Result<()> {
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

    fn put_inbound(&mut self, pid: PacketId, publish: &Publish) -> io::Result<()> {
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

    fn clear_inbound(&mut self, pid: u16) -> io::Result<()> {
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

    fn save(&self) -> io::Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let payload = encode(
            &self.subscriptions,
            &self.offline,
            &self.outbound,
            &self.inbound,
        )?;
        let mut data = Vec::with_capacity(HEADER_LEN + payload.len());
        data.extend_from_slice(MAGIC);
        data.extend_from_slice(&self.identity);
        data.extend_from_slice(&fnv1a(&payload).to_le_bytes());
        data.extend_from_slice(&payload);

        let mut temp = path.as_os_str().to_os_string();
        temp.push(format!(
            ".tmp-{}-{}",
            std::process::id(),
            TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let temp = PathBuf::from(temp);
        let write_result = (|| -> io::Result<()> {
            let mut file = fs::File::create(&temp)?;
            file.write_all(&data)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temp, path) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        Ok(())
    }
}

impl Drop for Persistence {
    fn drop(&mut self) {
        if let Some(key) = &self.lock_key {
            release_key(key);
        }
    }
}

fn absolute_key(path: &Path) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn release_key(key: &PathBuf) {
    active_stores()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .remove(key);
}

fn identity_hash(cfg: &ClientConfig) -> [u8; IDENTITY_LEN] {
    let mut hasher = Sha256::new();
    let mut field = |label: &[u8], value: &[u8]| {
        hasher.update((label.len() as u64).to_le_bytes());
        hasher.update(label);
        hasher.update((value.len() as u64).to_le_bytes());
        hasher.update(value);
    };
    field(b"schema", b"mqtt-client-local-v2");
    field(b"client_id", cfg.client_id.as_bytes());
    field(b"uri", cfg.uri.as_bytes());
    field(
        b"username",
        cfg.username.as_deref().unwrap_or("").as_bytes(),
    );
    field(b"version", format!("{:?}", cfg.protocol_version).as_bytes());
    hasher.finalize().into()
}

fn same_publication(message: &Message, publish: &Publish) -> bool {
    message.topic == publish.topic
        && message.payload == publish.payload
        && message.qos == publish.qos
        && message.retain == publish.retain
}

struct Decoded {
    offline: VecDeque<Message>,
    subscriptions: Vec<StoredSubscription>,
    outbound: Vec<StoredOutbound>,
    inbound: Vec<Publish>,
}

fn corrupt(path: &std::path::Path, reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("local persistence {} is corrupt: {reason}", path.display()),
    )
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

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

fn phase_from_tag(tag: u8) -> Result<OutboundPhase, String> {
    match tag {
        0 => Ok(OutboundPhase::AwaitingPuback),
        1 => Ok(OutboundPhase::AwaitingPubrec),
        2 => Ok(OutboundPhase::AwaitingPubcomp),
        other => Err(format!("invalid outbound phase {other}")),
    }
}

fn encode(
    subscriptions: &[StoredSubscription],
    offline: &VecDeque<Message>,
    outbound: &[StoredOutbound],
    inbound: &[Publish],
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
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

fn decode(bytes: &[u8], expected_identity: &[u8; IDENTITY_LEN]) -> Result<Decoded, String> {
    if bytes.len() < HEADER_LEN {
        return Err("file is shorter than the header".into());
    }
    if &bytes[..MAGIC.len()] != MAGIC {
        return Err("unrecognized magic or version".into());
    }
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
        offline,
        subscriptions,
        outbound,
        inbound,
    })
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| "length overflow".to_owned())?;
        if end > self.bytes.len() {
            return Err("unexpected end of file".into());
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, String> {
        self.take(1)?
            .first()
            .copied()
            .ok_or_else(|| "unexpected end of file".to_owned())
    }

    fn u16(&mut self) -> Result<u16, String> {
        let bytes: [u8; 2] = self
            .take(2)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u16::from_le_bytes(bytes))
    }

    fn u32(&mut self) -> Result<u32, String> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, String> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn boolean(&mut self) -> Result<bool, String> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(format!("invalid boolean {other}")),
        }
    }

    fn count(&mut self) -> Result<usize, String> {
        let count = usize::try_from(self.u32()?).map_err(|_| "invalid count".to_owned())?;
        if count > self.remaining() {
            return Err("record count exceeds payload length".into());
        }
        Ok(count)
    }

    fn blob(&mut self) -> Result<&'a [u8], String> {
        let length = usize::try_from(self.u32()?).map_err(|_| "invalid length".to_owned())?;
        self.take(length)
    }

    fn string(&mut self) -> Result<String, String> {
        let bytes = self.blob()?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "invalid UTF-8 string".to_owned())
    }
}
