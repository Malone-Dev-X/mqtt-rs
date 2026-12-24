use super::*;

pub(super) const METHOD: &str = "test-initial";
pub(super) type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;

#[derive(Default)]
pub(super) struct Trace {
    pub created: AtomicUsize,
    pub dropped: AtomicUsize,
    pub challenges: Mutex<Vec<Vec<u8>>>,
    pub final_data: Mutex<Vec<Vec<u8>>>,
}

struct Exchange(Arc<Trace>);

impl AuthSession for Exchange {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        Ok(Bytes::from_static(b"client-initial"))
    }

    fn respond(&mut self, challenge: &[u8]) -> Result<Bytes, ClientError> {
        self.0.challenges.lock().unwrap().push(challenge.to_vec());
        match challenge {
            b"challenge-1" => Ok(Bytes::from_static(b"response-1")),
            b"challenge-2" => Ok(Bytes::from_static(b"response-2")),
            b"repeat" => Ok(Bytes::from_static(b"response")),
            _ => Err(ClientError::Connect(
                crate::error::ClientConnectError::Opaque(
                    String::from_utf8_lossy(challenge).into_owned(),
                ),
            )),
        }
    }

    fn finish(&mut self, data: &[u8]) -> Result<(), ClientError> {
        self.0.final_data.lock().unwrap().push(data.to_vec());
        if data == b"server-proof" {
            Ok(())
        } else {
            Err(ClientError::Connect(
                crate::error::ClientConnectError::Opaque(
                    String::from_utf8_lossy(data).into_owned(),
                ),
            ))
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) fn configured(listener: &TcpListener, trace: &Arc<Trace>) -> ClientConfig {
    let trace = trace.clone();
    ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "auth-client",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false)
    .enhanced_auth(EnhancedAuth::new(METHOD, move || {
        trace.created.fetch_add(1, Ordering::SeqCst);
        Box::new(Exchange(trace.clone()))
    }))
}

pub(super) async fn accept(listener: &TcpListener) -> (Peer, Connect) {
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    let Packet::Connect(connect) = packet(&mut peer).await else {
        panic!("expected CONNECT");
    };
    (peer, connect)
}

pub(super) async fn packet(peer: &mut Peer) -> Packet {
    timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

pub(super) fn properties(method: Option<&str>, data: Option<&'static [u8]>) -> Properties {
    method
        .map(|m| Property::AuthenticationMethod(m.into()))
        .into_iter()
        .chain(data.map(|d| Property::AuthenticationData(Bytes::from_static(d))))
        .collect()
}

pub(super) fn challenge(reason: ReasonCode, method: Option<&str>, data: &'static [u8]) -> Packet {
    Packet::Auth(Auth {
        reason,
        props: properties(method, None),
        data: Bytes::from_static(data),
    })
}

pub(super) fn connack(method: Option<&str>, data: Option<&'static [u8]>) -> Packet {
    Packet::Connack(Connack {
        reason: ReasonCode::Success,
        session_present: false,
        props: properties(method, data),
    })
}
