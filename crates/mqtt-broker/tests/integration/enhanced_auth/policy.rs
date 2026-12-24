use bytes::Bytes;
use mqtt_broker::auth::{AuthReply, AuthResult, Authenticator, EnhancedAuthSession};
use mqtt_proto::packet::Connect;
use mqtt_proto::properties::{Property, PropertyId};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) const METHOD: &str = "test-initial";

#[derive(Default)]
pub(super) struct Trace {
    pub created: AtomicUsize,
    pub dropped: AtomicUsize,
    pub inputs: Mutex<Vec<(usize, Vec<u8>)>>,
    done: tokio::sync::Notify,
}

impl Trace {
    pub async fn wait_dropped(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while self.dropped.load(Ordering::SeqCst) < count {
                self.done.notified().await;
            }
        })
        .await
        .unwrap();
    }
}

pub(super) struct Policy(pub Arc<Trace>);

impl Authenticator for Policy {
    fn authenticate(&self, connect: &Connect) -> AuthResult {
        if connect
            .props
            .get(PropertyId::AuthenticationMethod)
            .is_none()
        {
            AuthResult::Allow
        } else {
            AuthResult::Reject
        }
    }

    fn begin_enhanced_auth(&self, connect: &Connect) -> Option<Box<dyn EnhancedAuthSession>> {
        match connect.props.get(PropertyId::AuthenticationMethod) {
            Some(Property::AuthenticationMethod(method)) if method == METHOD => {
                let id = self.0.created.fetch_add(1, Ordering::SeqCst);
                Some(Box::new(Exchange {
                    trace: self.0.clone(),
                    id,
                    round: 0,
                }))
            }
            _ => None,
        }
    }
}

struct Exchange {
    trace: Arc<Trace>,
    id: usize,
    round: usize,
}

impl EnhancedAuthSession for Exchange {
    fn step(&mut self, data: &[u8]) -> AuthReply {
        if matches!(
            data,
            b"large-challenge" | b"large-final" | b"packet-challenge" | b"packet-final"
        ) {
            return AuthReply {
                result: if matches!(data, b"large-final" | b"packet-final") {
                    AuthResult::Allow
                } else {
                    AuthResult::Continue
                },
                data: Bytes::from(vec![
                    0;
                    if data.starts_with(b"packet-") {
                        1024
                    } else {
                        65536
                    }
                ]),
            };
        }
        self.trace
            .inputs
            .lock()
            .unwrap()
            .push((self.id, data.to_vec()));
        let (result, response): (_, &'static [u8]) = match (self.round, data) {
            (_, b"again") => (AuthResult::Continue, b"repeat"),
            (0, b"zero") | (2, b"response-2") => (AuthResult::Allow, b"server-proof"),
            (0, b"initial") => (AuthResult::Continue, b"challenge-1"),
            (1, b"response-1") => (AuthResult::Continue, b"challenge-2"),
            _ => (AuthResult::Reject, b"private-rejection"),
        };
        self.round += 1;
        AuthReply {
            result,
            data: Bytes::from_static(response),
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.trace.dropped.fetch_add(1, Ordering::SeqCst);
        self.trace.done.notify_one();
    }
}
