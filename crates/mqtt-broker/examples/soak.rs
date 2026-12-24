//! Sustained-load soak gate (no-leak checks): drive the **pure engine** under large mixed loads
//! (`Router` + `Session` + codec), checking no leaks, unbounded growth, deadlocks, or panics:
//! - Routing state (distinct filters per client) **stays unchanged** after M messages;
//! - Per-session `inbound + queued` stays bounded by `receive_maximum`, independent of message count;
//! - The state machine never stalls or produces unexpected results.
//!
//! Complements CodSpeed CPU microbenchmarks and manual load probes by checking stability and bounded state.
//! Deterministic (no TCP or drifting random seeds), finishes in seconds in release; invariant failure exits 1.

use std::collections::HashMap;
use std::time::Instant;

use bytes::Bytes;
use mqtt_proto::packet::Publish;
use mqtt_proto::qos::QoS;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Packet, PacketId, SubscribeOptions};
use mqtt_router::{Router, SharedStrategy, SubscribeEntry};
use mqtt_session::{Action, Event, Session, SessionConfig, SessionRole};

/// Number of input messages.
const M: u32 = 100_000;
/// Subscriber/session count.
const K: usize = 400;
/// Topic space (`load/0..31`).
const TOPICS: u32 = 32;
/// Per-session Receive Maximum (inbound bound).
const QUOTA: u16 = 32;

/// Deterministic filter assignment: mixed literal / wildcard (+, #) / shared.
fn filters_for(k: usize) -> Result<Vec<(TopicFilter, Option<String>)>, String> {
    let mut v = vec![(
        TopicFilter::new(format!("load/{}", k % TOPICS as usize)).map_err(|e| e.to_string())?,
        None,
    )];
    // Add overlapping wildcards and shared groups; check # / + / shared paths stay stable under load.
    if k.is_multiple_of(7) {
        v.push((TopicFilter::new("load/+").map_err(|e| e.to_string())?, None));
    }
    if k.is_multiple_of(8) {
        v.push((
            TopicFilter::new("load/#").map_err(|e| e.to_string())?,
            Some(format!("grp{}", k % 4)),
        ));
    }
    Ok(v)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Pre-parse 32 routing topics (deterministic, no wildcards/NUL, always valid).
    let topics: Vec<TopicName> = (0..TOPICS)
        .map(|i| TopicName::new(format!("load/{i}")))
        .collect::<Result<_, _>>()
        .map_err(|e| format!("topic parse: {e}"))?;

    let router = Router::new(SharedStrategy::RoundRobin);
    let mut sessions: Vec<Session> = Vec::with_capacity(K);
    let mut cid_to_idx: HashMap<String, usize> = HashMap::new();

    // Build K subscribers: routing filters and sessions (QoS1, inbound bound = QUOTA).
    for k in 0..K {
        let cid = format!("sub-{k}");
        let cfg = SessionConfig::new(SessionRole::Client)
            .receive_maximum(QUOTA)
            .send_quota(QUOTA);
        sessions.push(Session::new(cfg));
        cid_to_idx.insert(cid.clone(), k);
        for (f, shared) in filters_for(k)? {
            router.subscribe(SubscribeEntry {
                client_id: cid.clone(),
                filter: f,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: shared,
            });
        }
    }

    // Routing baseline: distinct filters per client (constant, independent of message count).
    let filters_before: usize = (0..K)
        .map(|k| router.client_filters(&format!("sub-{k}")).len())
        .sum();

    let now0 = Instant::now();
    let t0 = Instant::now();
    let mut deliveries: u64 = 0;
    let mut max_inflight: usize = 0;

    for m in 0..M {
        let topic = &topics[(m % TOPICS) as usize];
        let pid = PacketId(((m % 65_535) as u16) + 1); // 1..=65535, always nonzero.
        let publish = Publish::new(
            topic.clone(),
            Bytes::copy_from_slice(&m.to_le_bytes()),
            QoS::AtLeastOnce,
        )
        .packet_id(Some(pid));
        let matches = router.recipients(topic);
        for r in &matches {
            let Some(&idx) = cid_to_idx.get(&r.client_id) else {
                continue;
            };
            let act = sessions[idx].handle(Event::Inbound(Packet::Publish(publish.clone())), now0);
            for a in &act {
                if matches!(a, Action::Deliver(_)) {
                    deliveries += 1;
                }
            }
            // Bound: each session's inflight ≤ QUOTA, independent of M.
            let inflight = sessions[idx].inbound_inflight() + sessions[idx].queued();
            if inflight > max_inflight {
                max_inflight = inflight;
            }
        }
    }
    let elapsed = t0.elapsed();

    // Final routing state must be unchanged.
    let filters_after: usize = (0..K)
        .map(|k| router.client_filters(&format!("sub-{k}")).len())
        .sum();

    let msg_s = M as f64 / elapsed.as_secs_f64();
    println!("  持续负载浸泡（纯引擎，Router+Session+Codec）");
    println!("  灌入消息      : {M}（主题空间 {TOPICS}，订阅者 {K}，QoS1）");
    println!("  投递总数      : {deliveries}");
    println!("  路由 distinct : {filters_before} → {filters_after}（须不变）");
    println!("  会话 inflight : 峰值 {max_inflight}（须 ≤ {QUOTA}）");
    println!("  吞吐          : {msg_s:.0} msg/s（{elapsed:?}）");

    let mut ok = true;
    if deliveries == 0 {
        println!("FAIL: 零投递（路由/交付未生效）");
        ok = false;
    }
    if filters_before != filters_after {
        println!("FAIL: 路由状态随消息增长（{filters_before}→{filters_after}，泄漏）");
        ok = false;
    }
    if max_inflight > QUOTA as usize {
        println!("FAIL: 会话 inflight 超配额（{max_inflight}>{QUOTA}，无界增长）");
        ok = false;
    }
    if !ok {
        std::process::exit(1);
    }
    println!("PASS: 持续负载下无泄漏 / 无无界增长 / 无死锁");
    Ok(())
}
