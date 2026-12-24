//! Release walltime probe for public preflight and complete outbound cycles.

#[path = "outbound_perf/workload.rs"]
mod workload;

use std::hint::black_box;
use std::time::Instant;

#[cfg(feature = "std")]
fn session_now() -> mqtt_session::time::Instant {
    mqtt_session::time::Instant::now()
}

// Benchmark cycles do not inspect timers; no_std builds use the injected epoch directly.
#[cfg(not(feature = "std"))]
fn session_now() -> mqtt_session::time::Instant {
    mqtt_session::time::Instant(0)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let iterations = std::env::args()
        .nth(1)
        .map(|value| value.parse::<u32>())
        .transpose()?
        .unwrap_or(100_000);
    if iterations == 0 {
        return Err("iterations must be positive".into());
    }
    for case in workload::cases() {
        let message = case.message()?;
        for mode in ["validate", "accept", "cycle"] {
            let mut session = case.session();
            let now = session_now();
            workload::cycle(&mut session, &message, now, case.queued)?;
            for _ in 0..1000 {
                workload::cycle(&mut session, &message, now, case.queued)?;
            }
            let start = Instant::now();
            for _ in 0..iterations {
                match mode {
                    "validate" => black_box(session.validate_outbound(black_box(&message)))?,
                    "accept" => assert!(black_box(session.can_accept(black_box(&message)))),
                    _ => workload::cycle(&mut session, black_box(&message), now, case.queued)?,
                }
            }
            let nanos = start.elapsed().as_nanos();
            assert_eq!(session.queued(), 0);
            assert_eq!(session.outbound_inflight(), 0);
            assert_eq!(session.buffered_bytes(), 0);
            println!(
                "{} mode={mode} iterations={iterations} ns={nanos}",
                case.name
            );
        }
    }
    Ok(())
}
