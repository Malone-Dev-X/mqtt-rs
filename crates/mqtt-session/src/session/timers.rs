//! Role-specific Keep Alive and pending PINGRESP deadlines.

use super::*;

impl Session {
    pub(super) fn handle_tick(&mut self, now: Instant) -> Vec<Action> {
        let mut actions = Vec::new();

        // In MQTT 5, retransmission is driven by reconnect, never an online timer.
        let keep_alive = self.config.keep_alive;
        if keep_alive == Duration::ZERO {
            return actions;
        }
        if self.config.role == SessionRole::Server {
            if self
                .last_inbound
                .is_some_and(|last| now.duration_since(last) >= keep_alive + keep_alive / 2)
            {
                actions.push(Action::Close(CloseReason::KeepAliveTimeout));
            }
        } else if let Some(sent) = self.ping_sent {
            // One Keep Alive interval is the client's bounded PINGRESP wait policy.
            if now.duration_since(sent) >= keep_alive {
                actions.push(Action::Close(CloseReason::KeepAliveTimeout));
            }
        } else {
            // The peer only observes what the client sends: inbound traffic must
            // not postpone PINGREQ. Before the first send, the first activity
            // anchors the window.
            if self
                .last_outbound
                .or(self.started)
                .is_some_and(|last| now.duration_since(last) >= keep_alive)
            {
                self.ping_sent = Some(now);
                actions.push(Action::Send(Packet::Pingreq));
            }
        }
        actions
    }
}
