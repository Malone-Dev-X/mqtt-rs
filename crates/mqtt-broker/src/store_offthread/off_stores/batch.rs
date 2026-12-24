//! Batched store operations: several synchronous calls inside one blocking task.

use super::OffStores;
use crate::store::StoreResult;

impl OffStores {
    /// Clear a specific set of outbound packet IDs for a client in a single blocking task.
    pub(crate) async fn clear_outbound_pids(
        &self,
        client_id: &str,
        pids: &[u16],
    ) -> StoreResult<()> {
        if pids.is_empty() {
            return Ok(());
        }
        let client_id = client_id.to_string();
        let pids = pids.to_vec();
        Self::call(&self.messages, &self.off, move |messages| {
            for pid in &pids {
                messages.clear_outbound(&client_id, *pid)?;
            }
            Ok(())
        })
        .await
    }

    /// Clear all stored outbound and inbound exchanges for a client. The list + clear loops run in
    /// a single blocking task (one `spawn_blocking`), so the async worker is not stalled per item.
    pub(crate) async fn clear_exchanges(&self, client_id: &str) -> StoreResult<()> {
        let client_id = client_id.to_string();
        Self::call(&self.messages, &self.off, move |messages| {
            for state in messages.list_outbound_state(&client_id)? {
                if let Some(pid) = state.publish.packet_id {
                    messages.clear_outbound(&client_id, pid.0)?;
                }
            }
            for publish in messages.list_inbound(&client_id)? {
                if let Some(pid) = publish.packet_id {
                    messages.clear_inbound(&client_id, pid.0)?;
                }
            }
            Ok(())
        })
        .await
    }
}
