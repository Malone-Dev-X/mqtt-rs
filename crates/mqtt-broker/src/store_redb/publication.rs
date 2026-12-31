//! One atomic transaction for a publication phase's durable side effects.

use std::time::Instant;

use mqtt_session::PersistRecord;

use super::*;
use crate::store::publication::{
    BatchOutcome, DurableBatch, OfflineWrite, RetainedMode, RetainedOp,
};

impl RedbStore {
    /// Commit every durable effect of one publication phase in a single transaction.
    ///
    /// Required or check-only retained quota refusal returns without committing, so the
    /// whole batch rolls back. Optional retention is skipped while other effects still commit.
    pub(crate) fn commit_publication(&self, batch: DurableBatch) -> StoreResult<BatchOutcome> {
        let transaction = self.begin_write()?;
        let mut outcome = BatchOutcome::default();
        let mut wrote = !batch.persists.is_empty();
        for op in &batch.retains {
            match apply_retained(&transaction, op, &mut outcome)? {
                RetainedApplied::Continue { wrote: retained } => wrote |= retained,
                RetainedApplied::Abort => return Ok(outcome),
            }
        }
        for record in &batch.persists {
            apply_persist(&transaction, &batch.client_id, record)?;
        }
        outcome.offline_accepted.reserve(batch.offline.len());
        for write in &batch.offline {
            outcome
                .offline_accepted
                .push(enqueue_offline(&transaction, write)?);
        }
        wrote |= outcome.offline_accepted.iter().any(|accepted| *accepted);
        if wrote {
            self.commit_write(transaction)?;
        }
        Ok(outcome)
    }
}

enum RetainedApplied {
    Continue { wrote: bool },
    Abort,
}

fn apply_retained(
    transaction: &redb::WriteTransaction,
    op: &RetainedOp,
    outcome: &mut BatchOutcome,
) -> StoreResult<RetainedApplied> {
    let fits = match retained::fits_in(transaction, op.limits, &op.topic, op.message.as_ref()) {
        Ok(fits) => fits,
        Err(BrokerError::RetainedQuota) => false,
        Err(error) => return Err(error),
    };
    match op.mode {
        RetainedMode::CheckOnly if !fits => {
            outcome.retained_rejected = true;
            return Ok(RetainedApplied::Abort);
        }
        RetainedMode::CheckOnly => return Ok(RetainedApplied::Continue { wrote: false }),
        RetainedMode::Required if !fits => {
            outcome.retained_rejected = true;
            return Ok(RetainedApplied::Abort);
        }
        RetainedMode::Optional if !fits => {
            outcome.retained_skipped = true;
            return Ok(RetainedApplied::Continue { wrote: false });
        }
        _ => {}
    }
    retained::write_in(transaction, &op.topic, op.message.as_ref())?;
    Ok(RetainedApplied::Continue { wrote: true })
}

fn apply_persist(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    record: &PersistRecord,
) -> StoreResult<()> {
    match record {
        PersistRecord::Outbound(state) => {
            let pid = state.publish.packet_id.ok_or_else(corrupt)?;
            let value = outbound::encode(state);
            transaction
                .open_table(OUTBOUND)
                .map_err(store_error)?
                .insert(key_client_pid(client_id, pid.0), value.as_slice())
                .map_err(store_error)?;
        }
        PersistRecord::ClearOutbound(pid) => {
            transaction
                .open_table(OUTBOUND)
                .map_err(store_error)?
                .remove(key_client_pid(client_id, pid.0))
                .map_err(store_error)?;
        }
        PersistRecord::Inbound(_, publish) => {
            let pid = publish.packet_id.ok_or_else(corrupt)?;
            let value = encode_publish(publish);
            transaction
                .open_table(INBOUND)
                .map_err(store_error)?
                .insert(key_client_pid(client_id, pid.0), value.as_slice())
                .map_err(store_error)?;
        }
        PersistRecord::ClearInbound(pid) => {
            transaction
                .open_table(INBOUND)
                .map_err(store_error)?
                .remove(key_client_pid(client_id, pid.0))
                .map_err(store_error)?;
        }
        _ => return Err(BrokerError::Store("unknown persistence record".into())),
    }
    Ok(())
}

fn enqueue_offline(
    transaction: &redb::WriteTransaction,
    write: &OfflineWrite,
) -> StoreResult<bool> {
    let session = {
        let table = transaction.open_table(SESSIONS).map_err(store_error)?;
        table
            .get(write.client_id.clone())
            .map_err(store_error)?
            .map(|value| decode_session(value.value()).ok_or_else(corrupt))
            .transpose()?
    };
    if write.message.qos == QoS::AtMostOnce
        || write.expiry_at.is_some_and(|at| at <= Instant::now())
        || session.is_none_or(|session| session.expiry_at.is_some_and(|at| at <= Instant::now()))
    {
        return Ok(false);
    }
    offline::enqueue(
        transaction,
        &write.client_id,
        &write.message,
        write.expiry_at,
        write.limits,
    )
}
