use super::*;

impl RedbStore {
    pub(crate) fn allocate_generation(&self) -> StoreResult<u64> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let next = Self::next_generation(&transaction)?;
        transaction.commit().map_err(store_error)?;
        Ok(next)
    }

    pub(super) fn next_generation(transaction: &redb::WriteTransaction) -> StoreResult<u64> {
        let mut table = transaction.open_table(METADATA).map_err(store_error)?;
        let previous = table
            .get("generation".to_owned())
            .map_err(store_error)?
            .map(|v| v.value())
            .unwrap_or_else(|| 0_u64.to_le_bytes().to_vec());
        let previous = u64::from_le_bytes(previous.try_into().map_err(|_| corrupt())?);
        let next = previous.checked_add(1).ok_or_else(corrupt)?;
        table
            .insert("generation".to_owned(), next.to_le_bytes().to_vec())
            .map_err(store_error)?;
        Ok(next)
    }

    pub(crate) fn save_owned_session(
        &self,
        session: &StoredSession,
        create: bool,
    ) -> StoreResult<bool> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        {
            let mut table = transaction.open_table(SESSIONS).map_err(store_error)?;
            let current = table
                .get(session.client_id.clone())
                .map_err(store_error)?
                .map(|value| decode_session(&value.value()).ok_or_else(corrupt))
                .transpose()?;
            match current {
                Some(current) if current.generation != session.generation => return Ok(false),
                None if !create => return Ok(false),
                _ => {}
            }
            table
                .insert(session.client_id.clone(), encode_session(session))
                .map_err(store_error)?;
        }
        transaction.commit().map_err(store_error)?;
        Ok(true)
    }

    pub(crate) fn destroy_session(&self, client_id: &str, generation: u64) -> StoreResult<bool> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let removed = Self::stage_destroy(&transaction, client_id, generation)?;
        if removed {
            transaction.commit().map_err(store_error)?;
        }
        Ok(removed)
    }

    pub(super) fn stage_destroy(
        transaction: &redb::WriteTransaction,
        client_id: &str,
        generation: u64,
    ) -> StoreResult<bool> {
        {
            let table = transaction.open_table(SESSIONS).map_err(store_error)?;
            let current = table
                .get(client_id.to_owned())
                .map_err(store_error)?
                .map(|value| decode_session(&value.value()).ok_or_else(corrupt))
                .transpose()?;
            if current.is_none_or(|s| s.generation != generation) {
                return Ok(false);
            }
            drop(table);
            notifications::admission::clear_wakeup(transaction, client_id)?;
            let mut table = transaction.open_table(SESSIONS).map_err(store_error)?;
            table.remove(client_id.to_owned()).map_err(store_error)?;
        }
        transaction
            .open_table(OFFLINE)
            .map_err(store_error)?
            .remove(client_id.to_owned())
            .map_err(store_error)?;
        let prefix = prefix_client(client_id);
        for definition in [INBOUND, OUTBOUND] {
            let mut table = transaction.open_table(definition).map_err(store_error)?;
            let keys = table
                .range(prefix.clone()..)
                .map_err(store_error)?
                .map(|row| row.map(|(key, _)| key.value()).map_err(store_error))
                .take_while(|key| {
                    key.as_ref().is_err() || key.as_ref().is_ok_and(|key| key.starts_with(&prefix))
                })
                .collect::<StoreResult<Vec<_>>>()?;
            for key in keys {
                table.remove(key).map_err(store_error)?;
            }
        }
        Ok(true)
    }
}
