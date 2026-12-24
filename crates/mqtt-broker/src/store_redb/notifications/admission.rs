use super::*;

pub(in crate::store_redb) fn clear_wakeup(
    tx: &redb::WriteTransaction,
    client_id: &str,
) -> StoreResult<()> {
    let session = tx
        .open_table(SESSIONS)
        .map_err(store_error)?
        .get(client_id.to_owned())
        .map_err(store_error)?
        .map(|v| v.value());
    if let Some(bytes) = session {
        let session = decode_session(&bytes).ok_or_else(corrupt)?;
        remove(tx, &durable_key(client_id, session.generation))?;
    }
    Ok(())
}

fn usage(tx: &redb::WriteTransaction) -> StoreResult<(u64, u64)> {
    let table = tx.open_table(METADATA).map_err(store_error)?;
    let value = table
        .get("notifications_usage".to_owned())
        .map_err(store_error)?
        .map(|v| v.value());
    let Some(value) = value else {
        return Ok((0, 0));
    };
    if value.len() != 16 {
        return Err(corrupt());
    }
    Ok((
        u64::from_le_bytes(value[..8].try_into().map_err(|_| corrupt())?),
        u64::from_le_bytes(value[8..].try_into().map_err(|_| corrupt())?),
    ))
}

fn set_usage(tx: &redb::WriteTransaction, count: u64, bytes: u64) -> StoreResult<()> {
    let mut value = count.to_le_bytes().to_vec();
    value.extend_from_slice(&bytes.to_le_bytes());
    tx.open_table(METADATA)
        .map_err(store_error)?
        .insert("notifications_usage".to_owned(), value)
        .map_err(store_error)?;
    Ok(())
}

pub(in crate::store_redb) fn remove(tx: &redb::WriteTransaction, key: &str) -> StoreResult<()> {
    let removed = tx
        .open_table(NOTIFICATIONS)
        .map_err(store_error)?
        .remove(key.to_owned())
        .map_err(store_error)?
        .map(|v| v.value());
    if let Some(value) = removed {
        let (count, bytes) = usage(tx)?;
        set_usage(
            tx,
            count.checked_sub(1).ok_or_else(corrupt)?,
            bytes
                .checked_sub((key.len() + value.len()) as u64)
                .ok_or_else(corrupt)?,
        )?;
    }
    Ok(())
}

pub(in crate::store_redb) fn put(
    tx: &redb::WriteTransaction,
    n: &Notification,
    limits: NotificationLimits,
) -> StoreResult<bool> {
    let key = n.key();
    let value = encode(n)?;
    let size = (key.len() + value.len()) as u64;
    if limits.max_entries == 0 || size > limits.max_bytes as u64 {
        return Ok(false);
    }
    let mut table = tx.open_table(NOTIFICATIONS).map_err(store_error)?;
    let old = table
        .get(key.clone())
        .map_err(store_error)?
        .map(|v| v.value());
    if let Some(raw) = &old {
        decode(raw).ok_or_else(corrupt)?;
    }
    let (count, bytes) = usage(tx)?;
    let mut next_count = count
        .checked_add(u64::from(old.is_none()))
        .ok_or_else(corrupt)?;
    let mut next_bytes = bytes
        .checked_sub(old.as_ref().map_or(0, |v| (key.len() + v.len()) as u64))
        .ok_or_else(corrupt)?
        .checked_add(size)
        .ok_or_else(corrupt)?;
    let fits = |c: u64, b: u64| c <= limits.max_entries as u64 && b <= limits.max_bytes as u64;
    let mut evictions = Vec::new();
    if !fits(next_count, next_bytes) && limits.drop_old {
        for row in table.range("l:".to_owned()..).map_err(store_error)? {
            let (k, v) = row.map_err(store_error)?;
            let k = k.value();
            if !k.starts_with("l:") {
                break;
            }
            if k == key {
                continue;
            }
            decode(&v.value()).ok_or_else(corrupt)?;
            next_count = next_count.checked_sub(1).ok_or_else(corrupt)?;
            next_bytes = next_bytes
                .checked_sub((k.len() + v.value().len()) as u64)
                .ok_or_else(corrupt)?;
            evictions.push(k);
            if fits(next_count, next_bytes) {
                break;
            }
        }
    }
    if !fits(next_count, next_bytes) {
        return Ok(false);
    }
    for k in evictions {
        table.remove(k).map_err(store_error)?;
    }
    table.insert(key, value).map_err(store_error)?;
    drop(table);
    set_usage(tx, next_count, next_bytes)?;
    Ok(true)
}
