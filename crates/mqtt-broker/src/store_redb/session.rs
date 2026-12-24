use super::*;
use crate::store::StoredWill;

impl SessionStore for RedbSessionStore {
    fn save_will(&self, will: &StoredWill) -> StoreResult<()> {
        self.store.write(
            WILLS,
            will.identity.client_id.clone(),
            Some(encode_will(will)?),
        )
    }

    fn delete_will(&self, client_id: &str) -> StoreResult<()> {
        self.store.write(WILLS, client_id.to_owned(), None)
    }

    fn list_wills(&self) -> StoreResult<Vec<StoredWill>> {
        self.store
            .scan(WILLS, None)?
            .into_iter()
            .map(|(id, data)| decode_will(id, &data).ok_or_else(corrupt))
            .collect()
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        self.store
            .scan(SESSIONS, None)?
            .into_iter()
            .map(|(client_id, bytes)| {
                let mut session = decode_session(&bytes).ok_or_else(corrupt)?;
                session.client_id = client_id;
                Ok(session)
            })
            .collect()
    }

    fn save_session(&self, session: &StoredSession) -> StoreResult<()> {
        self.store.write(
            SESSIONS,
            session.client_id.clone(),
            Some(encode_session(session)),
        )
    }

    fn load_session(&self, client_id: &str) -> StoreResult<Option<StoredSession>> {
        self.store
            .read(SESSIONS, client_id.to_owned())?
            .map(|bytes| {
                let mut session = decode_session(&bytes).ok_or_else(corrupt)?;
                session.client_id = client_id.to_owned();
                Ok(session)
            })
            .transpose()
    }

    fn delete_session(&self, client_id: &str) -> StoreResult<()> {
        self.store.write(SESSIONS, client_id.to_owned(), None)
    }

    fn expired_sessions(&self, now: std::time::Instant) -> StoreResult<Vec<String>> {
        let mut expired = Vec::new();
        for (client_id, bytes) in self.store.scan(SESSIONS, None)? {
            let session = decode_session(&bytes).ok_or_else(corrupt)?;
            if session.expiry_at.is_some_and(|at| at <= now) {
                expired.push(client_id);
            }
        }
        Ok(expired)
    }
}
