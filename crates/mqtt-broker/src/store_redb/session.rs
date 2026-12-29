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
        self.store.scan_with(WILLS, None, |id, data| {
            decode_will(id, data).ok_or_else(corrupt)
        })
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        self.store.scan_with(SESSIONS, None, |client_id, bytes| {
            let mut session = decode_session(bytes).ok_or_else(corrupt)?;
            session.client_id = client_id;
            Ok(session)
        })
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
            .read_with(SESSIONS, client_id.to_owned(), |bytes| {
                let mut session = decode_session(bytes).ok_or_else(corrupt)?;
                session.client_id = client_id.to_owned();
                Ok(session)
            })
    }

    fn delete_session(&self, client_id: &str) -> StoreResult<()> {
        self.store.write(SESSIONS, client_id.to_owned(), None)
    }

    fn expired_sessions(&self, now: std::time::Instant) -> StoreResult<Vec<String>> {
        let mut expired = Vec::new();
        self.store.scan_with(SESSIONS, None, |client_id, bytes| {
            let session = decode_session(bytes).ok_or_else(corrupt)?;
            if session.expiry_at.is_some_and(|at| at <= now) {
                expired.push(client_id);
            }
            Ok(())
        })?;
        Ok(expired)
    }
}
