//! Fjall transactional backend expressed through the typed store contracts.

use std::borrow::Borrow;
use std::ops::Bound;
use std::path::Path;

use fjall::{
    KeyspaceCreateOptions, PersistMode, Readable, SingleWriterTxDatabase, SingleWriterTxKeyspace,
    SingleWriterWriteTx, Snapshot,
};

use crate::access::{
    Commit, StoreReader, StoreWriter, TableReader, TableWriter, TransactionalStoreBackend,
};
use crate::backend::codec::{
    CodecError, CodecResult, OrderedKeyCodec, OrderedKeyCodecExt, ValueCodec,
};
use crate::catalog::{OptionRow, SessionRow};
use crate::model::{OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable, StoreTable};

impl From<CodecError> for fjall::Error {
    fn from(error: CodecError) -> Self {
        Self::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    }
}

#[derive(Clone)]
pub(crate) struct FjallBackend {
    pub(crate) db: SingleWriterTxDatabase,
    pub(crate) options: SingleWriterTxKeyspace,
    pub(crate) sessions: SingleWriterTxKeyspace,
}

impl FjallBackend {
    pub(crate) fn open(path: impl AsRef<Path>) -> fjall::Result<Self> {
        let path = path.as_ref();
        if !path.is_dir() {
            return Err(fjall::Error::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "system store path does not exist or is not a directory: {}",
                    path.display()
                ),
            )));
        }
        let db = SingleWriterTxDatabase::builder(path).open()?;
        let open_keyspace = |name| db.keyspace(name, KeyspaceCreateOptions::default);
        Ok(Self {
            options: open_keyspace(OptionTable::NAME)?,
            sessions: open_keyspace(SessionTable::NAME)?,
            db,
        })
    }
}

/// Adapts a Fjall reader and backend handle to the typed store contracts.
pub(crate) struct FjallAccessor<I, B> {
    inner: I,
    backend: B,
}

pub(crate) type FjallSnapshot = FjallAccessor<Snapshot, FjallBackend>;
pub(crate) type FjallTransaction<'a> = FjallAccessor<SingleWriterWriteTx<'a>, &'a FjallBackend>;

fn encoded_bound<K>(bound: Bound<K>, encode: impl Fn(&K) -> Vec<u8>) -> Bound<Vec<u8>> {
    match bound {
        Bound::Included(key) => Bound::Included(encode(&key)),
        Bound::Excluded(key) => Bound::Excluded(encode(&key)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn table_scan<R, K, V>(
    reader: &R,
    keyspace: &SingleWriterTxKeyspace,
    lower: Bound<K>,
    upper: Bound<K>,
    encode: impl Fn(&K) -> Vec<u8>,
    decode: impl Fn(&[u8]) -> CodecResult<K>,
    visitor: &mut dyn FnMut(K, V) -> bool,
) -> fjall::Result<()>
where
    R: Readable,
    V: ValueCodec,
{
    let lower = encoded_bound(lower, &encode);
    let upper = encoded_bound(upper, &encode);
    for guard in reader.range(keyspace, (lower, upper)) {
        let (key, value) = guard.into_inner()?;
        let key = decode(&key)?;
        let value = V::decode_value(&value)?;
        if !visitor(key, value) {
            break;
        }
    }
    Ok(())
}

macro_rules! table {
    ($marker:ty, $key:ty, $value:ty, $keyspace:ident, $encode:expr, $decode:expr) => {
        impl<I, B> TableReader<$marker, fjall::Error> for FjallAccessor<I, B>
        where
            I: Readable,
            B: Borrow<FjallBackend>,
        {
            fn get(&self, key: &$key) -> Result<Option<$value>, fjall::Error> {
                let Some(value) = self
                    .inner
                    .get(&self.backend.borrow().$keyspace, $encode(key))?
                else {
                    return Ok(None);
                };
                Ok(Some(<$value as ValueCodec>::decode_value(&value)?))
            }

            fn scan(
                &self,
                lower: Bound<$key>,
                upper: Bound<$key>,
                visitor: &mut dyn FnMut($key, $value) -> bool,
            ) -> Result<(), fjall::Error> {
                let backend = self.backend.borrow();
                table_scan(
                    &self.inner,
                    &backend.$keyspace,
                    lower,
                    upper,
                    $encode,
                    $decode,
                    visitor,
                )
            }
        }

        impl<B> TableWriter<$marker, fjall::Error> for FjallAccessor<SingleWriterWriteTx<'_>, B>
        where
            B: Borrow<FjallBackend>,
        {
            fn put(&mut self, key: $key, value: $value) -> Result<(), fjall::Error> {
                self.inner.insert(
                    &self.backend.borrow().$keyspace,
                    $encode(&key),
                    <$value as ValueCodec>::encode_value(&value)?,
                );
                Ok(())
            }

            fn delete(&mut self, key: &$key) -> Result<(), fjall::Error> {
                self.inner
                    .remove(&self.backend.borrow().$keyspace, $encode(key));
                Ok(())
            }
        }
    };
}

table!(
    OptionTable,
    OptionPrimaryKey,
    OptionRow,
    options,
    |key: &OptionPrimaryKey| key.encoded_key(),
    OptionPrimaryKey::decode_key
);
table!(
    SessionTable,
    SessionPrimaryKey,
    SessionRow,
    sessions,
    |key: &SessionPrimaryKey| key.encoded_key(),
    SessionPrimaryKey::decode_key
);

impl<I, B> StoreReader for FjallAccessor<I, B>
where
    I: Readable,
    B: Borrow<FjallBackend>,
{
    type Error = fjall::Error;
}

impl<B> StoreWriter for FjallAccessor<SingleWriterWriteTx<'_>, B> where B: Borrow<FjallBackend> {}

impl TransactionalStoreBackend for FjallBackend {
    type Error = fjall::Error;
    type Snapshot = FjallSnapshot;
    type Transaction<'a> = FjallTransaction<'a>;

    fn snapshot(&self) -> Result<Self::Snapshot, Self::Error> {
        Ok(FjallAccessor {
            inner: self.db.read_tx(),
            backend: self.clone(),
        })
    }

    fn transaction(&self) -> Result<Self::Transaction<'_>, Self::Error> {
        Ok(FjallAccessor {
            inner: self.db.write_tx(),
            backend: self,
        })
    }

    fn flush(&self) -> Result<(), Self::Error> {
        self.db.persist(PersistMode::SyncAll)
    }
}

impl Commit for FjallTransaction<'_> {
    type Error = fjall::Error;

    fn commit(self) -> Result<(), Self::Error> {
        self.inner.commit()
    }
}

#[cfg(test)]
mod tests {
    use super::FjallBackend;
    use crate::access::{Commit, StoreReader, TransactionalStoreBackend};
    use crate::engine::write_event;
    use crate::model::{OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable};
    use crate::{SystemEvent, SystemStoreResult};

    #[test]
    fn persists_typed_table_writes() -> SystemStoreResult<()> {
        let directory = tempfile::tempdir().map_err(fjall::Error::from)?;
        let store = FjallBackend::open(directory.path())?;
        let mut transaction = store.transaction()?;
        write_event(
            &mut transaction,
            SystemEvent::OptionCreated {
                key: "key".to_string(),
                value: "value".to_string(),
            },
        )?;
        transaction.commit()?;
        drop(store);

        let reopened = FjallBackend::open(directory.path())?;
        let snapshot = reopened.snapshot()?;
        assert_eq!(
            snapshot
                .table::<OptionTable>()
                .get(&OptionPrimaryKey {
                    key: "key".to_string(),
                })?
                .map(|row| row.value),
            Some("value".to_string())
        );
        Ok(())
    }

    #[test]
    fn a_removed_session_loses_its_row() -> SystemStoreResult<()> {
        let directory = tempfile::tempdir().map_err(fjall::Error::from)?;
        let store = FjallBackend::open(directory.path())?;
        let key = |session_id: &str| SessionPrimaryKey {
            session_id: session_id.to_string(),
        };
        let mut transaction = store.transaction()?;
        for session_id in ["kept", "removed"] {
            write_event(
                &mut transaction,
                SystemEvent::SessionCreated {
                    session_id: session_id.to_string(),
                    user_id: "user".to_string(),
                    status: "RUNNING".to_string(),
                    created_at: chrono::Utc::now(),
                },
            )?;
        }
        transaction.commit()?;
        let mut transaction = store.transaction()?;
        write_event(
            &mut transaction,
            SystemEvent::SessionRemoved {
                session_id: "removed".to_string(),
            },
        )?;
        transaction.commit()?;
        drop(store);

        let reopened = FjallBackend::open(directory.path())?;
        let snapshot = reopened.snapshot()?;
        let sessions = snapshot.table::<SessionTable>();
        assert!(sessions.get(&key("kept"))?.is_some());
        assert!(sessions.get(&key("removed"))?.is_none());
        Ok(())
    }
}
