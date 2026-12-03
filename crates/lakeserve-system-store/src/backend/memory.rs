//! Actor-owned in-memory backend.

use std::borrow::{Borrow, BorrowMut};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::ops::Bound;

use crate::access::{DirectStoreBackend, StoreReader, StoreWriter, TableReader, TableWriter};
use crate::catalog::{OptionRow, SessionRow};
use crate::model::{OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable};

/// All in-memory backend state.
#[derive(Debug, Default)]
pub(crate) struct MemoryBackendState {
    options: BTreeMap<OptionPrimaryKey, OptionRow>,
    sessions: BTreeMap<SessionPrimaryKey, SessionRow>,
}

/// Adapts borrowed in-memory state to the typed store contracts.
pub(crate) struct MemoryAccessor<S> {
    state: S,
}

pub(crate) type MemoryReader<'a> = MemoryAccessor<&'a MemoryBackendState>;
pub(crate) type MemoryWriter<'a> = MemoryAccessor<&'a mut MemoryBackendState>;

/// Actor-owned in-memory backend. Its accessors are deliberately infallible in practice.
#[derive(Default)]
pub(crate) struct MemoryBackend {
    state: MemoryBackendState,
}

impl DirectStoreBackend for MemoryBackend {
    type Reader<'a> = MemoryReader<'a>;
    type Writer<'a> = MemoryWriter<'a>;

    fn read(&self) -> Self::Reader<'_> {
        MemoryAccessor { state: &self.state }
    }

    fn write(&mut self) -> Self::Writer<'_> {
        MemoryAccessor {
            state: &mut self.state,
        }
    }
}

macro_rules! table {
    ($marker:ty, $key:ty, $value:ty, $field:ident) => {
        impl<S> TableReader<$marker, Infallible> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState>,
        {
            fn get(&self, key: &$key) -> Result<Option<$value>, Infallible> {
                Ok(self.state.borrow().$field.get(key).cloned())
            }

            fn scan(
                &self,
                lower: Bound<$key>,
                upper: Bound<$key>,
                visitor: &mut dyn FnMut($key, $value) -> bool,
            ) -> Result<(), Infallible> {
                for (key, value) in self.state.borrow().$field.range((lower, upper)) {
                    if !visitor(key.clone(), value.clone()) {
                        break;
                    }
                }
                Ok(())
            }
        }

        impl<S> TableWriter<$marker, Infallible> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>,
        {
            fn put(&mut self, key: $key, value: $value) -> Result<(), Infallible> {
                self.state.borrow_mut().$field.insert(key, value);
                Ok(())
            }

            fn delete(&mut self, key: &$key) -> Result<(), Infallible> {
                self.state.borrow_mut().$field.remove(key);
                Ok(())
            }
        }
    };
}

table!(OptionTable, OptionPrimaryKey, OptionRow, options);
table!(SessionTable, SessionPrimaryKey, SessionRow, sessions);

impl<S> StoreReader for MemoryAccessor<S>
where
    S: Borrow<MemoryBackendState>,
{
    type Error = Infallible;
}

impl<S> StoreWriter for MemoryAccessor<S> where
    S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>
{
}
