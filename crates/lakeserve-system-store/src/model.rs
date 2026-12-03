//! Backend-neutral system store model types.

use serde::{Deserialize, Serialize};

use crate::catalog::{OptionRow, SessionRow};

macro_rules! primary_key {
    ($name:ident { $($field:ident: $ty:ty),+ $(,)? }) => {
        #[derive(Debug, Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
        pub struct $name { $(pub $field: $ty),+ }
    };
}

primary_key!(OptionPrimaryKey { key: String });
primary_key!(SessionPrimaryKey { session_id: String });

/// Marker for a typed primary table in a store backend.
pub trait StoreTable {
    const NAME: &'static str;
    type Key: Clone + Ord + Send + Sync + 'static;
    type Value: Clone + Send + Sync + 'static;
}

macro_rules! table {
    ($name:ident, $store_name:literal, $key:ty, $value:ty) => {
        pub struct $name;

        impl StoreTable for $name {
            const NAME: &'static str = $store_name;
            type Key = $key;
            type Value = $value;
        }
    };
}

table!(OptionTable, "options", OptionPrimaryKey, OptionRow);
table!(SessionTable, "sessions", SessionPrimaryKey, SessionRow);
