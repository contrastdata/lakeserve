//! Tells the rest of the server of the tables that its sessions drop, while they drop them.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock, Weak};

/// What a statement takes from a name: a table that it drops or renames, or a database that it
/// drops with its tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedName {
    /// The catalog, as the server names it.
    pub catalog: String,
    /// The levels of the database.
    pub database: Vec<String>,
    /// The table, or `None` for every table of the database.
    pub table: Option<String>,
}

/// Learns of the names that the sessions of a server drop, around the drop.
///
/// [`Self::dropping`] is called before the catalog drops the name, and what it returns is
/// dropped once the catalog's drop is over, whether or not it took effect. A listener that must
/// not see the name in use while it is being dropped holds it back until then.
pub trait DropListener: Send + Sync {
    fn dropping<'a>(
        &'a self,
        name: &'a DroppedName,
    ) -> Pin<Box<dyn Future<Output = Box<dyn Send>> + Send + 'a>>;
}

/// The listeners of a server's drops, which the catalog managers of its sessions share. A
/// listener is held weakly and is forgotten once it is dropped.
#[derive(Default)]
pub struct DropListeners {
    listeners: RwLock<Vec<Weak<dyn DropListener>>>,
}

impl fmt::Debug for DropListeners {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let listeners = self
            .listeners
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("DropListeners")
            .field("listeners", &listeners)
            .finish()
    }
}

impl DropListeners {
    /// Adds a listener of every later drop, for as long as the caller keeps it.
    pub fn add(&self, listener: &Arc<dyn DropListener>) {
        let mut listeners = self
            .listeners
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        listeners.retain(|known| known.strong_count() > 0);
        listeners.push(Arc::downgrade(listener));
    }

    /// Tells the listeners that `name` is about to be dropped: what they return is to be
    /// dropped once the drop is over.
    pub async fn dropping(&self, name: &DroppedName) -> Vec<Box<dyn Send>> {
        let listeners = self
            .listeners
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        let mut held = Vec::with_capacity(listeners.len());
        for listener in listeners {
            held.push(listener.dropping(name).await);
        }
        held
    }
}
