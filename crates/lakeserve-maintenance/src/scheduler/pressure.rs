use std::sync::Arc;

use tokio::sync::watch;

use super::Shared;
use crate::policy::Pressure;
use crate::table::TableId;

/// Read-only access to every table's pressure. Cheap to clone; outlives the scheduler, after
/// which every table reads [`Pressure::None`].
#[derive(Clone)]
pub struct PressureHandle {
    pub(super) shared: Arc<Shared>,
}

impl PressureHandle {
    /// The table's pressure at its last assessment. A table the scheduler does not maintain
    /// has none.
    pub fn get(&self, table: &TableId) -> Pressure {
        self.shared
            .lock()
            .get(table)
            .map_or(Pressure::None, |cell| *cell.pressure.borrow())
    }

    /// Follows one table's pressure.
    pub fn watch(&self, table: &TableId) -> PressureWatch {
        let mut tables = self.shared.lock();
        let cell = tables.entry(table.clone()).or_default();
        PressureWatch {
            receiver: cell.pressure.subscribe(),
        }
    }
}

/// One table's pressure, with a way to wait for it to change.
pub struct PressureWatch {
    receiver: watch::Receiver<Pressure>,
}

impl PressureWatch {
    pub fn get(&self) -> Pressure {
        *self.receiver.borrow()
    }

    /// Waits for the pressure to change and returns the new value. Returns
    /// [`Pressure::None`] once the scheduler is gone.
    pub async fn changed(&mut self) -> Pressure {
        match self.receiver.changed().await {
            Ok(()) => *self.receiver.borrow_and_update(),
            Err(_) => Pressure::None,
        }
    }

    /// Returns once the pressure is below hard: at once when it already is.
    pub async fn below_hard(&mut self) {
        let _ = self
            .receiver
            .wait_for(|pressure| *pressure < Pressure::Hard)
            .await;
    }
}
