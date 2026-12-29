//! The state of a worker with the options of its queries' sessions.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::common::Result;
use datafusion::execution::{SessionState, SessionStateBuilder};
use lakeserve_memory::detached;

use crate::options::session_options;

/// The most sets of options that a worker keeps a state for.
const KEPT: usize = 8;

/// A worker's state with the options of the queries that ran last. Nearly all queries have those
/// that their coordinators start sessions with. To set each option by its name and to register
/// every function again takes longer than a small query's scan, and an option that is deprecated
/// logs a warning each time.
pub(super) struct SessionStates {
    base: Arc<SessionState>,
    /// The latest first.
    kept: Mutex<VecDeque<Kept>>,
}

struct Kept {
    values: HashMap<String, String>,
    unset: Vec<String>,
    state: Arc<SessionState>,
}

impl SessionStates {
    pub(super) fn new(base: Arc<SessionState>) -> Self {
        Self {
            base,
            kept: Mutex::default(),
        }
    }

    /// The worker's state with the default session options but for `values` and the options
    /// `unset`, as a request has them. Its functions take the options.
    pub(super) fn with_options(
        &self,
        values: &HashMap<String, String>,
        unset: &[String],
    ) -> Result<Arc<SessionState>> {
        {
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            let found = kept
                .iter()
                .position(|kept| kept.values == *values && kept.unset == unset);
            if let Some(i) = found {
                if i > 0 {
                    kept.make_contiguous()[..=i].rotate_right(1);
                }
                return Ok(Arc::clone(&kept[0].state));
            }
        }
        // It outlives the query that it is first made for.
        detached(|| {
            let mut config = self.base.config().clone();
            *config.options_mut() = session_options(values, unset)?;
            let state = SessionStateBuilder::new_from_existing(self.base.as_ref().clone())
                .with_config(config)
                .build();
            let state = Arc::new(state);
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.truncate(KEPT - 1);
            kept.push_front(Kept {
                values: values.clone(),
                unset: unset.to_vec(),
                state: Arc::clone(&state),
            });
            Ok(state)
        })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn time_zone(state: &SessionState) -> Option<String> {
        let time_zone = &state.config().options().execution.time_zone;
        time_zone.as_ref().map(|time_zone| time_zone.to_string())
    }

    #[test]
    fn a_state_is_made_once_for_the_same_options() {
        let base = SessionStateBuilder::new().with_default_features().build();
        let functions = base.scalar_functions().len();
        let states = SessionStates::new(Arc::new(base));
        let with = |zone: &str| {
            let key = "datafusion.execution.time_zone".to_string();
            states
                .with_options(&HashMap::from([(key, zone.to_string())]), &[])
                .unwrap()
        };
        let tokyo = with("Asia/Tokyo");
        assert_eq!(time_zone(&tokyo).as_deref(), Some("Asia/Tokyo"));
        assert_eq!(tokyo.scalar_functions().len(), functions);
        let paris = with("Europe/Paris");
        assert_eq!(time_zone(&paris).as_deref(), Some("Europe/Paris"));
        assert!(Arc::ptr_eq(&tokyo, &with("Asia/Tokyo")));
        assert!(Arc::ptr_eq(&paris, &with("Europe/Paris")));
        // As many others take their place.
        for hour in 0..KEPT {
            with(&format!("+{hour:02}:00"));
        }
        assert!(!Arc::ptr_eq(&tokyo, &with("Asia/Tokyo")));
    }

    #[test]
    fn a_state_with_an_option_unset_is_another() {
        let base = SessionStateBuilder::new().with_default_features().build();
        let states = SessionStates::new(Arc::new(base));
        let values = HashMap::new();
        let set = states.with_options(&values, &[]).unwrap();
        let unset = ["datafusion.execution.parquet.compression".to_string()];
        let other = states.with_options(&values, &unset).unwrap();
        let compression = |state: &SessionState| {
            let options = state.config().options();
            options.execution.parquet.compression.is_some()
        };
        assert!(compression(&set) && !compression(&other));
        assert!(
            states
                .with_options(&HashMap::from([("no.option".into(), "1".into())]), &[])
                .is_err()
        );
    }
}
