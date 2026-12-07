//! The states of tables that the queries of sessions with a maximum staleness read.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use lakeserve_common_datafusion::catalog::TableStatus;
use tokio::time::Instant;

use crate::provider::Namespace;

/// The longest that a catalog may take to return a state for the state to be held. A state
/// asked for before its table was replaced may be that of the table that was there: what tells
/// so is kept for this long, and a state that took longer cannot be told from one.
const ASKED_WITHIN: Duration = Duration::from_secs(300);

/// How long a table whose catalog was found not to name its files is read without asking
/// again whether it does: as long as what tells of a replaced table is kept.
pub(super) const NOT_HELD_FOR: Duration = ASKED_WITHIN;

/// How often the states that no session reads any longer are dropped.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// A table of a catalog of the server.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PinnedTable {
    pub catalog: String,
    pub database: Namespace,
    pub table: String,
}

impl PinnedTable {
    /// The name that the table shares with every spelling of its name that differs in case
    /// alone: a catalog may take them all for one table.
    pub fn folded(&self) -> Self {
        Self {
            catalog: self.catalog.to_lowercase(),
            database: folded(&self.database),
            table: self.table.to_lowercase(),
        }
    }

    /// Whether the table, by its folded name, is in the database of the folded name, or in a
    /// database under it.
    fn is_in(&self, catalog: &str, database: &Namespace) -> bool {
        self.catalog == catalog
            && self.database.head == database.head
            && self.database.tail.starts_with(&database.tail)
    }
}

fn folded(database: &Namespace) -> Namespace {
    Namespace {
        head: database.head.to_lowercase().into(),
        tail: database
            .tail
            .iter()
            .map(|name| name.to_lowercase().into())
            .collect(),
    }
}

struct Pin {
    status: TableStatus,
    /// When the catalog was asked for the state.
    taken: Instant,
}

impl Pin {
    /// Whether sessions that allow `staleness` still read the state at `now`.
    fn held(&self, staleness: Duration, now: Instant) -> bool {
        now.duration_since(self.taken) < staleness
    }

    /// Whether a session that last changed the table at `changed` reads the state too: one
    /// asked for before the change, or as it was made, may lack what the session wrote.
    fn read_by(&self, staleness: Duration, changed: Option<Instant>, now: Instant) -> bool {
        self.held(staleness, now) && changed.is_none_or(|changed| self.taken > changed)
    }
}

/// The states held of a table, by the name of the table as a query spells it, and by the
/// staleness of the sessions that read each.
type States = HashMap<PinnedTable, HashMap<Duration, Pin>>;

#[derive(Default)]
struct Held {
    /// The states held of each table, by its folded name.
    tables: HashMap<PinnedTable, States>,
    /// When each table was last dropped, replaced or renamed, by its folded name.
    replaced: HashMap<PinnedTable, Instant>,
    /// When databases were dropped, by the folded names of their catalogs and their own.
    dropped: Vec<(String, Namespace, Instant)>,
    /// When each table was last found to be one whose catalog does not name its files, by its
    /// folded name: no state is held of such a table.
    not_held: HashMap<PinnedTable, Instant>,
    swept: Option<Instant>,
}

impl Held {
    /// Whether the table of the folded name was replaced, or its database dropped, since
    /// `asked`.
    fn replaced_since(&self, table: &PinnedTable, asked: Instant) -> bool {
        let replaced = self.replaced.get(table).is_some_and(|at| *at >= asked);
        let dropped = |(catalog, database, at): &(String, Namespace, Instant)| {
            *at >= asked && table.is_in(catalog, database)
        };
        replaced || self.dropped.iter().any(dropped)
    }

    /// Whether a session that last changed the table of the folded name at `changed` reads
    /// every state that is held of the table at `now`, or that may come to be: the session need
    /// not know of the change any longer.
    fn all_since(&self, table: &PinnedTable, changed: Instant, now: Instant) -> bool {
        // A state asked for before the change may still arrive, and be held.
        if now.duration_since(changed) < ASKED_WITHIN {
            return false;
        }
        self.tables.get(table).is_none_or(|states| {
            let mut pins = states.values().flatten();
            pins.all(|(staleness, pin)| !pin.held(*staleness, now) || pin.taken > changed)
        })
    }

    /// Drops what nothing reads any longer, if it has been a while.
    fn sweep(&mut self, now: Instant) {
        if self
            .swept
            .is_some_and(|swept| now.duration_since(swept) < SWEEP_EVERY)
        {
            return;
        }
        self.swept = Some(now);
        self.tables.retain(|_, states| {
            states.retain(|_, states| {
                states.retain(|staleness, pin| pin.held(*staleness, now));
                !states.is_empty()
            });
            !states.is_empty()
        });
        let told = |at: &Instant| now.duration_since(*at) < ASKED_WITHIN;
        self.replaced.retain(|_, at| told(at));
        self.dropped.retain(|(_, _, at)| told(at));
        self.not_held
            .retain(|_, at| now.duration_since(*at) < NOT_HELD_FOR);
    }
}

/// The states of tables that the queries of a server read for as long as their sessions allow:
/// the sessions that allow a table the same staleness read the same state of it, which changes
/// once in that time however often the table does. A plan over the table reads the same files
/// for as long, and so keeps its fingerprint, and what was kept of it for reuse.
#[derive(Default)]
pub struct TablePins {
    held: Mutex<Held>,
}

impl TablePins {
    /// Lets go of every state held, so that sessions next read each table as the catalog has
    /// it, as on a server that starts. What was replaced or dropped meanwhile is still
    /// remembered, so that a state asked for before is not held after all.
    pub fn clear(&self) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.tables.clear();
        held.not_held.clear();
    }

    /// The state of `table` that a session which allows `staleness`, and which last changed the
    /// table at `changed`, reads at `now` without asking the catalog, if there is one.
    pub fn get(
        &self,
        table: &PinnedTable,
        staleness: Duration,
        changed: Option<Instant>,
        now: Instant,
    ) -> Option<TableStatus> {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let pin = held
            .tables
            .get(&table.folded())?
            .get(table)?
            .get(&staleness)?;
        pin.read_by(staleness, changed, now)
            .then(|| pin.status.clone())
    }

    /// The state of `table` that such a session reads at `now`, when `current` is the state that
    /// the catalog, asked at `asked`, had of the table: the state held if the session reads it, as
    /// another session may have had it held since [`Self::get`] found none. Otherwise `current`,
    /// which is held from when it was asked for unless other sessions still read the state
    /// held: the session that changed the table reads past that state, and leaves it to them.
    /// Nor is `current` held if the table was replaced since it was asked for, as it may be the
    /// state of the table that was there.
    pub fn pin(
        &self,
        table: PinnedTable,
        staleness: Duration,
        changed: Option<Instant>,
        current: TableStatus,
        asked: Instant,
        now: Instant,
    ) -> TableStatus {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.sweep(now);
        let folded = table.folded();
        if now.duration_since(asked) >= ASKED_WITHIN || held.replaced_since(&folded, asked) {
            return current;
        }
        let states = held.tables.entry(folded).or_default();
        let states = states.entry(table).or_default();
        // Each staleness that sessions ever allowed the table has left a state here.
        states.retain(|staleness, pin| pin.held(*staleness, now));
        match states.get(&staleness) {
            Some(pin) if pin.read_by(staleness, changed, now) => pin.status.clone(),
            Some(_) => current,
            None => {
                let status = current.clone();
                let taken = asked;
                states.insert(staleness, Pin { status, taken });
                current
            }
        }
    }

    /// Whether `table` was found a while ago at most to be one whose catalog does not name
    /// its files: a session reads it at `now` as one that allows no staleness does, and the
    /// catalog is not asked again whether it is such a table.
    pub fn is_not_held(&self, table: &PinnedTable, now: Instant) -> bool {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let found = held.not_held.get(&table.folded());
        found.is_some_and(|at| now.duration_since(*at) < NOT_HELD_FOR)
    }

    /// Notes that the catalog, asked at `asked`, had a state of `table` that does not name
    /// the files of the table, unless the table was replaced since: the answer may be about
    /// the table that was there.
    pub fn not_held(&self, table: &PinnedTable, asked: Instant, now: Instant) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.sweep(now);
        let table = table.folded();
        if !held.replaced_since(&table, asked) {
            held.not_held.insert(table, asked);
        }
    }

    /// Drops the states held of `table` under every spelling of its name, as it was dropped,
    /// replaced or renamed at `now`, or lost files: the files of those states may be gone.
    pub fn forget(&self, table: &PinnedTable, now: Instant) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.sweep(now);
        let table = table.folded();
        held.tables.remove(&table);
        held.not_held.remove(&table);
        held.replaced.insert(table, now);
    }

    /// Drops the states held of the tables of `database` of `catalog`, which was dropped at
    /// `now`, and of those of the databases under it.
    pub fn forget_database(&self, catalog: &str, database: &Namespace, now: Instant) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.sweep(now);
        let catalog = catalog.to_lowercase();
        let database = folded(database);
        held.tables
            .retain(|table, _| !table.is_in(&catalog, &database));
        held.not_held
            .retain(|table, _| !table.is_in(&catalog, &database));
        held.dropped.push((catalog, database, now));
    }
}

/// When a session last changed each table that it changed, by the folded name of the table:
/// the session reads what it wrote under every spelling of the name.
#[derive(Default)]
pub struct TableChanges {
    changed: HashMap<PinnedTable, Instant>,
    swept: Option<Instant>,
}

impl TableChanges {
    /// When the session last changed `table`, if that still tells the states that it reads.
    pub fn of(&self, table: &PinnedTable) -> Option<Instant> {
        self.changed.get(&table.folded()).copied()
    }

    /// Notes that the session changed `table` at `now`. Once in a while, drops the changes
    /// that every state of `pins` was asked for after: a session that changes ever new tables
    /// would keep one of each otherwise.
    pub fn note(&mut self, table: &PinnedTable, now: Instant, pins: &TablePins) {
        if self
            .swept
            .is_none_or(|swept| now.duration_since(swept) >= SWEEP_EVERY)
        {
            self.swept = Some(now);
            let held = pins.held.lock().unwrap_or_else(PoisonError::into_inner);
            self.changed
                .retain(|table, changed| !held.all_since(table, *changed, now));
        }
        self.changed.insert(table.folded(), now);
    }

    /// Drops the changes to the tables of `database` of `catalog`, which was dropped, and to
    /// those of the databases under it: no state from before is held of them.
    pub fn forget_database(&mut self, catalog: &str, database: &Namespace) {
        let catalog = catalog.to_lowercase();
        let database = folded(database);
        self.changed
            .retain(|table, _| !table.is_in(&catalog, &database));
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_common_datafusion::catalog::TableKind;

    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    fn table(name: &str) -> PinnedTable {
        PinnedTable {
            catalog: "c".to_string(),
            database: vec!["d".to_string()].try_into().unwrap(),
            table: name.to_string(),
        }
    }

    /// The state of table `t` at the metadata file `version`.
    fn state(version: &str) -> TableStatus {
        TableStatus {
            catalog: Some("c".to_string()),
            database: vec!["d".to_string()],
            name: "t".to_string(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: None,
                format: "iceberg".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![("metadata_location".to_string(), version.to_string())],
                is_external: true,
            },
        }
    }

    fn version(status: &TableStatus) -> String {
        match &status.kind {
            TableKind::Table { properties, .. } => properties[0].1.clone(),
            _ => unreachable!(),
        }
    }

    /// The version of `t` that a session reads at `now`, when the catalog has it at `current`.
    fn read(
        pins: &TablePins,
        staleness: Duration,
        changed: Option<Instant>,
        current: &str,
        now: Instant,
    ) -> String {
        read_of(pins, "t", staleness, changed, current, now)
    }

    /// The version of the table that a session reads by the name `name`.
    fn read_of(
        pins: &TablePins,
        name: &str,
        staleness: Duration,
        changed: Option<Instant>,
        current: &str,
        now: Instant,
    ) -> String {
        let status = match pins.get(&table(name), staleness, changed, now) {
            Some(status) => status,
            None => pins.pin(table(name), staleness, changed, state(current), now, now),
        };
        version(&status)
    }

    /// The number of states that are held, read or not.
    fn states(pins: &TablePins) -> usize {
        let held = pins.held.lock().unwrap();
        let states = held.tables.values().flat_map(HashMap::values);
        states.map(HashMap::len).sum()
    }

    #[test]
    fn a_state_is_read_for_as_long_as_sessions_allow_and_then_replaced() {
        let pins = TablePins::default();
        let start = Instant::now();
        assert_eq!(read(&pins, MINUTE, None, "v1", start), "v1");
        // The table changes, and the state that sessions read does not.
        let later = start + Duration::from_secs(59);
        assert_eq!(read(&pins, MINUTE, None, "v2", later), "v1");
        assert_eq!(read(&pins, MINUTE, None, "v3", start + MINUTE), "v3");
        // The staleness counts from when the state was taken, not from when it was last read.
        assert_eq!(read(&pins, MINUTE, None, "v4", later + MINUTE), "v3");
        assert_eq!(read(&pins, MINUTE, None, "v4", start + 2 * MINUTE), "v4");
    }

    #[test]
    fn sessions_that_allow_another_staleness_read_a_state_of_their_own() {
        let pins = TablePins::default();
        let start = Instant::now();
        assert_eq!(read(&pins, MINUTE, None, "v1", start), "v1");
        let later = start + Duration::from_secs(30);
        assert_eq!(read(&pins, 10 * MINUTE, None, "v2", later), "v2");
        assert_eq!(read(&pins, MINUTE, None, "v3", later), "v1");
        assert_eq!(
            read(&pins, 10 * MINUTE, None, "v3", start + 5 * MINUTE),
            "v2"
        );
        assert_eq!(read(&pins, MINUTE, None, "v3", start + 5 * MINUTE), "v3");
        // Another table has states of its own.
        assert!(pins.get(&table("u"), MINUTE, None, later).is_none());
    }

    #[test]
    fn a_session_that_changed_the_table_reads_past_the_state_others_read() {
        let pins = TablePins::default();
        let start = Instant::now();
        assert_eq!(read(&pins, MINUTE, None, "v1", start), "v1");
        // The session writes v2 ten seconds in: it reads what it wrote, and the others what
        // they read before, until the state they read is replaced.
        let changed = Some(start + Duration::from_secs(10));
        let later = start + Duration::from_secs(20);
        assert_eq!(read(&pins, MINUTE, changed, "v2", later), "v2");
        assert_eq!(read(&pins, MINUTE, None, "v2", later), "v1");
        // The table changes again, and the session reads that too: no state is held for it.
        assert_eq!(read(&pins, MINUTE, changed, "v3", later), "v3");
        assert_eq!(read(&pins, MINUTE, None, "v3", later), "v1");
        // A state taken since the session wrote has what it wrote: it reads that state.
        assert_eq!(read(&pins, MINUTE, None, "v3", start + MINUTE), "v3");
        let after = start + MINUTE + Duration::from_secs(1);
        assert_eq!(read(&pins, MINUTE, changed, "v4", after), "v3");
    }

    #[test]
    fn a_session_that_changed_the_table_has_its_state_held_when_none_is_read() {
        let pins = TablePins::default();
        let start = Instant::now();
        // A state taken at the instant of the change may lack it.
        assert_eq!(read(&pins, MINUTE, None, "v1", start), "v1");
        assert_eq!(read(&pins, MINUTE, Some(start), "v2", start), "v2");
        // Once the state has run out, what the session reads is held for every session.
        assert_eq!(read(&pins, MINUTE, Some(start), "v3", start + MINUTE), "v3");
        let later = start + MINUTE + Duration::from_secs(30);
        assert_eq!(read(&pins, MINUTE, None, "v4", later), "v3");
        assert_eq!(read(&pins, MINUTE, Some(start), "v4", later), "v3");
    }

    #[test]
    fn a_state_that_another_session_had_held_meanwhile_is_the_one_read() {
        let pins = TablePins::default();
        let start = Instant::now();
        // Two sessions find no state and ask the catalog, which answers them differently.
        assert!(pins.get(&table("t"), MINUTE, None, start).is_none());
        assert!(pins.get(&table("t"), MINUTE, None, start).is_none());
        let first = pins.pin(table("t"), MINUTE, None, state("v1"), start, start);
        let second = pins.pin(table("t"), MINUTE, None, state("v2"), start, start);
        assert_eq!(
            (version(&first), version(&second)),
            ("v1".into(), "v1".into())
        );
    }

    #[test]
    fn a_state_is_held_from_when_the_catalog_was_asked_for_it() {
        let pins = TablePins::default();
        let start = Instant::now();
        // The catalog is asked for v1, another session writes v2 two seconds later, and the
        // answer arrives after that: the state lacks what the session wrote.
        let changed = Some(start + Duration::from_secs(2));
        let arrived = start + Duration::from_secs(5);
        let asked = pins.pin(table("t"), MINUTE, None, state("v1"), start, arrived);
        assert_eq!(version(&asked), "v1");
        assert_eq!(read(&pins, MINUTE, changed, "v2", arrived), "v2");
        assert_eq!(read(&pins, MINUTE, None, "v2", arrived), "v1");
        // The state is no staler than allowed, counted from when it was true.
        let later = arrived + Duration::from_secs(54);
        assert_eq!(read(&pins, MINUTE, None, "v3", later), "v1");
        assert_eq!(read(&pins, MINUTE, None, "v3", start + MINUTE), "v3");
    }

    #[test]
    fn a_table_that_is_dropped_has_no_state() {
        let pins = TablePins::default();
        let start = Instant::now();
        assert_eq!(read(&pins, MINUTE, None, "v1", start), "v1");
        assert_eq!(read(&pins, 10 * MINUTE, None, "v1", start), "v1");
        let later = start + Duration::from_secs(1);
        pins.forget(&table("t"), later);
        let after = start + Duration::from_secs(2);
        assert_eq!(read(&pins, MINUTE, None, "v2", after), "v2");
        assert_eq!(read(&pins, 10 * MINUTE, None, "v2", after), "v2");
        assert_eq!(read(&pins, MINUTE, None, "v3", after), "v2");
    }

    #[test]
    fn a_state_asked_for_before_its_table_was_replaced_is_not_held() {
        let pins = TablePins::default();
        let start = Instant::now();
        // The catalog is asked for the table, which is then replaced: the answer is the state
        // of the table that was there, for this query and for no other.
        let replaced = start + Duration::from_secs(1);
        pins.forget(&table("t"), replaced);
        let arrived = start + Duration::from_secs(2);
        let old = pins.pin(table("t"), MINUTE, None, state("old"), start, arrived);
        assert_eq!(version(&old), "old");
        assert!(pins.get(&table("t"), MINUTE, None, arrived).is_none());
        // Nor one asked for as it was replaced.
        pins.pin(table("t"), MINUTE, None, state("old"), replaced, arrived);
        assert!(pins.get(&table("t"), MINUTE, None, arrived).is_none());
        assert_eq!(read(&pins, MINUTE, None, "new", arrived), "new");
        assert_eq!(read(&pins, MINUTE, None, "newer", arrived), "new");
    }

    #[test]
    fn a_state_that_took_longer_than_replacements_are_remembered_is_not_held() {
        let pins = TablePins::default();
        let start = Instant::now();
        pins.forget(&table("t"), start + Duration::from_secs(1));
        // What told that the table was replaced is dropped, here by a read of another table.
        let arrived = start + ASKED_WITHIN + SWEEP_EVERY;
        assert_eq!(read_of(&pins, "u", MINUTE, None, "v1", arrived), "v1");
        assert!(pins.held.lock().unwrap().replaced.is_empty());
        let hour = 60 * MINUTE;
        let old = pins.pin(table("t"), hour, None, state("old"), start, arrived);
        assert_eq!(version(&old), "old");
        assert!(pins.get(&table("t"), hour, None, arrived).is_none());
    }

    #[test]
    fn a_table_is_forgotten_under_every_spelling_of_its_name() {
        let pins = TablePins::default();
        let start = Instant::now();
        // Each spelling has a state of its own.
        assert_eq!(read_of(&pins, "t", MINUTE, None, "v1", start), "v1");
        let later = start + Duration::from_secs(1);
        assert_eq!(read_of(&pins, "T", MINUTE, None, "v2", later), "v2");
        assert_eq!(read_of(&pins, "t", MINUTE, None, "v2", later), "v1");
        pins.forget(&table("T"), start + Duration::from_secs(2));
        let after = start + Duration::from_secs(3);
        assert!(pins.get(&table("t"), MINUTE, None, after).is_none());
        assert!(pins.get(&table("T"), MINUTE, None, after).is_none());
        // And tells of a state asked for under another spelling that the table was replaced.
        pins.pin(table("t"), MINUTE, None, state("old"), later, after);
        assert!(pins.get(&table("t"), MINUTE, None, after).is_none());
    }

    #[test]
    fn the_tables_of_a_database_that_is_dropped_have_no_state() {
        let pins = TablePins::default();
        let start = Instant::now();
        let elsewhere = PinnedTable {
            database: vec!["e".to_string()].try_into().unwrap(),
            ..table("t")
        };
        let under = PinnedTable {
            database: vec!["d".to_string(), "x".to_string()].try_into().unwrap(),
            ..table("t")
        };
        for table in [table("t"), table("u"), elsewhere.clone(), under.clone()] {
            pins.pin(table, MINUTE, None, state("v1"), start, start);
        }
        let dropped = start + Duration::from_secs(1);
        let database = vec!["D".to_string()].try_into().unwrap();
        pins.forget_database("c", &database, dropped);
        let after = start + Duration::from_secs(2);
        assert!(pins.get(&table("t"), MINUTE, None, after).is_none());
        assert!(pins.get(&table("u"), MINUTE, None, after).is_none());
        assert!(pins.get(&under, MINUTE, None, after).is_none());
        assert!(pins.get(&elsewhere, MINUTE, None, after).is_some());
        // A state asked for before the database was dropped is that of a table that is gone,
        // whether or not a state was held of the table.
        pins.pin(table("v"), MINUTE, None, state("old"), start, after);
        assert!(pins.get(&table("v"), MINUTE, None, after).is_none());
        pins.pin(table("v"), MINUTE, None, state("new"), after, after);
        assert!(pins.get(&table("v"), MINUTE, None, after).is_some());
    }

    #[test]
    fn the_states_that_ran_out_are_dropped() {
        let pins = TablePins::default();
        let start = Instant::now();
        // Sessions that each allow a staleness of their own leave a state each.
        for seconds in 1..=100 {
            let staleness = Duration::from_secs(seconds);
            assert_eq!(read(&pins, staleness, None, "v1", start), "v1");
            assert_eq!(read_of(&pins, "u", staleness, None, "v1", start), "v1");
        }
        assert_eq!(states(&pins), 200);
        // The next state held of a table replaces those of it that ran out.
        let later = start + Duration::from_secs(50);
        assert_eq!(read(&pins, 10 * MINUTE, None, "v2", later), "v2");
        assert_eq!(states(&pins), 50 + 1 + 100);
        // Those of the other tables are dropped once in a while, whichever table is read.
        let after = start + SWEEP_EVERY + 2 * MINUTE;
        assert_eq!(read_of(&pins, "w", MINUTE, None, "v1", after), "v1");
        assert_eq!(states(&pins), 2);
        assert!(pins.get(&table("t"), 10 * MINUTE, None, after).is_some());
        assert_eq!(pins.held.lock().unwrap().tables.len(), 2);
    }

    #[test]
    fn a_change_is_of_no_account_once_every_state_was_asked_for_after_it() {
        let all_since = |pins: &TablePins, changed, now| {
            let held = pins.held.lock().unwrap();
            held.all_since(&table("t"), changed, now)
        };
        let pins = TablePins::default();
        let start = Instant::now();
        let hour = 60 * MINUTE;
        assert_eq!(read_of(&pins, "T", hour, None, "v1", start), "v1");
        let changed = start + Duration::from_secs(10);
        // A state held from before the change lacks it, under any spelling and staleness.
        assert!(!all_since(&pins, changed, changed + ASKED_WITHIN));
        assert!(!all_since(&pins, changed, start + 59 * MINUTE));
        assert!(all_since(&pins, changed, start + hour));
        // A state asked for before the change may still arrive.
        let pins = TablePins::default();
        assert!(!all_since(&pins, changed, changed + MINUTE));
        assert!(all_since(&pins, changed, changed + ASKED_WITHIN));
        // A state asked for since has the change.
        let later = changed + ASKED_WITHIN;
        assert_eq!(read(&pins, hour, None, "v2", later), "v2");
        assert!(all_since(&pins, changed, later));
    }

    #[test]
    fn a_table_is_known_not_to_be_held_for_a_while_and_until_it_is_replaced() {
        let pins = TablePins::default();
        let start = Instant::now();
        assert!(!pins.is_not_held(&table("t"), start));
        pins.not_held(&table("t"), start, start);
        // Under every spelling of its name, and no other table.
        let last = start + NOT_HELD_FOR - Duration::from_secs(1);
        assert!(pins.is_not_held(&table("T"), last));
        assert!(!pins.is_not_held(&table("u"), last));
        assert!(!pins.is_not_held(&table("t"), start + NOT_HELD_FOR));
        // The table that replaces it is another table, of which an answer from before tells
        // nothing.
        pins.not_held(&table("t"), last, last);
        let replaced = last + Duration::from_secs(1);
        pins.forget(&table("T"), replaced);
        assert!(!pins.is_not_held(&table("t"), replaced));
        pins.not_held(&table("t"), last, replaced);
        assert!(!pins.is_not_held(&table("t"), replaced));
        // Nor does one of a table of a database that was dropped.
        pins.not_held(&table("u"), replaced, replaced);
        let database = vec!["d".to_string()].try_into().unwrap();
        let dropped = replaced + Duration::from_secs(1);
        pins.forget_database("c", &database, dropped);
        assert!(!pins.is_not_held(&table("u"), dropped));
        pins.not_held(&table("u"), replaced, dropped);
        assert!(!pins.is_not_held(&table("u"), dropped));
        // What is no longer of use is dropped once in a while.
        let later = dropped + Duration::from_secs(1);
        pins.not_held(&table("v"), later, later);
        let after = later + NOT_HELD_FOR + SWEEP_EVERY;
        pins.not_held(&table("w"), after, after);
        assert_eq!(pins.held.lock().unwrap().not_held.len(), 1);
    }

    #[test]
    fn a_session_keeps_the_changes_that_tell_the_states_it_reads_and_no_others() {
        let pins = TablePins::default();
        let mut changes = TableChanges::default();
        let start = Instant::now();
        let hour = 60 * MINUTE;
        // Another session has a state of `t` held for an hour, and the session changes `t` and
        // a hundred tables that it never reads.
        assert_eq!(read(&pins, hour, None, "v1", start), "v1");
        let changed = start + Duration::from_secs(1);
        changes.note(&table("T"), changed, &pins);
        for staged in 0..100 {
            changes.note(&table(&format!("staged{staged}")), changed, &pins);
        }
        assert_eq!(changes.changed.len(), 101);
        assert_eq!(changes.of(&table("t")), Some(changed));
        // A state asked for before those changes may arrive for a while: all are kept.
        let later = changed + MINUTE;
        changes.note(&table("u"), later, &pins);
        assert_eq!(changes.changed.len(), 102);
        // Then the one that tells the session not to read the state held of `t` is.
        let after = later + ASKED_WITHIN;
        changes.note(&table("v"), after, &pins);
        assert_eq!(changes.changed.len(), 2);
        assert_eq!(changes.of(&table("t")), Some(changed));
        assert_eq!(changes.of(&table("v")), Some(after));
        // And that one until the state has run out.
        changes.note(&table("v"), start + hour, &pins);
        assert_eq!(changes.changed.len(), 1);
        // The changes to the tables of a database go with the database.
        let database = vec!["D".to_string()].try_into().unwrap();
        changes.forget_database("C", &database);
        assert!(changes.changed.is_empty());
    }
}
