//! PostgreSQL's system catalogs, as clients read them on connecting and to list what a database
//! holds: `pg_catalog` and `information_schema` views of Lakeserve's catalog, with the functions
//! their queries call.
//!
//! Catalog queries are PostgreSQL SQL, which Lakeserve's Spark parser does not read: they run in
//! the endpoint's own evaluator ([`crate::query`]). A query is bound against the schemas of the
//! catalog tables alone, so describing it reads nothing of the catalog. Running it reads only
//! what its scans select: the evaluator asks for the rows of a relation with the values its
//! predicates and joins select (`oid`, `relname`, `attrelid`, ...), and what the catalog has not
//! yet been asked for is noted as a need, loaded, and the query evaluated again with it.
//!
//! The session's database is the schema `public`, as clients and ORMs expect; the other
//! databases of its catalog are schemas of their own names. The session's temporary views are
//! listed in `public` with OIDs of their own, and the search path finds them first.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, RecordBatch, RecordBatchOptions, StringBuilder, TimestampMicrosecondBuilder,
    UInt32Builder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{
    CatalogTableConstraint, TableColumnStatus, TableKind, TableStatus,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use sqlparser::ast::Query;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error::{PgError, code};
use crate::lexer::{Kind, significant};
use crate::origins;
use crate::query::{
    self, Bound, Cell, Filter, Reference, RelationRef, Row, Source, Ty, element_of, ty,
};
use crate::session::SERVER_VERSION;
use crate::types::{PG_TYPE_KEY, Value, numeric_typmod_parts, oid, pg_type_of, type_sql_name};

/// The OID of the namespace `pg_catalog`.
const PG_CATALOG_OID: u32 = 11;
/// The OID of the namespace `information_schema`, as PostgreSQL 16 has it.
const INFORMATION_SCHEMA_OID: u32 = 13_276;
/// The OID of the session's user.
const USER_OID: u32 = 10;
/// The first OID of the objects of Lakeserve's catalog, as PostgreSQL's first normal OID.
const FIRST_OID: u32 = 16_384;
/// The OIDs of the catalogs that `pg_description` names objects by.
const PG_CLASS_OID: u32 = 1259;
const PG_NAMESPACE_OID: u32 = 2615;
const PG_CONSTRAINT_OID: u32 = 2606;
/// The access method of indexes, `btree`.
const BTREE_OID: u32 = 403;

/// The schema that stands for the session's database.
pub(crate) const PUBLIC: &str = "public";

/// The most tables a query may read the columns of.
const MAX_DETAILS: usize = 10_000;
/// The most times a query is evaluated as it finds what it needs of the catalog.
const MAX_PASSES: usize = 8;
/// How many requests to the catalog a query makes at once.
const CONCURRENCY: usize = 16;
/// The longest a query's `pg_sleep` calls sleep: a year.
const MAX_SLEEP_MICROS: u64 = 365 * 24 * 3600 * 1_000_000;

/// What an OID of the connection names.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ObjectKey {
    Database {
        catalog: String,
        database: Vec<String>,
    },
    Namespace {
        catalog: String,
        database: Vec<String>,
    },
    Relation {
        catalog: String,
        database: Vec<String>,
        name: String,
    },
    TempRelation {
        name: String,
    },
    Constraint {
        relation: u32,
        name: String,
    },
    Index {
        relation: u32,
        name: String,
    },
    Default {
        relation: u32,
        column: i32,
    },
}

/// The OIDs the server gives the objects of its catalogs, which every connection shares, so that
/// a client can look up an object by the OID an earlier query gave it, on any connection, for as
/// long as the server runs. An object is known by its catalog, schema, name and kind, so that a
/// temporary view has an OID of its own beside a table of its name.
///
/// An object's OID is a hash of what it is known by into the OIDs of user objects, so that it
/// stays the same after the server restarts; an object whose hash another object already has
/// takes the next OID free, which only the order the server meets them in decides.
#[derive(Default)]
pub(crate) struct Oids {
    by_key: HashMap<ObjectKey, u32>,
    by_oid: HashMap<u32, ObjectKey>,
}

/// The OIDs of user objects that [`Oids`] hashes into: those from [`FIRST_OID`] that clients
/// reading an OID as a signed 32-bit integer read as positive.
const OID_RANGE: u32 = i32::MAX as u32 - FIRST_OID + 1;

impl ObjectKey {
    /// A hash of the key that is the same in every build, FNV-1a of its parts.
    fn stable_hash(&self) -> u64 {
        struct Fnv(u64);
        impl Fnv {
            fn bytes(&mut self, bytes: &[u8]) {
                for b in bytes {
                    self.0 ^= u64::from(*b);
                    self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
                }
            }
            fn text(&mut self, text: &str) {
                self.bytes(&(text.len() as u64).to_le_bytes());
                self.bytes(text.as_bytes());
            }
            fn path(&mut self, path: &[String]) {
                self.bytes(&(path.len() as u64).to_le_bytes());
                for part in path {
                    self.text(part);
                }
            }
        }
        let mut h = Fnv(0xcbf2_9ce4_8422_2325);
        match self {
            ObjectKey::Database { catalog, database } => {
                h.bytes(b"d");
                h.text(catalog);
                h.path(database);
            }
            ObjectKey::Namespace { catalog, database } => {
                h.bytes(b"n");
                h.text(catalog);
                h.path(database);
            }
            ObjectKey::Relation {
                catalog,
                database,
                name,
            } => {
                h.bytes(b"r");
                h.text(catalog);
                h.path(database);
                h.text(name);
            }
            ObjectKey::TempRelation { name } => {
                h.bytes(b"t");
                h.text(name);
            }
            ObjectKey::Constraint { relation, name } => {
                h.bytes(b"c");
                h.bytes(&relation.to_le_bytes());
                h.text(name);
            }
            ObjectKey::Index { relation, name } => {
                h.bytes(b"i");
                h.bytes(&relation.to_le_bytes());
                h.text(name);
            }
            ObjectKey::Default { relation, column } => {
                h.bytes(b"a");
                h.bytes(&relation.to_le_bytes());
                h.bytes(&column.to_le_bytes());
            }
        }
        h.0
    }
}

impl Oids {
    /// The OIDs that every connection of a server shares.
    pub(crate) fn shared() -> Arc<Mutex<Oids>> {
        Arc::new(Mutex::new(Oids::default()))
    }

    fn of(&mut self, key: ObjectKey) -> u32 {
        if let Some(oid) = self.by_key.get(&key) {
            return *oid;
        }
        let mut offset = (key.stable_hash() % u64::from(OID_RANGE)) as u32;
        while self.by_oid.contains_key(&(FIRST_OID + offset)) {
            offset = (offset + 1) % OID_RANGE;
        }
        let oid = FIRST_OID + offset;
        self.by_oid.insert(oid, key.clone());
        self.by_key.insert(key, oid);
        oid
    }

    fn key(&self, oid: u32) -> Option<&ObjectKey> {
        self.by_oid.get(&oid)
    }
}

/// What a connection tells catalog queries about itself.
pub(crate) struct CatalogSession {
    pub database: String,
    pub user: String,
    pub pid: i32,
    pub settings: Vec<(&'static str, String, &'static str)>,
    pub application_name: String,
    pub started: i64,
    /// Cancels the statement of another connection of the server by its process ID, or ends
    /// the connection if asked to: whether there is such a connection.
    pub signal: Option<Signal>,
}

/// What `pg_cancel_backend` and `pg_terminate_backend` ask of the server's connections.
pub(crate) type Signal = Arc<dyn Fn(i32, bool) -> Result<bool, PgError> + Send + Sync>;

/// What stops a catalog query: a cancel request, and its timeout.
#[derive(Clone)]
pub(crate) struct Interrupt {
    pub token: CancellationToken,
    pub deadline: Option<Instant>,
}

impl Interrupt {
    fn check(&self) -> Result<(), PgError> {
        if self.token.is_cancelled() {
            return Err(PgError::canceled());
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(PgError::timed_out());
        }
        Ok(())
    }

    /// Runs `work`, unless the query is canceled or out of time first.
    async fn run<T>(&self, work: impl Future<Output = Result<T, PgError>>) -> Result<T, PgError> {
        let timeout = async {
            match self.deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.token.cancelled() => Err(PgError::canceled()),
            () = timeout => Err(PgError::timed_out()),
            result = work => result,
        }
    }
}

/// A schema of Lakeserve's catalog: a database of the session's catalog.
#[derive(Clone, Debug)]
struct Namespace {
    oid: u32,
    name: String,
    catalog: String,
    database: Vec<String>,
    database_oid: u32,
    database_name: String,
    comment: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RelKind {
    Table,
    View,
    TempView,
}

/// A primary key or unique constraint, and the index that PostgreSQL would back it with.
#[derive(Clone, Debug)]
struct Key {
    oid: u32,
    index: u32,
    name: String,
    index_name: String,
    primary: bool,
    columns: Vec<i64>,
}

/// A table or view of Lakeserve's catalog.
#[derive(Clone, Debug)]
struct Relation {
    oid: u32,
    namespace: u32,
    name: String,
    kind: RelKind,
    catalog: String,
    database: Vec<String>,
    columns: Vec<TableColumnStatus>,
    comment: Option<String>,
    definition: Option<String>,
    keys: Vec<Key>,
    /// Whether the relation was read from the catalog in full, not from a listing.
    detailed: bool,
}

impl Relation {
    fn default_oid(&self, oids: &mut Oids, column: i32) -> u32 {
        oids.of(ObjectKey::Default {
            relation: self.oid,
            column,
        })
    }
}

/// What a query has read of the catalog, over its evaluations.
#[derive(Default)]
struct CatalogData {
    namespaces: Option<Vec<Namespace>>,
    relations: HashMap<u32, Relation>,
    /// The OIDs of `relations` by their schemas and names, as names are looked up row by row.
    named: HashMap<(u32, String), Vec<u32>>,
    listed: HashSet<u32>,
    looked_up: HashSet<(u32, String)>,
    resolved: HashSet<u32>,
    details: usize,
    /// How many of the query's `pg_sleep` calls have slept.
    slept: usize,
    /// What the query's `pg_cancel_backend` and `pg_terminate_backend` calls found.
    signals: HashMap<(i32, bool), bool>,
}

impl CatalogData {
    fn insert(&mut self, relation: Relation) {
        self.remove(relation.oid);
        self.named
            .entry((relation.namespace, relation.name.clone()))
            .or_default()
            .push(relation.oid);
        self.relations.insert(relation.oid, relation);
    }

    fn remove(&mut self, oid: u32) {
        if let Some(old) = self.relations.remove(&oid) {
            let key = (old.namespace, old.name);
            if let Some(oids) = self.named.get_mut(&key) {
                oids.retain(|o| *o != oid);
                if oids.is_empty() {
                    self.named.remove(&key);
                }
            }
        }
    }

    /// The relations named `name` in the schema `namespace`.
    fn named(&self, namespace: u32, name: &str) -> impl Iterator<Item = &Relation> {
        self.named
            .get(&(namespace, name.to_string()))
            .into_iter()
            .flatten()
            .filter_map(|oid| self.relations.get(oid))
    }
}

/// What an evaluation of a query needed of the catalog that it had not read.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Need {
    Namespaces,
    List(u32),
    Lookup(u32, String),
    Detail(u32),
    Resolve(u32),
    /// The `pg_sleep` call of this number in the evaluation, for this many microseconds.
    Sleep(usize, u64),
    /// A `pg_cancel_backend` of this process ID, or a `pg_terminate_backend` if set.
    Signal(i32, bool),
}

/// A row of `pg_type`.
pub(crate) struct PgType {
    pub oid: u32,
    pub name: &'static str,
    pub len: i16,
    pub byval: bool,
    pub typtype: char,
    pub category: char,
    pub preferred: bool,
    pub delimiter: char,
    pub elem: u32,
    pub array: u32,
    pub input: u32,
    pub output: u32,
    pub receive: u32,
    pub send: u32,
    pub modin: u32,
    pub modout: u32,
    pub align: char,
    pub storage: char,
    pub collation: u32,
}

macro_rules! pg_type {
    ($oid:expr, $name:expr, $len:expr, $byval:expr, $typtype:expr, $category:expr, $preferred:expr, $delimiter:expr, $elem:expr, $array:expr, $input:expr, $output:expr, $receive:expr, $send:expr, $modin:expr, $modout:expr, $align:expr, $storage:expr, $collation:expr) => {
        PgType {
            oid: $oid,
            name: $name,
            len: $len,
            byval: $byval,
            typtype: $typtype,
            category: $category,
            preferred: $preferred,
            delimiter: $delimiter,
            elem: $elem,
            array: $array,
            input: $input,
            output: $output,
            receive: $receive,
            send: $send,
            modin: $modin,
            modout: $modout,
            align: $align,
            storage: $storage,
            collation: $collation,
        }
    };
}

/// A row of `pg_proc`: OID, name, result type, argument types and volatility.
type PgProc = (u32, &'static str, u32, &'static [u32], char);

/// The `pg_type` row of the type `oid`.
pub(crate) fn pg_type(oid: u32) -> Option<&'static PgType> {
    PG_TYPES.iter().find(|t| t.oid == oid)
}

/// The `pg_type` row of the type named `name`.
pub(crate) fn pg_type_named(name: &str) -> Option<&'static PgType> {
    PG_TYPES.iter().find(|t| t.name == name)
}

fn pg_proc(oid: u32) -> Option<&'static PgProc> {
    PG_PROCS.iter().find(|p| p.0 == oid)
}

/// The relations of `pg_catalog` and `information_schema` that the endpoint has, with their
/// OIDs as PostgreSQL 16 has them, and whether each is a view.
static SYSTEM_RELATIONS: &[(u32, &str, &str, bool)] = &[
    (826, "pg_catalog", "pg_default_acl", false),
    (1213, "pg_catalog", "pg_tablespace", false),
    (1214, "pg_catalog", "pg_shdepend", false),
    (1247, "pg_catalog", "pg_type", false),
    (1249, "pg_catalog", "pg_attribute", false),
    (1255, "pg_catalog", "pg_proc", false),
    (1259, "pg_catalog", "pg_class", false),
    (1260, "pg_catalog", "pg_authid", false),
    (1261, "pg_catalog", "pg_auth_members", false),
    (1262, "pg_catalog", "pg_database", false),
    (1417, "pg_catalog", "pg_foreign_server", false),
    (2224, "pg_catalog", "pg_sequence", false),
    (2328, "pg_catalog", "pg_foreign_data_wrapper", false),
    (2396, "pg_catalog", "pg_shdescription", false),
    (2600, "pg_catalog", "pg_aggregate", false),
    (2601, "pg_catalog", "pg_am", false),
    (2604, "pg_catalog", "pg_attrdef", false),
    (2605, "pg_catalog", "pg_cast", false),
    (2606, "pg_catalog", "pg_constraint", false),
    (2607, "pg_catalog", "pg_conversion", false),
    (2608, "pg_catalog", "pg_depend", false),
    (2609, "pg_catalog", "pg_description", false),
    (2610, "pg_catalog", "pg_index", false),
    (2611, "pg_catalog", "pg_inherits", false),
    (2612, "pg_catalog", "pg_language", false),
    (2615, "pg_catalog", "pg_namespace", false),
    (2616, "pg_catalog", "pg_opclass", false),
    (2617, "pg_catalog", "pg_operator", false),
    (2618, "pg_catalog", "pg_rewrite", false),
    (2620, "pg_catalog", "pg_trigger", false),
    (2753, "pg_catalog", "pg_opfamily", false),
    (2964, "pg_catalog", "pg_db_role_setting", false),
    (3079, "pg_catalog", "pg_extension", false),
    (3118, "pg_catalog", "pg_foreign_table", false),
    (3256, "pg_catalog", "pg_policy", false),
    (3350, "pg_catalog", "pg_partitioned_table", false),
    (3381, "pg_catalog", "pg_statistic_ext", false),
    (3456, "pg_catalog", "pg_collation", false),
    (3466, "pg_catalog", "pg_event_trigger", false),
    (3501, "pg_catalog", "pg_enum", false),
    (3541, "pg_catalog", "pg_range", false),
    (3592, "pg_catalog", "pg_shseclabel", false),
    (3596, "pg_catalog", "pg_seclabel", false),
    (3600, "pg_catalog", "pg_ts_dict", false),
    (3601, "pg_catalog", "pg_ts_parser", false),
    (3602, "pg_catalog", "pg_ts_config", false),
    (3764, "pg_catalog", "pg_ts_template", false),
    (6100, "pg_catalog", "pg_subscription", false),
    (6104, "pg_catalog", "pg_publication", false),
    (6106, "pg_catalog", "pg_publication_rel", false),
    (6237, "pg_catalog", "pg_publication_namespace", false),
    (12000, "pg_catalog", "pg_roles", true),
    (12014, "pg_catalog", "pg_user", true),
    (12018, "pg_catalog", "pg_policies", true),
    (12028, "pg_catalog", "pg_views", true),
    (12033, "pg_catalog", "pg_tables", true),
    (12038, "pg_catalog", "pg_matviews", true),
    (12043, "pg_catalog", "pg_indexes", true),
    (12048, "pg_catalog", "pg_sequences", true),
    (12053, "pg_catalog", "pg_stats", true),
    (12068, "pg_catalog", "pg_publication_tables", true),
    (12073, "pg_catalog", "pg_locks", true),
    (12081, "pg_catalog", "pg_available_extensions", true),
    (12085, "pg_catalog", "pg_available_extension_versions", true),
    (12090, "pg_catalog", "pg_prepared_xacts", true),
    (12099, "pg_catalog", "pg_seclabels", true),
    (12104, "pg_catalog", "pg_settings", true),
    (12126, "pg_catalog", "pg_timezone_names", true),
    (12142, "pg_catalog", "pg_stat_all_tables", true),
    (12161, "pg_catalog", "pg_stat_user_tables", true),
    (12170, "pg_catalog", "pg_statio_all_tables", true),
    (12179, "pg_catalog", "pg_statio_user_tables", true),
    (12183, "pg_catalog", "pg_stat_all_indexes", true),
    (12192, "pg_catalog", "pg_stat_user_indexes", true),
    (12196, "pg_catalog", "pg_statio_all_indexes", true),
    (12205, "pg_catalog", "pg_statio_user_indexes", true),
    (12222, "pg_catalog", "pg_stat_activity", true),
    (12227, "pg_catalog", "pg_stat_replication", true),
    (12253, "pg_catalog", "pg_stat_gssapi", true),
    (12257, "pg_catalog", "pg_replication_slots", true),
    (12266, "pg_catalog", "pg_stat_database", true),
    (13329, "information_schema", "check_constraints", true),
    (13364, "information_schema", "columns", true),
    (13369, "information_schema", "constraint_column_usage", true),
    (13394, "information_schema", "enabled_roles", true),
    (13398, "information_schema", "key_column_usage", true),
    (13408, "information_schema", "referential_constraints", true),
    (13446, "information_schema", "routines", true),
    (13451, "information_schema", "schemata", true),
    (13455, "information_schema", "sequences", true),
    (13480, "information_schema", "table_constraints", true),
    (13494, "information_schema", "tables", true),
    (13509, "information_schema", "triggers", true),
    (13552, "information_schema", "views", true),
    (13562, "information_schema", "element_types", true),
];

fn system_relation(oid: u32) -> Option<&'static (u32, &'static str, &'static str, bool)> {
    SYSTEM_RELATIONS.iter().find(|r| r.0 == oid)
}

fn system_relation_named(
    schema: &str,
    name: &str,
) -> Option<&'static (u32, &'static str, &'static str, bool)> {
    SYSTEM_RELATIONS
        .iter()
        .find(|r| r.1 == schema && r.2 == name)
}

/// The columns of a catalog table written as `name type, ...`.
fn columns(spec: &'static str) -> Vec<(String, Ty)> {
    spec.split(',')
        .map(|column| {
            let column = column.trim();
            let (name, t) = column.split_once(' ').unwrap_or((column, "text"));
            (name.to_string(), type_named(t.trim()))
        })
        .collect()
}

fn type_named(name: &str) -> Ty {
    if let Some(element) = name.strip_suffix("[]") {
        return pg_type_named(element)
            .map(|t| t.array)
            .filter(|a| *a != 0)
            .unwrap_or(ty::TEXT_ARRAY);
    }
    pg_type_named(name).map_or(ty::TEXT, |t| t.oid)
}

/// `pg_type` rows of the built-in types, as PostgreSQL 16 has them:
/// (oid, name, len, byval, type, category, preferred, delimiter, element, array, input, output,
/// receive, send, modin, modout, align, storage, collation).
static PG_TYPES: &[PgType] = &[
    pg_type!(
        16, "bool", 1, true, 'b', 'B', true, ',', 0, 1000, 1242, 1243, 2436, 2437, 0, 0, 'c', 'p',
        0
    ),
    pg_type!(
        17, "bytea", -1, false, 'b', 'U', false, ',', 0, 1001, 1244, 31, 2412, 2413, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        18, "char", 1, true, 'b', 'Z', false, ',', 0, 1002, 1245, 33, 2434, 2435, 0, 0, 'c', 'p', 0
    ),
    pg_type!(
        19, "name", 64, false, 'b', 'S', false, ',', 18, 1003, 34, 35, 2422, 2423, 0, 0, 'c', 'p',
        950
    ),
    pg_type!(
        20, "int8", 8, true, 'b', 'N', false, ',', 0, 1016, 460, 461, 2408, 2409, 0, 0, 'd', 'p', 0
    ),
    pg_type!(
        21, "int2", 2, true, 'b', 'N', false, ',', 0, 1005, 38, 39, 2404, 2405, 0, 0, 's', 'p', 0
    ),
    pg_type!(
        22,
        "int2vector",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        21,
        1006,
        40,
        41,
        2410,
        2411,
        0,
        0,
        'i',
        'p',
        0
    ),
    pg_type!(
        23, "int4", 4, true, 'b', 'N', false, ',', 0, 1007, 42, 43, 2406, 2407, 0, 0, 'i', 'p', 0
    ),
    pg_type!(
        24, "regproc", 4, true, 'b', 'N', false, ',', 0, 1008, 44, 45, 2444, 2445, 0, 0, 'i', 'p',
        0
    ),
    pg_type!(
        25, "text", -1, false, 'b', 'S', true, ',', 0, 1009, 46, 47, 2414, 2415, 0, 0, 'i', 'x',
        100
    ),
    pg_type!(
        26, "oid", 4, true, 'b', 'N', true, ',', 0, 1028, 1798, 1799, 2418, 2419, 0, 0, 'i', 'p', 0
    ),
    pg_type!(
        28, "xid", 4, true, 'b', 'U', false, ',', 0, 1011, 50, 51, 2440, 2441, 0, 0, 'i', 'p', 0
    ),
    pg_type!(
        30,
        "oidvector",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        26,
        1013,
        54,
        55,
        2420,
        2421,
        0,
        0,
        'i',
        'p',
        0
    ),
    pg_type!(
        114, "json", -1, false, 'b', 'U', false, ',', 0, 199, 321, 322, 323, 324, 0, 0, 'i', 'x', 0
    ),
    pg_type!(
        142, "xml", -1, false, 'b', 'U', false, ',', 0, 143, 2893, 2894, 2898, 2899, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        143, "_xml", -1, false, 'b', 'A', false, ',', 142, 0, 750, 751, 2400, 2401, 0, 0, 'i', 'x',
        0
    ),
    pg_type!(
        194,
        "pg_node_tree",
        -1,
        false,
        'b',
        'Z',
        false,
        ',',
        0,
        0,
        195,
        196,
        197,
        198,
        0,
        0,
        'i',
        'x',
        100
    ),
    pg_type!(
        199, "_json", -1, false, 'b', 'A', false, ',', 114, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        600, "point", 16, false, 'b', 'G', false, ',', 701, 1017, 117, 118, 2428, 2429, 0, 0, 'd',
        'p', 0
    ),
    pg_type!(
        650, "cidr", -1, false, 'b', 'I', false, ',', 0, 651, 1267, 1427, 2498, 2499, 0, 0, 'i',
        'm', 0
    ),
    pg_type!(
        651, "_cidr", -1, false, 'b', 'A', false, ',', 650, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        700, "float4", 4, true, 'b', 'N', false, ',', 0, 1021, 200, 201, 2424, 2425, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        701, "float8", 8, true, 'b', 'N', true, ',', 0, 1022, 214, 215, 2426, 2427, 0, 0, 'd', 'p',
        0
    ),
    pg_type!(
        705, "unknown", -2, false, 'p', 'X', false, ',', 0, 0, 109, 110, 2416, 2417, 0, 0, 'c',
        'p', 0
    ),
    pg_type!(
        790, "money", 8, true, 'b', 'N', false, ',', 0, 791, 886, 887, 2492, 2493, 0, 0, 'd', 'p',
        0
    ),
    pg_type!(
        791, "_money", -1, false, 'b', 'A', false, ',', 790, 0, 750, 751, 2400, 2401, 0, 0, 'd',
        'x', 0
    ),
    pg_type!(
        829, "macaddr", 6, false, 'b', 'U', false, ',', 0, 1040, 436, 437, 2494, 2495, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        869, "inet", -1, false, 'b', 'I', true, ',', 0, 1041, 910, 911, 2496, 2497, 0, 0, 'i', 'm',
        0
    ),
    pg_type!(
        1000, "_bool", -1, false, 'b', 'A', false, ',', 16, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1001, "_bytea", -1, false, 'b', 'A', false, ',', 17, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1002, "_char", -1, false, 'b', 'A', false, ',', 18, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1003, "_name", -1, false, 'b', 'A', false, ',', 19, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 950
    ),
    pg_type!(
        1005, "_int2", -1, false, 'b', 'A', false, ',', 21, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1006,
        "_int2vector",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        22,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        1007, "_int4", -1, false, 'b', 'A', false, ',', 23, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1008, "_regproc", -1, false, 'b', 'A', false, ',', 24, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        2210,
        "_regclass",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        2205,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        2211, "_regtype", -1, false, 'b', 'A', false, ',', 2206, 0, 750, 751, 2400, 2401, 0, 0,
        'i', 'x', 0
    ),
    pg_type!(
        1009, "_text", -1, false, 'b', 'A', false, ',', 25, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 100
    ),
    pg_type!(
        1010, "_tid", -1, false, 'b', 'A', false, ',', 27, 0, 750, 751, 2400, 2401, 0, 0, 'i', 'x',
        0
    ),
    pg_type!(
        1012, "_cid", -1, false, 'b', 'A', false, ',', 29, 0, 750, 751, 2400, 2401, 0, 0, 'i', 'x',
        0
    ),
    pg_type!(
        1013,
        "_oidvector",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        30,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        1014, "_bpchar", -1, false, 'b', 'A', false, ',', 1042, 0, 750, 751, 2400, 2401, 2913,
        2914, 'i', 'x', 100
    ),
    pg_type!(
        1015, "_varchar", -1, false, 'b', 'A', false, ',', 1043, 0, 750, 751, 2400, 2401, 2915,
        2916, 'i', 'x', 100
    ),
    pg_type!(
        1016, "_int8", -1, false, 'b', 'A', false, ',', 20, 0, 750, 751, 2400, 2401, 0, 0, 'd',
        'x', 0
    ),
    pg_type!(
        1017, "_point", -1, false, 'b', 'A', false, ',', 600, 0, 750, 751, 2400, 2401, 0, 0, 'd',
        'x', 0
    ),
    pg_type!(
        1021, "_float4", -1, false, 'b', 'A', false, ',', 700, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1022, "_float8", -1, false, 'b', 'A', false, ',', 701, 0, 750, 751, 2400, 2401, 0, 0, 'd',
        'x', 0
    ),
    pg_type!(
        1028, "_oid", -1, false, 'b', 'A', false, ',', 26, 0, 750, 751, 2400, 2401, 0, 0, 'i', 'x',
        0
    ),
    pg_type!(
        1033, "aclitem", 16, false, 'b', 'U', false, ',', 0, 1034, 1031, 1032, 0, 0, 0, 0, 'd',
        'p', 0
    ),
    pg_type!(
        1034, "_aclitem", -1, false, 'b', 'A', false, ',', 1033, 0, 750, 751, 2400, 2401, 0, 0,
        'd', 'x', 0
    ),
    pg_type!(
        1040, "_macaddr", -1, false, 'b', 'A', false, ',', 829, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1041, "_inet", -1, false, 'b', 'A', false, ',', 869, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1042, "bpchar", -1, false, 'b', 'S', false, ',', 0, 1014, 1044, 1045, 2430, 2431, 2913,
        2914, 'i', 'x', 100
    ),
    pg_type!(
        1043, "varchar", -1, false, 'b', 'S', false, ',', 0, 1015, 1046, 1047, 2432, 2433, 2915,
        2916, 'i', 'x', 100
    ),
    pg_type!(
        1082, "date", 4, true, 'b', 'D', false, ',', 0, 1182, 1084, 1085, 2468, 2469, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        1083, "time", 8, true, 'b', 'D', false, ',', 0, 1183, 1143, 1144, 2470, 2471, 2909, 2910,
        'd', 'p', 0
    ),
    pg_type!(
        1114,
        "timestamp",
        8,
        true,
        'b',
        'D',
        false,
        ',',
        0,
        1115,
        1312,
        1313,
        2474,
        2475,
        2905,
        2906,
        'd',
        'p',
        0
    ),
    pg_type!(
        1115,
        "_timestamp",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        1114,
        0,
        750,
        751,
        2400,
        2401,
        2905,
        2906,
        'd',
        'x',
        0
    ),
    pg_type!(
        1182, "_date", -1, false, 'b', 'A', false, ',', 1082, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        1183, "_time", -1, false, 'b', 'A', false, ',', 1083, 0, 750, 751, 2400, 2401, 2909, 2910,
        'd', 'x', 0
    ),
    pg_type!(
        1184,
        "timestamptz",
        8,
        true,
        'b',
        'D',
        true,
        ',',
        0,
        1185,
        1150,
        1151,
        2476,
        2477,
        2907,
        2908,
        'd',
        'p',
        0
    ),
    pg_type!(
        1185,
        "_timestamptz",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        1184,
        0,
        750,
        751,
        2400,
        2401,
        2907,
        2908,
        'd',
        'x',
        0
    ),
    pg_type!(
        1186, "interval", 16, false, 'b', 'T', true, ',', 0, 1187, 1160, 1161, 2478, 2479, 2903,
        2904, 'd', 'p', 0
    ),
    pg_type!(
        1187,
        "_interval",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        1186,
        0,
        750,
        751,
        2400,
        2401,
        2903,
        2904,
        'd',
        'x',
        0
    ),
    pg_type!(
        1231, "_numeric", -1, false, 'b', 'A', false, ',', 1700, 0, 750, 751, 2400, 2401, 2917,
        2918, 'i', 'x', 0
    ),
    pg_type!(
        1263, "_cstring", -1, false, 'b', 'A', false, ',', 2275, 0, 750, 751, 2400, 2401, 0, 0,
        'i', 'x', 0
    ),
    pg_type!(
        1266, "timetz", 12, false, 'b', 'D', false, ',', 0, 1270, 1350, 1351, 2472, 2473, 2911,
        2912, 'd', 'p', 0
    ),
    pg_type!(
        1270, "_timetz", -1, false, 'b', 'A', false, ',', 1266, 0, 750, 751, 2400, 2401, 2911,
        2912, 'd', 'x', 0
    ),
    pg_type!(
        1560, "bit", -1, false, 'b', 'V', false, ',', 0, 1561, 1564, 1565, 2456, 2457, 2919, 2920,
        'i', 'x', 0
    ),
    pg_type!(
        1561, "_bit", -1, false, 'b', 'A', false, ',', 1560, 0, 750, 751, 2400, 2401, 2919, 2920,
        'i', 'x', 0
    ),
    pg_type!(
        1562, "varbit", -1, false, 'b', 'V', true, ',', 0, 1563, 1579, 1580, 2458, 2459, 2902,
        2921, 'i', 'x', 0
    ),
    pg_type!(
        1563, "_varbit", -1, false, 'b', 'A', false, ',', 1562, 0, 750, 751, 2400, 2401, 2902,
        2921, 'i', 'x', 0
    ),
    pg_type!(
        1700, "numeric", -1, false, 'b', 'N', false, ',', 0, 1231, 1701, 1702, 2460, 2461, 2917,
        2918, 'i', 'm', 0
    ),
    pg_type!(
        2201,
        "_refcursor",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        1790,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        2202,
        "regprocedure",
        4,
        true,
        'b',
        'N',
        false,
        ',',
        0,
        2207,
        2212,
        2213,
        2446,
        2447,
        0,
        0,
        'i',
        'p',
        0
    ),
    pg_type!(
        2203, "regoper", 4, true, 'b', 'N', false, ',', 0, 2208, 2214, 2215, 2448, 2449, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        2205, "regclass", 4, true, 'b', 'N', false, ',', 0, 2210, 2218, 2219, 2452, 2453, 0, 0,
        'i', 'p', 0
    ),
    pg_type!(
        2206, "regtype", 4, true, 'b', 'N', false, ',', 0, 2211, 2220, 2221, 2454, 2455, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        2207,
        "_regprocedure",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        2202,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        2208, "_regoper", -1, false, 'b', 'A', false, ',', 2203, 0, 750, 751, 2400, 2401, 0, 0,
        'i', 'x', 0
    ),
    pg_type!(
        2249, "record", -1, false, 'p', 'P', false, ',', 0, 2287, 2290, 2291, 2402, 2403, 0, 0,
        'd', 'x', 0
    ),
    pg_type!(
        2275, "cstring", -2, false, 'p', 'P', false, ',', 0, 1263, 2292, 2293, 2500, 2501, 0, 0,
        'c', 'p', 0
    ),
    pg_type!(
        2276, "any", 4, true, 'p', 'P', false, ',', 0, 0, 2294, 2295, 0, 0, 0, 0, 'i', 'p', 0
    ),
    pg_type!(
        2277, "anyarray", -1, false, 'p', 'P', false, ',', 0, 0, 2296, 2297, 2502, 2503, 0, 0, 'd',
        'x', 0
    ),
    pg_type!(
        2278, "void", 4, true, 'p', 'P', false, ',', 0, 0, 2298, 2299, 3120, 3121, 0, 0, 'i', 'p',
        0
    ),
    pg_type!(
        2279, "trigger", 4, true, 'p', 'P', false, ',', 0, 0, 2300, 2301, 0, 0, 0, 0, 'i', 'p', 0
    ),
    pg_type!(
        2281, "internal", 8, true, 'p', 'P', false, ',', 0, 0, 2304, 2305, 0, 0, 0, 0, 'd', 'p', 0
    ),
    pg_type!(
        2283,
        "anyelement",
        4,
        true,
        'p',
        'P',
        false,
        ',',
        0,
        0,
        2312,
        2313,
        0,
        0,
        0,
        0,
        'i',
        'p',
        0
    ),
    pg_type!(
        2950, "uuid", 16, false, 'b', 'U', false, ',', 0, 2951, 2952, 2953, 2961, 2962, 0, 0, 'c',
        'p', 0
    ),
    pg_type!(
        2951, "_uuid", -1, false, 'b', 'A', false, ',', 2950, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        3614, "tsvector", -1, false, 'b', 'U', false, ',', 0, 3643, 3610, 3611, 3639, 3638, 0, 0,
        'i', 'x', 0
    ),
    pg_type!(
        3615, "tsquery", -1, false, 'b', 'U', false, ',', 0, 3645, 3612, 3613, 3641, 3640, 0, 0,
        'i', 'p', 0
    ),
    pg_type!(
        3643,
        "_tsvector",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        3614,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        3645, "_tsquery", -1, false, 'b', 'A', false, ',', 3615, 0, 750, 751, 2400, 2401, 0, 0,
        'i', 'x', 0
    ),
    pg_type!(
        3802, "jsonb", -1, false, 'b', 'U', false, ',', 0, 3807, 3806, 3804, 3805, 3803, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        3807, "_jsonb", -1, false, 'b', 'A', false, ',', 3802, 0, 750, 751, 2400, 2401, 0, 0, 'i',
        'x', 0
    ),
    pg_type!(
        4089,
        "regnamespace",
        4,
        true,
        'b',
        'N',
        false,
        ',',
        0,
        4090,
        4084,
        4085,
        4087,
        4088,
        0,
        0,
        'i',
        'p',
        0
    ),
    pg_type!(
        4090,
        "_regnamespace",
        -1,
        false,
        'b',
        'A',
        false,
        ',',
        4089,
        0,
        750,
        751,
        2400,
        2401,
        0,
        0,
        'i',
        'x',
        0
    ),
    pg_type!(
        4096, "regrole", 4, true, 'b', 'N', false, ',', 0, 4097, 4098, 4092, 4094, 4095, 0, 0, 'i',
        'p', 0
    ),
    pg_type!(
        4097, "_regrole", -1, false, 'b', 'A', false, ',', 4096, 0, 750, 751, 2400, 2401, 0, 0,
        'i', 'x', 0
    ),
];

/// `pg_proc` rows of the input and output functions of the built-in types, as PostgreSQL 16
/// has them: (oid, name, result type, argument types, volatility).
static PG_PROCS: &[PgProc] = &[
    (31, "byteaout", 2275, &[17], 'i'),
    (33, "charout", 2275, &[18], 'i'),
    (34, "namein", 19, &[2275], 'i'),
    (35, "nameout", 2275, &[19], 'i'),
    (38, "int2in", 21, &[2275], 'i'),
    (39, "int2out", 2275, &[21], 'i'),
    (40, "int2vectorin", 22, &[2275], 'i'),
    (41, "int2vectorout", 2275, &[22], 'i'),
    (42, "int4in", 23, &[2275], 'i'),
    (43, "int4out", 2275, &[23], 'i'),
    (44, "regprocin", 24, &[2275], 's'),
    (45, "regprocout", 2275, &[24], 's'),
    (46, "textin", 25, &[2275], 'i'),
    (47, "textout", 2275, &[25], 'i'),
    (50, "xidin", 28, &[2275], 'i'),
    (51, "xidout", 2275, &[28], 'i'),
    (54, "oidvectorin", 30, &[2275], 'i'),
    (55, "oidvectorout", 2275, &[30], 'i'),
    (109, "unknownin", 705, &[2275], 'i'),
    (110, "unknownout", 2275, &[705], 'i'),
    (117, "point_in", 600, &[2275], 'i'),
    (118, "point_out", 2275, &[600], 'i'),
    (195, "pg_node_tree_in", 194, &[2275], 'i'),
    (196, "pg_node_tree_out", 2275, &[194], 'i'),
    (197, "pg_node_tree_recv", 194, &[2281], 's'),
    (198, "pg_node_tree_send", 17, &[194], 's'),
    (200, "float4in", 700, &[2275], 'i'),
    (201, "float4out", 2275, &[700], 'i'),
    (214, "float8in", 701, &[2275], 'i'),
    (215, "float8out", 2275, &[701], 'i'),
    (321, "json_in", 114, &[2275], 'i'),
    (322, "json_out", 2275, &[114], 'i'),
    (323, "json_recv", 114, &[2281], 'i'),
    (324, "json_send", 17, &[114], 'i'),
    (436, "macaddr_in", 829, &[2275], 'i'),
    (437, "macaddr_out", 2275, &[829], 'i'),
    (460, "int8in", 20, &[2275], 'i'),
    (461, "int8out", 2275, &[20], 'i'),
    (750, "array_in", 2277, &[2275, 26, 23], 's'),
    (751, "array_out", 2275, &[2277], 's'),
    (886, "cash_in", 790, &[2275], 's'),
    (887, "cash_out", 2275, &[790], 's'),
    (910, "inet_in", 869, &[2275], 'i'),
    (911, "inet_out", 2275, &[869], 'i'),
    (1031, "aclitemin", 1033, &[2275], 's'),
    (1032, "aclitemout", 2275, &[1033], 's'),
    (1044, "bpcharin", 1042, &[2275, 26, 23], 'i'),
    (1045, "bpcharout", 2275, &[1042], 'i'),
    (1046, "varcharin", 1043, &[2275, 26, 23], 'i'),
    (1047, "varcharout", 2275, &[1043], 'i'),
    (1084, "date_in", 1082, &[2275], 's'),
    (1085, "date_out", 2275, &[1082], 's'),
    (1143, "time_in", 1083, &[2275, 26, 23], 's'),
    (1144, "time_out", 2275, &[1083], 'i'),
    (1150, "timestamptz_in", 1184, &[2275, 26, 23], 's'),
    (1151, "timestamptz_out", 2275, &[1184], 's'),
    (1160, "interval_in", 1186, &[2275, 26, 23], 's'),
    (1161, "interval_out", 2275, &[1186], 's'),
    (1242, "boolin", 16, &[2275], 'i'),
    (1243, "boolout", 2275, &[16], 'i'),
    (1244, "byteain", 17, &[2275], 'i'),
    (1245, "charin", 18, &[2275], 'i'),
    (1267, "cidr_in", 650, &[2275], 'i'),
    (1312, "timestamp_in", 1114, &[2275, 26, 23], 's'),
    (1313, "timestamp_out", 2275, &[1114], 's'),
    (1350, "timetz_in", 1266, &[2275, 26, 23], 's'),
    (1351, "timetz_out", 2275, &[1266], 'i'),
    (1427, "cidr_out", 2275, &[650], 'i'),
    (1564, "bit_in", 1560, &[2275, 26, 23], 'i'),
    (1565, "bit_out", 2275, &[1560], 'i'),
    (1579, "varbit_in", 1562, &[2275, 26, 23], 'i'),
    (1580, "varbit_out", 2275, &[1562], 'i'),
    (1701, "numeric_in", 1700, &[2275, 26, 23], 'i'),
    (1702, "numeric_out", 2275, &[1700], 'i'),
    (1798, "oidin", 26, &[2275], 'i'),
    (1799, "oidout", 2275, &[26], 'i'),
    (2212, "regprocedurein", 2202, &[2275], 's'),
    (2213, "regprocedureout", 2275, &[2202], 's'),
    (2214, "regoperin", 2203, &[2275], 's'),
    (2215, "regoperout", 2275, &[2203], 's'),
    (2218, "regclassin", 2205, &[2275], 's'),
    (2219, "regclassout", 2275, &[2205], 's'),
    (2220, "regtypein", 2206, &[2275], 's'),
    (2221, "regtypeout", 2275, &[2206], 's'),
    (2290, "record_in", 2249, &[2275, 26, 23], 's'),
    (2291, "record_out", 2275, &[2249], 's'),
    (2292, "cstring_in", 2275, &[2275], 'i'),
    (2293, "cstring_out", 2275, &[2275], 'i'),
    (2294, "any_in", 2276, &[2275], 'i'),
    (2295, "any_out", 2275, &[2276], 'i'),
    (2296, "anyarray_in", 2277, &[2275], 'i'),
    (2297, "anyarray_out", 2275, &[2277], 's'),
    (2298, "void_in", 2278, &[2275], 'i'),
    (2299, "void_out", 2275, &[2278], 'i'),
    (2300, "trigger_in", 2279, &[2275], 'i'),
    (2301, "trigger_out", 2275, &[2279], 'i'),
    (2304, "internal_in", 2281, &[2275], 'i'),
    (2305, "internal_out", 2275, &[2281], 'i'),
    (2312, "anyelement_in", 2283, &[2275], 'i'),
    (2313, "anyelement_out", 2275, &[2283], 'i'),
    (2400, "array_recv", 2277, &[2281, 26, 23], 's'),
    (2401, "array_send", 17, &[2277], 's'),
    (2402, "record_recv", 2249, &[2281, 26, 23], 's'),
    (2403, "record_send", 17, &[2249], 's'),
    (2404, "int2recv", 21, &[2281], 'i'),
    (2405, "int2send", 17, &[21], 'i'),
    (2406, "int4recv", 23, &[2281], 'i'),
    (2407, "int4send", 17, &[23], 'i'),
    (2408, "int8recv", 20, &[2281], 'i'),
    (2409, "int8send", 17, &[20], 'i'),
    (2410, "int2vectorrecv", 22, &[2281], 'i'),
    (2411, "int2vectorsend", 17, &[22], 'i'),
    (2412, "bytearecv", 17, &[2281], 'i'),
    (2413, "byteasend", 17, &[17], 'i'),
    (2414, "textrecv", 25, &[2281], 's'),
    (2415, "textsend", 17, &[25], 's'),
    (2416, "unknownrecv", 705, &[2281], 'i'),
    (2417, "unknownsend", 17, &[705], 'i'),
    (2418, "oidrecv", 26, &[2281], 'i'),
    (2419, "oidsend", 17, &[26], 'i'),
    (2420, "oidvectorrecv", 30, &[2281], 'i'),
    (2421, "oidvectorsend", 17, &[30], 'i'),
    (2422, "namerecv", 19, &[2281], 's'),
    (2423, "namesend", 17, &[19], 's'),
    (2424, "float4recv", 700, &[2281], 'i'),
    (2425, "float4send", 17, &[700], 'i'),
    (2426, "float8recv", 701, &[2281], 'i'),
    (2427, "float8send", 17, &[701], 'i'),
    (2428, "point_recv", 600, &[2281], 'i'),
    (2429, "point_send", 17, &[600], 'i'),
    (2430, "bpcharrecv", 1042, &[2281, 26, 23], 's'),
    (2431, "bpcharsend", 17, &[1042], 's'),
    (2432, "varcharrecv", 1043, &[2281, 26, 23], 's'),
    (2433, "varcharsend", 17, &[1043], 's'),
    (2434, "charrecv", 18, &[2281], 'i'),
    (2435, "charsend", 17, &[18], 'i'),
    (2436, "boolrecv", 16, &[2281], 'i'),
    (2437, "boolsend", 17, &[16], 'i'),
    (2440, "xidrecv", 28, &[2281], 'i'),
    (2441, "xidsend", 17, &[28], 'i'),
    (2444, "regprocrecv", 24, &[2281], 'i'),
    (2445, "regprocsend", 17, &[24], 'i'),
    (2446, "regprocedurerecv", 2202, &[2281], 'i'),
    (2447, "regproceduresend", 17, &[2202], 'i'),
    (2448, "regoperrecv", 2203, &[2281], 'i'),
    (2449, "regopersend", 17, &[2203], 'i'),
    (2452, "regclassrecv", 2205, &[2281], 'i'),
    (2453, "regclasssend", 17, &[2205], 'i'),
    (2454, "regtyperecv", 2206, &[2281], 'i'),
    (2455, "regtypesend", 17, &[2206], 'i'),
    (2456, "bit_recv", 1560, &[2281, 26, 23], 'i'),
    (2457, "bit_send", 17, &[1560], 'i'),
    (2458, "varbit_recv", 1562, &[2281, 26, 23], 'i'),
    (2459, "varbit_send", 17, &[1562], 'i'),
    (2460, "numeric_recv", 1700, &[2281, 26, 23], 'i'),
    (2461, "numeric_send", 17, &[1700], 'i'),
    (2468, "date_recv", 1082, &[2281], 'i'),
    (2469, "date_send", 17, &[1082], 'i'),
    (2470, "time_recv", 1083, &[2281, 26, 23], 'i'),
    (2471, "time_send", 17, &[1083], 'i'),
    (2472, "timetz_recv", 1266, &[2281, 26, 23], 'i'),
    (2473, "timetz_send", 17, &[1266], 'i'),
    (2474, "timestamp_recv", 1114, &[2281, 26, 23], 'i'),
    (2475, "timestamp_send", 17, &[1114], 'i'),
    (2476, "timestamptz_recv", 1184, &[2281, 26, 23], 'i'),
    (2477, "timestamptz_send", 17, &[1184], 'i'),
    (2478, "interval_recv", 1186, &[2281, 26, 23], 'i'),
    (2479, "interval_send", 17, &[1186], 'i'),
    (2492, "cash_recv", 790, &[2281], 'i'),
    (2493, "cash_send", 17, &[790], 'i'),
    (2494, "macaddr_recv", 829, &[2281], 'i'),
    (2495, "macaddr_send", 17, &[829], 'i'),
    (2496, "inet_recv", 869, &[2281], 'i'),
    (2497, "inet_send", 17, &[869], 'i'),
    (2498, "cidr_recv", 650, &[2281], 'i'),
    (2499, "cidr_send", 17, &[650], 'i'),
    (2500, "cstring_recv", 2275, &[2281], 's'),
    (2501, "cstring_send", 17, &[2275], 's'),
    (2502, "anyarray_recv", 2277, &[2281], 's'),
    (2503, "anyarray_send", 17, &[2277], 's'),
    (2893, "xml_in", 142, &[2275], 's'),
    (2894, "xml_out", 2275, &[142], 'i'),
    (2898, "xml_recv", 142, &[2281], 's'),
    (2899, "xml_send", 17, &[142], 's'),
    (2902, "varbittypmodin", 23, &[1263], 'i'),
    (2903, "intervaltypmodin", 23, &[1263], 'i'),
    (2904, "intervaltypmodout", 2275, &[23], 'i'),
    (2905, "timestamptypmodin", 23, &[1263], 'i'),
    (2906, "timestamptypmodout", 2275, &[23], 'i'),
    (2907, "timestamptztypmodin", 23, &[1263], 'i'),
    (2908, "timestamptztypmodout", 2275, &[23], 'i'),
    (2909, "timetypmodin", 23, &[1263], 'i'),
    (2910, "timetypmodout", 2275, &[23], 'i'),
    (2911, "timetztypmodin", 23, &[1263], 'i'),
    (2912, "timetztypmodout", 2275, &[23], 'i'),
    (2913, "bpchartypmodin", 23, &[1263], 'i'),
    (2914, "bpchartypmodout", 2275, &[23], 'i'),
    (2915, "varchartypmodin", 23, &[1263], 'i'),
    (2916, "varchartypmodout", 2275, &[23], 'i'),
    (2917, "numerictypmodin", 23, &[1263], 'i'),
    (2918, "numerictypmodout", 2275, &[23], 'i'),
    (2919, "bittypmodin", 23, &[1263], 'i'),
    (2920, "bittypmodout", 2275, &[23], 'i'),
    (2921, "varbittypmodout", 2275, &[23], 'i'),
    (2952, "uuid_in", 2950, &[2275], 'i'),
    (2953, "uuid_out", 2275, &[2950], 'i'),
    (2961, "uuid_recv", 2950, &[2281], 'i'),
    (2962, "uuid_send", 17, &[2950], 'i'),
    (3120, "void_recv", 2278, &[2281], 'i'),
    (3121, "void_send", 17, &[2278], 'i'),
    (3610, "tsvectorin", 3614, &[2275], 'i'),
    (3611, "tsvectorout", 2275, &[3614], 'i'),
    (3612, "tsqueryin", 3615, &[2275], 'i'),
    (3613, "tsqueryout", 2275, &[3615], 'i'),
    (3638, "tsvectorsend", 17, &[3614], 'i'),
    (3639, "tsvectorrecv", 3614, &[2281], 'i'),
    (3640, "tsquerysend", 17, &[3615], 'i'),
    (3641, "tsqueryrecv", 3615, &[2281], 'i'),
    (3803, "jsonb_send", 17, &[3802], 'i'),
    (3804, "jsonb_out", 2275, &[3802], 'i'),
    (3805, "jsonb_recv", 3802, &[2281], 'i'),
    (3806, "jsonb_in", 3802, &[2275], 'i'),
    (4084, "regnamespacein", 4089, &[2275], 's'),
    (4085, "regnamespaceout", 2275, &[4089], 's'),
    (4087, "regnamespacerecv", 4089, &[2281], 'i'),
    (4088, "regnamespacesend", 17, &[4089], 'i'),
    (4092, "regroleout", 2275, &[4096], 's'),
    (4094, "regrolerecv", 4096, &[2281], 'i'),
    (4095, "regrolesend", 17, &[4096], 'i'),
    (4098, "regrolein", 4096, &[2275], 's'),
];
/// PostgreSQL 16's keywords, as `pg_get_keywords` lists them: each word, its category and
/// whether it may be a bare column label.
const KEYWORDS: &str = "\
abort U1\n\
absent U1\n\
absolute U1\n\
access U1\n\
action U1\n\
add U1\n\
admin U1\n\
after U1\n\
aggregate U1\n\
all R1\n\
also U1\n\
alter U1\n\
always U1\n\
analyse R1\n\
analyze R1\n\
and R1\n\
any R1\n\
array R0\n\
as R0\n\
asc R1\n\
asensitive U1\n\
assertion U1\n\
assignment U1\n\
asymmetric R1\n\
at U1\n\
atomic U1\n\
attach U1\n\
attribute U1\n\
authorization T1\n\
backward U1\n\
before U1\n\
begin U1\n\
between C1\n\
bigint C1\n\
binary T1\n\
bit C1\n\
boolean C1\n\
both R1\n\
breadth U1\n\
by U1\n\
cache U1\n\
call U1\n\
called U1\n\
cascade U1\n\
cascaded U1\n\
case R1\n\
cast R1\n\
catalog U1\n\
chain U1\n\
char C0\n\
character C0\n\
characteristics U1\n\
check R1\n\
checkpoint U1\n\
class U1\n\
close U1\n\
cluster U1\n\
coalesce C1\n\
collate R1\n\
collation T1\n\
column R1\n\
columns U1\n\
comment U1\n\
comments U1\n\
commit U1\n\
committed U1\n\
compression U1\n\
concurrently T1\n\
configuration U1\n\
conflict U1\n\
connection U1\n\
constraint R1\n\
constraints U1\n\
content U1\n\
continue U1\n\
conversion U1\n\
copy U1\n\
cost U1\n\
create R0\n\
cross T1\n\
csv U1\n\
cube U1\n\
current U1\n\
current_catalog R1\n\
current_date R1\n\
current_role R1\n\
current_schema T1\n\
current_time R1\n\
current_timestamp R1\n\
current_user R1\n\
cursor U1\n\
cycle U1\n\
data U1\n\
database U1\n\
day U0\n\
deallocate U1\n\
dec C1\n\
decimal C1\n\
declare U1\n\
default R1\n\
defaults U1\n\
deferrable R1\n\
deferred U1\n\
definer U1\n\
delete U1\n\
delimiter U1\n\
delimiters U1\n\
depends U1\n\
depth U1\n\
desc R1\n\
detach U1\n\
dictionary U1\n\
disable U1\n\
discard U1\n\
distinct R1\n\
do R1\n\
document U1\n\
domain U1\n\
double U1\n\
drop U1\n\
each U1\n\
else R1\n\
enable U1\n\
encoding U1\n\
encrypted U1\n\
end R1\n\
enum U1\n\
escape U1\n\
event U1\n\
except R0\n\
exclude U1\n\
excluding U1\n\
exclusive U1\n\
execute U1\n\
exists C1\n\
explain U1\n\
expression U1\n\
extension U1\n\
external U1\n\
extract C1\n\
false R1\n\
family U1\n\
fetch R0\n\
filter U0\n\
finalize U1\n\
first U1\n\
float C1\n\
following U1\n\
for R0\n\
force U1\n\
foreign R1\n\
format U1\n\
forward U1\n\
freeze T1\n\
from R0\n\
full T1\n\
function U1\n\
functions U1\n\
generated U1\n\
global U1\n\
grant R0\n\
granted U1\n\
greatest C1\n\
group R0\n\
grouping C1\n\
groups U1\n\
handler U1\n\
having R0\n\
header U1\n\
hold U1\n\
hour U0\n\
identity U1\n\
if U1\n\
ilike T1\n\
immediate U1\n\
immutable U1\n\
implicit U1\n\
import U1\n\
in R1\n\
include U1\n\
including U1\n\
increment U1\n\
indent U1\n\
index U1\n\
indexes U1\n\
inherit U1\n\
inherits U1\n\
initially R1\n\
inline U1\n\
inner T1\n\
inout C1\n\
input U1\n\
insensitive U1\n\
insert U1\n\
instead U1\n\
int C1\n\
integer C1\n\
intersect R0\n\
interval C1\n\
into R0\n\
invoker U1\n\
is T1\n\
isnull T0\n\
isolation U1\n\
join T1\n\
json U1\n\
json_array C1\n\
json_arrayagg C1\n\
json_object C1\n\
json_objectagg C1\n\
key U1\n\
keys U1\n\
label U1\n\
language U1\n\
large U1\n\
last U1\n\
lateral R1\n\
leading R1\n\
leakproof U1\n\
least C1\n\
left T1\n\
level U1\n\
like T1\n\
limit R0\n\
listen U1\n\
load U1\n\
local U1\n\
localtime R1\n\
localtimestamp R1\n\
location U1\n\
lock U1\n\
locked U1\n\
logged U1\n\
mapping U1\n\
match U1\n\
matched U1\n\
materialized U1\n\
maxvalue U1\n\
merge U1\n\
method U1\n\
minute U0\n\
minvalue U1\n\
mode U1\n\
month U0\n\
move U1\n\
name U1\n\
names U1\n\
national C1\n\
natural T1\n\
nchar C1\n\
new U1\n\
next U1\n\
nfc U1\n\
nfd U1\n\
nfkc U1\n\
nfkd U1\n\
no U1\n\
none C1\n\
normalize C1\n\
normalized U1\n\
not R1\n\
nothing U1\n\
notify U1\n\
notnull T0\n\
nowait U1\n\
null R1\n\
nullif C1\n\
nulls U1\n\
numeric C1\n\
object U1\n\
of U1\n\
off U1\n\
offset R0\n\
oids U1\n\
old U1\n\
on R0\n\
only R1\n\
operator U1\n\
option U1\n\
options U1\n\
or R1\n\
order R0\n\
ordinality U1\n\
others U1\n\
out C1\n\
outer T1\n\
over U0\n\
overlaps T0\n\
overlay C1\n\
overriding U1\n\
owned U1\n\
owner U1\n\
parallel U1\n\
parameter U1\n\
parser U1\n\
partial U1\n\
partition U1\n\
passing U1\n\
password U1\n\
placing R1\n\
plans U1\n\
policy U1\n\
position C1\n\
preceding U1\n\
precision C0\n\
prepare U1\n\
prepared U1\n\
preserve U1\n\
primary R1\n\
prior U1\n\
privileges U1\n\
procedural U1\n\
procedure U1\n\
procedures U1\n\
program U1\n\
publication U1\n\
quote U1\n\
range U1\n\
read U1\n\
real C1\n\
reassign U1\n\
recheck U1\n\
recursive U1\n\
ref U1\n\
references R1\n\
referencing U1\n\
refresh U1\n\
reindex U1\n\
relative U1\n\
release U1\n\
rename U1\n\
repeatable U1\n\
replace U1\n\
replica U1\n\
reset U1\n\
restart U1\n\
restrict U1\n\
return U1\n\
returning R0\n\
returns U1\n\
revoke U1\n\
right T1\n\
role U1\n\
rollback U1\n\
rollup U1\n\
routine U1\n\
routines U1\n\
row C1\n\
rows U1\n\
rule U1\n\
savepoint U1\n\
scalar U1\n\
schema U1\n\
schemas U1\n\
scroll U1\n\
search U1\n\
second U0\n\
security U1\n\
select R1\n\
sequence U1\n\
sequences U1\n\
serializable U1\n\
server U1\n\
session U1\n\
session_user R1\n\
set U1\n\
setof C1\n\
sets U1\n\
share U1\n\
show U1\n\
similar T1\n\
simple U1\n\
skip U1\n\
smallint C1\n\
snapshot U1\n\
some R1\n\
sql U1\n\
stable U1\n\
standalone U1\n\
start U1\n\
statement U1\n\
statistics U1\n\
stdin U1\n\
stdout U1\n\
storage U1\n\
stored U1\n\
strict U1\n\
strip U1\n\
subscription U1\n\
substring C1\n\
support U1\n\
symmetric R1\n\
sysid U1\n\
system U1\n\
system_user R1\n\
table R1\n\
tables U1\n\
tablesample T1\n\
tablespace U1\n\
temp U1\n\
template U1\n\
temporary U1\n\
text U1\n\
then R1\n\
ties U1\n\
time C1\n\
timestamp C1\n\
to R0\n\
trailing R1\n\
transaction U1\n\
transform U1\n\
treat C1\n\
trigger U1\n\
trim C1\n\
true R1\n\
truncate U1\n\
trusted U1\n\
type U1\n\
types U1\n\
uescape U1\n\
unbounded U1\n\
uncommitted U1\n\
unencrypted U1\n\
union R0\n\
unique R1\n\
unknown U1\n\
unlisten U1\n\
unlogged U1\n\
until U1\n\
update U1\n\
user R1\n\
using R1\n\
vacuum U1\n\
valid U1\n\
validate U1\n\
validator U1\n\
value U1\n\
values C1\n\
varchar C1\n\
variadic R1\n\
varying U0\n\
verbose T1\n\
version U1\n\
view U1\n\
views U1\n\
volatile U1\n\
when R1\n\
where R0\n\
whitespace U1\n\
window R0\n\
with R0\n\
within U0\n\
without U0\n\
work U1\n\
wrapper U1\n\
write U1\n\
xml U1\n\
xmlattributes C1\n\
xmlconcat C1\n\
xmlelement C1\n\
xmlexists C1\n\
xmlforest C1\n\
xmlnamespaces C1\n\
xmlparse C1\n\
xmlpi C1\n\
xmlroot C1\n\
xmlserialize C1\n\
xmltable C1\n\
year U0\n\
yes U1\n\
zone U1";

/// The settings that PostgreSQL presets and a session cannot change, beside those of the
/// session: `pg_settings` and `current_setting` tell them, as drivers read them.
const PRESETS: &[(&str, &str, &str)] = &[
    ("block_size", "8192", "Shows the size of a disk block."),
    (
        "max_function_args",
        "100",
        "Shows the maximum number of function arguments.",
    ),
];

/// The schemas of the catalog tables, by schema and name.
fn table_spec(schema: &str, name: &str) -> Option<&'static str> {
    Some(match (schema, name) {
        ("pg_catalog", "pg_namespace") => "oid oid, nspname name, nspowner oid, nspacl text[]",
        ("pg_catalog", "pg_class") => {
            "oid oid, relname name, relnamespace oid, reltype oid, reloftype oid, relowner oid, relam oid, relfilenode oid, reltablespace oid, relpages int4, reltuples float4, relallvisible int4, reltoastrelid oid, relhasindex bool, relisshared bool, relpersistence char, relkind char, relnatts int2, relchecks int2, relhasrules bool, relhastriggers bool, relhassubclass bool, relrowsecurity bool, relforcerowsecurity bool, relispopulated bool, relreplident char, relispartition bool, relrewrite oid, relfrozenxid xid, relminmxid xid, relacl text[], reloptions text[], relpartbound pg_node_tree"
        }
        ("pg_catalog", "pg_attribute") => {
            "attrelid oid, attname name, atttypid oid, attstattarget int2, attlen int2, attnum int2, attndims int2, attcacheoff int4, atttypmod int4, attbyval bool, attalign char, attstorage char, attcompression char, attnotnull bool, atthasdef bool, atthasmissing bool, attidentity char, attgenerated char, attisdropped bool, attislocal bool, attinhcount int2, attcollation oid, attacl text[], attoptions text[], attfdwoptions text[], attmissingval text"
        }
        ("pg_catalog", "pg_type") => {
            "oid oid, typname name, typnamespace oid, typowner oid, typlen int2, typbyval bool, typtype char, typcategory char, typispreferred bool, typisdefined bool, typdelim char, typrelid oid, typsubscript oid, typelem oid, typarray oid, typinput regproc, typoutput regproc, typreceive regproc, typsend regproc, typmodin regproc, typmodout regproc, typanalyze regproc, typalign char, typstorage char, typnotnull bool, typbasetype oid, typtypmod int4, typndims int4, typcollation oid, typdefaultbin pg_node_tree, typdefault text, typacl text[]"
        }
        ("pg_catalog", "pg_database") => {
            "oid oid, datname name, datdba oid, encoding int4, datlocprovider char, datistemplate bool, datallowconn bool, datconnlimit int4, datfrozenxid xid, datminmxid xid, dattablespace oid, datcollate text, datctype text, daticulocale text, daticurules text, datcollversion text, datacl text[]"
        }
        ("pg_catalog", "pg_index") => {
            "indexrelid oid, indrelid oid, indnatts int2, indnkeyatts int2, indisunique bool, indnullsnotdistinct bool, indisprimary bool, indisexclusion bool, indimmediate bool, indisclustered bool, indisvalid bool, indcheckxmin bool, indisready bool, indislive bool, indisreplident bool, indkey int2vector, indcollation oidvector, indclass oidvector, indoption int2vector, indexprs pg_node_tree, indpred pg_node_tree"
        }
        ("pg_catalog", "pg_constraint") => {
            "oid oid, conname name, connamespace oid, contype char, condeferrable bool, condeferred bool, convalidated bool, conrelid oid, contypid oid, conindid oid, conparentid oid, confrelid oid, confupdtype char, confdeltype char, confmatchtype char, conislocal bool, coninhcount int2, connoinherit bool, conkey int2[], confkey int2[], conpfeqop oid[], conppeqop oid[], conffeqop oid[], confdelsetcols int2[], conexclop oid[], conbin pg_node_tree"
        }
        ("pg_catalog", "pg_settings") => {
            "name text, setting text, unit text, category text, short_desc text, extra_desc text, context text, vartype text, source text, min_val text, max_val text, enumvals text[], boot_val text, reset_val text, sourcefile text, sourceline int4, pending_restart bool"
        }
        ("pg_catalog", "pg_proc") => {
            "oid oid, proname name, pronamespace oid, proowner oid, prolang oid, procost float4, prorows float4, provariadic oid, prosupport regproc, prokind char, prosecdef bool, proleakproof bool, proisstrict bool, proretset bool, provolatile char, proparallel char, pronargs int2, pronargdefaults int2, prorettype oid, proargtypes oidvector, proallargtypes oid[], proargmodes char[], proargnames text[], proargdefaults pg_node_tree, protrftypes oid[], prosrc text, probin text, prosqlbody pg_node_tree, proconfig text[], proacl text[]"
        }
        ("pg_catalog", "pg_tables") => {
            "schemaname name, tablename name, tableowner name, tablespace name, hasindexes bool, hasrules bool, hastriggers bool, rowsecurity bool"
        }
        ("pg_catalog", "pg_views") => {
            "schemaname name, viewname name, viewowner name, definition text"
        }
        ("pg_catalog", "pg_matviews") => {
            "schemaname name, matviewname name, matviewowner name, tablespace name, hasindexes bool, ispopulated bool, definition text"
        }
        ("pg_catalog", "pg_indexes") => {
            "schemaname name, tablename name, indexname name, tablespace name, indexdef text"
        }
        ("pg_catalog", "pg_am") => "oid oid, amname name, amhandler oid, amtype char",
        ("pg_catalog", "pg_attrdef") => "oid oid, adrelid oid, adnum int2, adbin pg_node_tree",
        ("pg_catalog", "pg_description") => {
            "objoid oid, classoid oid, objsubid int4, description text"
        }
        ("pg_catalog", "pg_shdescription") => "objoid oid, classoid oid, description text",
        ("pg_catalog", "pg_inherits") => {
            "inhrelid oid, inhparent oid, inhseqno int4, inhdetachpending bool"
        }
        ("pg_catalog", "pg_trigger") => {
            "oid oid, tgrelid oid, tgparentid oid, tgname name, tgfoid oid, tgtype int2, tgenabled char, tgisinternal bool, tgconstrrelid oid, tgconstrindid oid, tgconstraint oid, tgdeferrable bool, tginitdeferred bool, tgnargs int2, tgattr int2vector, tgargs text, tgqual pg_node_tree, tgoldtable name, tgnewtable name"
        }
        ("pg_catalog", "pg_policy") => {
            "oid oid, polname name, polrelid oid, polcmd char, polpermissive bool, polroles oid[], polqual pg_node_tree, polwithcheck pg_node_tree"
        }
        ("pg_catalog", "pg_policies") => {
            "schemaname name, tablename name, policyname name, permissive text, roles name[], cmd text, qual text, with_check text"
        }
        ("pg_catalog", "pg_statistic_ext") => {
            "oid oid, stxrelid oid, stxname name, stxnamespace oid, stxowner oid, stxstattarget int4, stxkeys int2vector, stxkind char[], stxexprs pg_node_tree"
        }
        ("pg_catalog", "pg_publication") => {
            "oid oid, pubname name, pubowner oid, puballtables bool, pubinsert bool, pubupdate bool, pubdelete bool, pubtruncate bool, pubviaroot bool"
        }
        ("pg_catalog", "pg_publication_rel") => {
            "oid oid, prpubid oid, prrelid oid, prqual pg_node_tree, prattrs int2[]"
        }
        ("pg_catalog", "pg_publication_namespace") => "oid oid, pnpubid oid, pnnspid oid",
        ("pg_catalog", "pg_publication_tables") => {
            "pubname name, schemaname name, tablename name, attnames name[], rowfilter text"
        }
        ("pg_catalog", "pg_subscription") => {
            "oid oid, subdbid oid, subskiplsn text, subname name, subowner oid, subenabled bool, subbinary bool, substream char, subtwophasestate char, subdisableonerr bool, subpasswordrequired bool, subrunasowner bool, subconninfo text, subslotname name, subsynccommit text, subpublications text[], suborigin text"
        }
        ("pg_catalog", "pg_aggregate") => {
            "aggfnoid regproc, aggkind char, aggnumdirectargs int2, aggtransfn regproc, aggfinalfn regproc, aggcombinefn regproc, aggserialfn regproc, aggdeserialfn regproc, aggmtransfn regproc, aggminvtransfn regproc, aggmfinalfn regproc, aggfinalextra bool, aggmfinalextra bool, aggfinalmodify char, aggmfinalmodify char, aggsortop oid, aggtranstype oid, aggtransspace int4, aggmtranstype oid, aggmtransspace int4, agginitval text, aggminitval text"
        }
        ("pg_catalog", "pg_conversion") => {
            "oid oid, conname name, connamespace oid, conowner oid, conforencoding int4, contoencoding int4, conproc regproc, condefault bool"
        }
        ("pg_catalog", "pg_default_acl") => {
            "oid oid, defaclrole oid, defaclnamespace oid, defaclobjtype char, defaclacl text[]"
        }
        ("pg_catalog", "pg_foreign_data_wrapper") => {
            "oid oid, fdwname name, fdwowner oid, fdwhandler oid, fdwvalidator oid, fdwacl text[], fdwoptions text[]"
        }
        ("pg_catalog", "pg_ts_config") => {
            "oid oid, cfgname name, cfgnamespace oid, cfgowner oid, cfgparser oid"
        }
        ("pg_catalog", "pg_ts_dict") => {
            "oid oid, dictname name, dictnamespace oid, dictowner oid, dicttemplate oid, dictinitoption text"
        }
        ("pg_catalog", "pg_ts_parser") => {
            "oid oid, prsname name, prsnamespace oid, prsstart regproc, prstoken regproc, prsend regproc, prsheadline regproc, prslextype regproc"
        }
        ("pg_catalog", "pg_ts_template") => {
            "oid oid, tmplname name, tmplnamespace oid, tmplinit regproc, tmpllexize regproc"
        }
        ("pg_catalog", "pg_statio_all_tables") => {
            "relid oid, schemaname name, relname name, heap_blks_read int8, heap_blks_hit int8, idx_blks_read int8, idx_blks_hit int8, toast_blks_read int8, toast_blks_hit int8, tidx_blks_read int8, tidx_blks_hit int8"
        }
        ("pg_catalog", "pg_stat_all_indexes") | ("pg_catalog", "pg_stat_user_indexes") => {
            "relid oid, indexrelid oid, schemaname name, relname name, indexrelname name, idx_scan int8, last_idx_scan timestamptz, idx_tup_read int8, idx_tup_fetch int8"
        }
        ("pg_catalog", "pg_stat_gssapi") => {
            "pid int4, gss_authenticated bool, principal text, encrypted bool, credentials_delegated bool"
        }
        ("pg_catalog", "pg_stat_replication") => {
            "pid int4, usesysid oid, usename name, application_name text, client_addr text, client_hostname text, client_port int4, backend_start timestamptz, backend_xmin xid, state text, sent_lsn text, write_lsn text, flush_lsn text, replay_lsn text, write_lag interval, flush_lag interval, replay_lag interval, sync_priority int4, sync_state text, reply_time timestamptz"
        }
        ("pg_catalog", "pg_replication_slots") => {
            "slot_name name, plugin name, slot_type text, datoid oid, database name, temporary bool, active bool, active_pid int4, xmin xid, catalog_xmin xid, restart_lsn text, confirmed_flush_lsn text, wal_status text, safe_wal_size int8, two_phase bool, conflicting bool"
        }
        ("pg_catalog", "pg_roles") | ("pg_catalog", "pg_authid") => {
            "oid oid, rolname name, rolsuper bool, rolinherit bool, rolcreaterole bool, rolcreatedb bool, rolcanlogin bool, rolreplication bool, rolconnlimit int4, rolpassword text, rolvaliduntil timestamptz, rolbypassrls bool, rolconfig text[]"
        }
        ("pg_catalog", "pg_user") => {
            "usename name, usesysid oid, usecreatedb bool, usesuper bool, userepl bool, usebypassrls bool, passwd text, valuntil timestamptz, useconfig text[]"
        }
        ("pg_catalog", "pg_auth_members") => {
            "oid oid, roleid oid, member oid, grantor oid, admin_option bool, inherit_option bool, set_option bool"
        }
        ("pg_catalog", "pg_tablespace") => {
            "oid oid, spcname name, spcowner oid, spcacl text[], spcoptions text[]"
        }
        ("pg_catalog", "pg_collation") => {
            "oid oid, collname name, collnamespace oid, collowner oid, collprovider char, collisdeterministic bool, collencoding int4, collcollate text, collctype text, colliculocale text, collicurules text, collversion text"
        }
        ("pg_catalog", "pg_enum") => "oid oid, enumtypid oid, enumsortorder float4, enumlabel name",
        ("pg_catalog", "pg_extension") => {
            "oid oid, extname name, extowner oid, extnamespace oid, extrelocatable bool, extversion text, extconfig oid[], extcondition text[]"
        }
        ("pg_catalog", "pg_sequence") => {
            "seqrelid oid, seqtypid oid, seqstart int8, seqincrement int8, seqmax int8, seqmin int8, seqcache int8, seqcycle bool"
        }
        ("pg_catalog", "pg_sequences") => {
            "schemaname name, sequencename name, sequenceowner name, data_type text, start_value int8, min_value int8, max_value int8, increment_by int8, cycle bool, cache_size int8, last_value int8"
        }
        ("pg_catalog", "pg_foreign_table") => "ftrelid oid, ftserver oid, ftoptions text[]",
        ("pg_catalog", "pg_foreign_server") => {
            "oid oid, srvname name, srvowner oid, srvfdw oid, srvtype text, srvversion text, srvacl text[], srvoptions text[]"
        }
        ("pg_catalog", "pg_partitioned_table") => {
            "partrelid oid, partstrat char, partnatts int2, partdefid oid, partattrs int2vector, partclass oidvector, partcollation oidvector, partexprs pg_node_tree"
        }
        ("pg_catalog", "pg_rewrite") => {
            "oid oid, rulename name, ev_class oid, ev_type char, ev_enabled char, is_instead bool, ev_qual pg_node_tree, ev_action pg_node_tree"
        }
        ("pg_catalog", "pg_db_role_setting") => "setdatabase oid, setrole oid, setconfig text[]",
        ("pg_catalog", "pg_stats") => {
            "schemaname name, tablename name, attname name, inherited bool, null_frac float4, avg_width int4, n_distinct float4, most_common_vals anyarray, most_common_freqs float4[], histogram_bounds anyarray, correlation float4, most_common_elems anyarray, most_common_elem_freqs float4[], elem_count_histogram float4[]"
        }
        ("pg_catalog", "pg_seclabel") => {
            "objoid oid, classoid oid, objsubid int4, provider text, label text"
        }
        ("pg_catalog", "pg_shseclabel") => "objoid oid, classoid oid, provider text, label text",
        ("pg_catalog", "pg_seclabels") => {
            "objoid oid, classoid oid, objsubid int4, objtype text, objnamespace oid, objname text, provider text, label text"
        }
        ("pg_catalog", "pg_stat_database") => {
            "datid oid, datname name, numbackends int4, xact_commit int8, xact_rollback int8, blks_read int8, blks_hit int8, tup_returned int8, tup_fetched int8, tup_inserted int8, tup_updated int8, tup_deleted int8, conflicts int8, temp_files int8, temp_bytes int8, deadlocks int8, checksum_failures int8, checksum_last_failure timestamptz, blk_read_time float8, blk_write_time float8, session_time float8, active_time float8, idle_in_transaction_time float8, sessions int8, sessions_abandoned int8, sessions_fatal int8, sessions_killed int8, stats_reset timestamptz"
        }
        ("pg_catalog", "pg_statio_all_indexes") | ("pg_catalog", "pg_statio_user_indexes") => {
            "relid oid, indexrelid oid, schemaname name, relname name, indexrelname name, idx_blks_read int8, idx_blks_hit int8"
        }
        ("pg_catalog", "pg_available_extensions") => {
            "name name, default_version text, installed_version text, comment text"
        }
        ("pg_catalog", "pg_available_extension_versions") => {
            "name name, version text, installed bool, superuser bool, trusted bool, relocatable bool, schema name, requires name[], comment text"
        }
        ("pg_catalog", "pg_shdepend") => {
            "dbid oid, classid oid, objid oid, objsubid int4, refclassid oid, refobjid oid, refobjsubid int4, deptype char"
        }
        ("pg_catalog", "pg_opfamily") => {
            "oid oid, opfmethod oid, opfname name, opfnamespace oid, opfowner oid"
        }
        ("pg_catalog", "pg_depend") => {
            "classid oid, objid oid, objsubid int4, refclassid oid, refobjid oid, refobjsubid int4, deptype char"
        }
        ("pg_catalog", "pg_range") => {
            "rngtypid oid, rngsubtype oid, rngmultitypid oid, rngcollation oid, rngsubopc oid, rngcanonical regproc, rngsubdiff regproc"
        }
        ("pg_catalog", "pg_language") => {
            "oid oid, lanname name, lanowner oid, lanispl bool, lanpltrusted bool, lanplcallfoid oid, laninline oid, lanvalidator oid, lanacl aclitem[]"
        }
        ("pg_catalog", "pg_operator") => {
            "oid oid, oprname name, oprnamespace oid, oprowner oid, oprkind char, oprcanmerge bool, oprcanhash bool, oprleft oid, oprright oid, oprresult oid, oprcom oid, oprnegate oid, oprcode regproc, oprrest regproc, oprjoin regproc"
        }
        ("pg_catalog", "pg_opclass") => {
            "oid oid, opcmethod oid, opcname name, opcnamespace oid, opcowner oid, opcfamily oid, opcintype oid, opcdefault bool, opckeytype oid"
        }
        ("pg_catalog", "pg_cast") => {
            "oid oid, castsource oid, casttarget oid, castfunc oid, castcontext char, castmethod char"
        }
        ("pg_catalog", "pg_event_trigger") => {
            "oid oid, evtname name, evtevent name, evtowner oid, evtfoid oid, evtenabled char, evttags text[]"
        }
        ("pg_catalog", "pg_stat_activity") => {
            "datid oid, datname name, pid int4, leader_pid int4, usesysid oid, usename name, application_name text, client_addr text, client_hostname text, client_port int4, backend_start timestamptz, xact_start timestamptz, query_start timestamptz, state_change timestamptz, wait_event_type text, wait_event text, state text, backend_xid int8, backend_xmin int8, query_id int8, query text, backend_type text"
        }
        ("pg_catalog", "pg_stat_user_tables") | ("pg_catalog", "pg_stat_all_tables") => {
            "relid oid, schemaname name, relname name, seq_scan int8, last_seq_scan timestamptz, seq_tup_read int8, idx_scan int8, last_idx_scan timestamptz, idx_tup_fetch int8, n_tup_ins int8, n_tup_upd int8, n_tup_del int8, n_tup_hot_upd int8, n_tup_newpage_upd int8, n_live_tup int8, n_dead_tup int8, n_mod_since_analyze int8, n_ins_since_vacuum int8, last_vacuum timestamptz, last_autovacuum timestamptz, last_analyze timestamptz, last_autoanalyze timestamptz, vacuum_count int8, autovacuum_count int8, analyze_count int8, autoanalyze_count int8"
        }
        ("pg_catalog", "pg_statio_user_tables") => {
            "relid oid, schemaname name, relname name, heap_blks_read int8, heap_blks_hit int8, idx_blks_read int8, idx_blks_hit int8, toast_blks_read int8, toast_blks_hit int8, tidx_blks_read int8, tidx_blks_hit int8"
        }
        ("pg_catalog", "pg_locks") => {
            "locktype text, database oid, relation oid, page int4, tuple int2, virtualxid text, transactionid xid, classid oid, objid oid, objsubid int2, virtualtransaction text, pid int4, mode text, granted bool, fastpath bool, waitstart timestamptz"
        }
        ("pg_catalog", "pg_prepared_xacts") => {
            "transaction int8, gid text, prepared timestamptz, owner name, database name"
        }
        ("pg_catalog", "pg_timezone_names") => {
            "name text, abbrev text, utc_offset text, is_dst bool"
        }
        ("information_schema", "schemata") => {
            "catalog_name text, schema_name text, schema_owner text, default_character_set_catalog text, default_character_set_schema text, default_character_set_name text, sql_path text"
        }
        ("information_schema", "tables") => {
            "table_catalog text, table_schema text, table_name text, table_type text, self_referencing_column_name text, reference_generation text, user_defined_type_catalog text, user_defined_type_schema text, user_defined_type_name text, is_insertable_into text, is_typed text, commit_action text"
        }
        ("information_schema", "columns") => {
            "table_catalog text, table_schema text, table_name text, column_name text, ordinal_position int4, column_default text, is_nullable text, data_type text, character_maximum_length int4, character_octet_length int4, numeric_precision int4, numeric_precision_radix int4, numeric_scale int4, datetime_precision int4, interval_type text, interval_precision int4, character_set_catalog text, character_set_schema text, character_set_name text, collation_catalog text, collation_schema text, collation_name text, domain_catalog text, domain_schema text, domain_name text, udt_catalog text, udt_schema text, udt_name text, scope_catalog text, scope_schema text, scope_name text, maximum_cardinality int4, dtd_identifier text, is_self_referencing text, is_identity text, identity_generation text, identity_start text, identity_increment text, identity_maximum text, identity_minimum text, identity_cycle text, is_generated text, generation_expression text, is_updatable text"
        }
        ("information_schema", "views") => {
            "table_catalog text, table_schema text, table_name text, view_definition text, check_option text, is_updatable text, is_insertable_into text, is_trigger_updatable text, is_trigger_deletable text, is_trigger_insertable_into text"
        }
        ("information_schema", "table_constraints") => {
            "constraint_catalog text, constraint_schema text, constraint_name text, table_catalog text, table_schema text, table_name text, constraint_type text, is_deferrable text, initially_deferred text, enforced text, nulls_distinct text"
        }
        ("information_schema", "key_column_usage") => {
            "constraint_catalog text, constraint_schema text, constraint_name text, table_catalog text, table_schema text, table_name text, column_name text, ordinal_position int4, position_in_unique_constraint int4"
        }
        ("information_schema", "referential_constraints") => {
            "constraint_catalog text, constraint_schema text, constraint_name text, unique_constraint_catalog text, unique_constraint_schema text, unique_constraint_name text, match_option text, update_rule text, delete_rule text"
        }
        ("information_schema", "constraint_column_usage") => {
            "table_catalog text, table_schema text, table_name text, column_name text, constraint_catalog text, constraint_schema text, constraint_name text"
        }
        ("information_schema", "check_constraints") => {
            "constraint_catalog text, constraint_schema text, constraint_name text, check_clause text"
        }
        ("information_schema", "routines") => {
            "specific_catalog text, specific_schema text, specific_name text, routine_catalog text, routine_schema text, routine_name text, routine_type text, data_type text, routine_definition text, external_language text"
        }
        ("information_schema", "sequences") => {
            "sequence_catalog text, sequence_schema text, sequence_name text, data_type text, numeric_precision int4, numeric_precision_radix int4, numeric_scale int4, start_value text, minimum_value text, maximum_value text, increment text, cycle_option text"
        }
        ("information_schema", "element_types") => {
            "object_catalog text, object_schema text, object_name text, object_type text, collection_type_identifier text, data_type text, udt_name text"
        }
        ("information_schema", "enabled_roles") => "role_name text",
        ("information_schema", "triggers") => {
            "trigger_catalog text, trigger_schema text, trigger_name text, event_manipulation text, event_object_schema text, event_object_table text, action_statement text"
        }
        _ => return None,
    })
}

fn catalog_error(error: CatalogError) -> PgError {
    PgError::internal(format!("could not read the catalog: {error}"))
}

fn is_temporary(kind: &TableKind) -> bool {
    matches!(
        kind,
        TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
    )
}

/// The relation of `status`, in the namespace `namespace`.
fn relation_of(
    status: TableStatus,
    namespace: u32,
    catalog: &str,
    database: &[String],
    oids: &mut Oids,
    detailed: bool,
) -> Relation {
    let temporary = is_temporary(&status.kind);
    let oid = if temporary {
        oids.of(ObjectKey::TempRelation {
            name: status.name.clone(),
        })
    } else {
        oids.of(ObjectKey::Relation {
            catalog: catalog.to_string(),
            database: database.to_vec(),
            name: status.name.clone(),
        })
    };
    let (kind, columns, comment, definition, constraints) = match status.kind {
        TableKind::Table {
            columns,
            comment,
            constraints,
            ..
        } => (RelKind::Table, columns, comment, None, constraints),
        TableKind::View {
            definition,
            columns,
            comment,
            ..
        } => (
            RelKind::View,
            columns,
            comment,
            Some(definition).filter(|d| !d.is_empty()),
            vec![],
        ),
        TableKind::TemporaryView {
            columns, comment, ..
        }
        | TableKind::GlobalTemporaryView {
            columns, comment, ..
        } => (RelKind::TempView, columns, comment, None, vec![]),
    };
    let keys = constraints
        .iter()
        .filter_map(|constraint| {
            let (name, names, primary) = match constraint {
                CatalogTableConstraint::PrimaryKey { name, columns } => (name, columns, true),
                CatalogTableConstraint::Unique { name, columns } => (name, columns, false),
            };
            let attnums = names
                .iter()
                .map(|n| {
                    columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(n))
                        .map(|i| i as i64 + 1)
                })
                .collect::<Option<Vec<_>>>()?;
            // Iceberg keeps a table's identifier fields as a set: a key lists them in the
            // order of the table's columns.
            let mut attnums = attnums;
            attnums.sort_unstable();
            let name = name.clone().unwrap_or_else(|| {
                if primary {
                    format!("{}_pkey", status.name)
                } else {
                    format!("{}_{}_key", status.name, names.join("_"))
                }
            });
            Some(Key {
                oid: oids.of(ObjectKey::Constraint {
                    relation: oid,
                    name: name.clone(),
                }),
                index: oids.of(ObjectKey::Index {
                    relation: oid,
                    name: name.clone(),
                }),
                index_name: name.clone(),
                name,
                primary,
                columns: attnums,
            })
        })
        .collect();
    Relation {
        oid,
        namespace,
        name: status.name,
        kind,
        catalog: catalog.to_string(),
        database: database.to_vec(),
        columns,
        comment,
        definition,
        keys,
        detailed: detailed || temporary,
    }
}

/// The table or view `name` of `database`, if there is one.
async fn get_relation(
    manager: &CatalogManager,
    database: &[String],
    name: &str,
    view_first: bool,
) -> Result<Option<TableStatus>, PgError> {
    let mut path = database.to_vec();
    path.push(name.to_string());
    for view in [view_first, !view_first] {
        let result = if view {
            manager.get_view(&path).await
        } else {
            manager.get_table(&path).await
        };
        match result {
            Ok(status) => return Ok(Some(status)),
            Err(CatalogError::NotFound(..) | CatalogError::NotSupported(_)) => {}
            Err(e) => return Err(catalog_error(e)),
        }
    }
    Ok(None)
}

/// A read of the catalog.
type LoadTask<'a> = std::pin::Pin<Box<dyn Future<Output = Result<Loaded, PgError>> + Send + 'a>>;

enum Loaded {
    Listed(u32, Vec<TableStatus>),
    Found(u32, String, Option<TableStatus>),
    Detailed(u32, Option<TableStatus>),
}

/// Reads what `needs` names of the catalog of `ctx` into `data`.
async fn load(
    data: &mut CatalogData,
    needs: Vec<Need>,
    ctx: &SessionContext,
    session: &CatalogSession,
    oids: &Mutex<Oids>,
    interrupt: &Interrupt,
) -> Result<(), PgError> {
    let manager = ctx.extension::<CatalogManager>()?;
    if data.namespaces.is_none() {
        interrupt.run(load_namespaces(data, &manager, oids)).await?;
    }
    let lock = || oids.lock().unwrap_or_else(PoisonError::into_inner);
    let namespaces = data.namespaces.clone().unwrap_or_default();
    let namespace = |oid: u32| namespaces.iter().find(|n| n.oid == oid);
    let mut lists = Vec::new();
    let mut lookups = Vec::new();
    let mut details = Vec::new();
    let mut pending: HashSet<Need> = HashSet::new();
    let mut sleep = (0usize, 0u64);
    for need in needs {
        if !pending.insert(need.clone()) {
            continue;
        }
        match need {
            Need::Namespaces => {}
            Need::Sleep(call, micros) => {
                sleep = (sleep.0.max(call + 1), sleep.1.saturating_add(micros));
            }
            Need::Signal(pid, terminate) => {
                let found = match &session.signal {
                    Some(signal) => signal(pid, terminate)?,
                    None => false,
                };
                data.signals.insert((pid, terminate), found);
            }
            Need::List(ns) => {
                if !data.listed.contains(&ns) && namespace(ns).is_some() {
                    lists.push(ns);
                }
            }
            Need::Lookup(ns, name) => {
                if !data.looked_up.contains(&(ns, name.clone())) && namespace(ns).is_some() {
                    lookups.push((ns, name));
                }
            }
            Need::Detail(oid) => {
                if data.relations.get(&oid).is_some_and(|r| !r.detailed) {
                    details.push(oid);
                }
            }
            Need::Resolve(oid) => {
                data.resolved.insert(oid);
                let key = lock().key(oid).cloned();
                if let Some(ObjectKey::Relation {
                    catalog,
                    database,
                    name,
                }) = key
                {
                    let ns = namespaces
                        .iter()
                        .find(|n| n.catalog == catalog && n.database == database);
                    if let Some(ns) = ns
                        && !data.looked_up.contains(&(ns.oid, name.clone()))
                        && pending.insert(Need::Lookup(ns.oid, name.clone()))
                    {
                        lookups.push((ns.oid, name));
                    }
                }
            }
        }
    }
    if sleep.0 > data.slept {
        let duration = Duration::from_micros(sleep.1.min(MAX_SLEEP_MICROS));
        interrupt
            .run(async {
                tokio::time::sleep(duration).await;
                Ok(())
            })
            .await?;
        data.slept = sleep.0;
    }
    // A lookup reads a table in full, as a detail does.
    if data.details + details.len() + lookups.len() > MAX_DETAILS {
        return Err(PgError::new(
            "54000",
            format!(
                "a query of the system catalogs may read at most {MAX_DETAILS} tables; select them by schema or name"
            ),
        ));
    }
    data.details += details.len() + lookups.len();
    let mut tasks: Vec<LoadTask<'_>> = Vec::new();
    for ns in lists {
        let Some(n) = namespace(ns) else { continue };
        let database = n.database.clone();
        let manager = Arc::clone(&manager);
        tasks.push(Box::pin(async move {
            let tables = manager
                .list_tables_and_views(&database, None)
                .await
                .map_err(catalog_error)?;
            Ok(Loaded::Listed(
                ns,
                tables
                    .into_iter()
                    .filter(|t| !is_temporary(&t.kind))
                    .collect(),
            ))
        }));
    }
    for (ns, name) in lookups {
        let Some(n) = namespace(ns) else { continue };
        let database = n.database.clone();
        let manager = Arc::clone(&manager);
        tasks.push(Box::pin(async move {
            let status = get_relation(&manager, &database, &name, false).await?;
            Ok(Loaded::Found(ns, name, status))
        }));
    }
    for oid in details {
        let Some(relation) = data.relations.get(&oid) else {
            continue;
        };
        let database = relation.database.clone();
        let name = relation.name.clone();
        let view = relation.kind == RelKind::View;
        let manager = Arc::clone(&manager);
        tasks.push(Box::pin(async move {
            let status = get_relation(&manager, &database, &name, view).await?;
            Ok(Loaded::Detailed(oid, status))
        }));
    }
    let results: Vec<Result<Loaded, PgError>> = interrupt
        .run(async {
            Ok(futures::stream::iter(tasks)
                .buffer_unordered(CONCURRENCY)
                .collect::<Vec<_>>()
                .await)
        })
        .await?;
    let mut oids = lock();
    for result in results {
        match result? {
            Loaded::Listed(ns, tables) => {
                let Some(n) = namespace(ns) else { continue };
                data.listed.insert(ns);
                for status in tables {
                    let relation =
                        relation_of(status, ns, &n.catalog, &n.database, &mut oids, false);
                    if !data.relations.contains_key(&relation.oid) {
                        data.insert(relation);
                    }
                }
            }
            Loaded::Found(ns, name, status) => {
                let Some(n) = namespace(ns) else { continue };
                data.looked_up.insert((ns, name));
                if let Some(status) = status {
                    let relation =
                        relation_of(status, ns, &n.catalog, &n.database, &mut oids, true);
                    data.insert(relation);
                }
            }
            Loaded::Detailed(oid, status) => match status {
                Some(status) => {
                    let Some(old) = data.relations.get(&oid) else {
                        continue;
                    };
                    let (ns, catalog, database) =
                        (old.namespace, old.catalog.clone(), old.database.clone());
                    let relation = relation_of(status, ns, &catalog, &database, &mut oids, true);
                    data.insert(relation);
                }
                // The relation was dropped since it was listed.
                None => {
                    data.remove(oid);
                }
            },
        }
    }
    Ok(())
}

async fn load_namespaces(
    data: &mut CatalogData,
    manager: &CatalogManager,
    oids: &Mutex<Oids>,
) -> Result<(), PgError> {
    let current: Vec<String> =
        Vec::<Arc<str>>::from(manager.default_database().map_err(catalog_error)?)
            .iter()
            .map(|s| s.to_string())
            .collect();
    let default_catalog = manager
        .default_catalog()
        .map_err(catalog_error)?
        .to_string();
    let empty: [&str; 0] = [];
    let databases = manager
        .list_databases(&empty, None)
        .await
        .map_err(catalog_error)?;
    let temporary = manager
        .list_temporary_views(None)
        .await
        .map_err(catalog_error)?;
    let mut oids = oids.lock().unwrap_or_else(PoisonError::into_inner);
    let mut namespaces = Vec::new();
    let mut public = false;
    for database in databases {
        let name = database.database.join(".");
        let is_current = database.database == current;
        public |= is_current;
        namespaces.push(Namespace {
            oid: oids.of(ObjectKey::Namespace {
                catalog: database.catalog.clone(),
                database: database.database.clone(),
            }),
            name: if is_current {
                PUBLIC.to_string()
            } else {
                name.clone()
            },
            database_oid: oids.of(ObjectKey::Database {
                catalog: database.catalog.clone(),
                database: database.database.clone(),
            }),
            database_name: name,
            catalog: database.catalog,
            database: database.database,
            comment: database.comment,
        });
    }
    if !public {
        namespaces.push(Namespace {
            oid: oids.of(ObjectKey::Namespace {
                catalog: default_catalog.clone(),
                database: current.clone(),
            }),
            name: PUBLIC.to_string(),
            database_oid: oids.of(ObjectKey::Database {
                catalog: default_catalog.clone(),
                database: current.clone(),
            }),
            database_name: current.join("."),
            catalog: default_catalog,
            database: current,
            comment: None,
        });
    }
    // The session's temporary views are listed in `public`, as Lakeserve's other interfaces
    // show them, with OIDs of their own: the search path finds them before a table of their
    // name.
    let public = namespaces
        .iter()
        .find(|n| n.name == PUBLIC)
        .map_or(0, |n| n.oid);
    for status in temporary {
        let relation = relation_of(status, public, "", &[], &mut oids, true);
        data.insert(relation);
    }
    data.namespaces = Some(namespaces);
    Ok(())
}

impl From<&str> for Cell {
    fn from(value: &str) -> Self {
        Cell::Text(value.to_string())
    }
}

impl From<String> for Cell {
    fn from(value: String) -> Self {
        Cell::Text(value)
    }
}

impl From<bool> for Cell {
    fn from(value: bool) -> Self {
        Cell::Bool(value)
    }
}

impl From<u32> for Cell {
    fn from(value: u32) -> Self {
        Cell::Int(i64::from(value))
    }
}

impl From<i32> for Cell {
    fn from(value: i32) -> Self {
        Cell::Int(i64::from(value))
    }
}

impl From<i64> for Cell {
    fn from(value: i64) -> Self {
        Cell::Int(value)
    }
}

impl From<f64> for Cell {
    fn from(value: f64) -> Self {
        Cell::Float(value)
    }
}

impl From<char> for Cell {
    fn from(value: char) -> Self {
        Cell::Text(value.to_string())
    }
}

impl<T: Into<Cell>> From<Option<T>> for Cell {
    fn from(value: Option<T>) -> Self {
        value.map_or(Cell::Null, Into::into)
    }
}

macro_rules! row {
    ($($value:expr),* $(,)?) => {
        vec![$(Cell::from($value)),*]
    };
}

fn ints(values: &[i64]) -> Cell {
    Cell::List(values.iter().map(|v| Cell::Int(*v)).collect())
}

/// The catalog of a query's evaluation: what it has read, and what it needs that it has not.
struct CatalogSource<'a> {
    data: &'a CatalogData,
    session: &'a CatalogSession,
    oids: &'a Mutex<Oids>,
    interrupt: &'a Interrupt,
    names: &'a HashSet<String>,
    /// What the evaluation needs, in the order it found it, and as a set.
    needs: RefCell<Vec<Need>>,
    needed: RefCell<HashSet<Need>>,
    /// How many `pg_sleep` calls the evaluation has made.
    sleeps: RefCell<usize>,
}

/// The values a filter keeps of a column, as OIDs, each once, as a scan returns a row for
/// each object, not each value.
fn oid_values(values: Option<&[Cell]>) -> Option<Vec<u32>> {
    values.map(|v| {
        let mut seen = HashSet::new();
        v.iter()
            .filter_map(Cell::to_int)
            .filter_map(|i| u32::try_from(i).ok())
            .filter(|oid| seen.insert(*oid))
            .collect()
    })
}

fn text_values(values: Option<&[Cell]>) -> Option<Vec<String>> {
    values.map(|v| {
        let mut seen = HashSet::new();
        v.iter()
            .filter_map(Cell::to_text)
            .filter(|t| seen.insert(t.clone()))
            .collect()
    })
}

impl CatalogSource<'_> {
    fn need(&self, need: Need) {
        // An evaluation that needs more than a query may read fails as it is loaded; what it
        // needs beyond is not kept.
        if self.needs.borrow().len() > MAX_DETAILS {
            return;
        }
        if self.needed.borrow_mut().insert(need.clone()) {
            self.needs.borrow_mut().push(need);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Oids> {
        self.oids.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn namespaces(&self) -> &[Namespace] {
        match &self.data.namespaces {
            Some(namespaces) => namespaces,
            None => {
                self.need(Need::Namespaces);
                &[]
            }
        }
    }

    fn namespace_name(&self, oid: u32) -> Option<String> {
        match oid {
            PG_CATALOG_OID => Some("pg_catalog".to_string()),
            INFORMATION_SCHEMA_OID => Some("information_schema".to_string()),
            oid => self
                .namespaces()
                .iter()
                .find(|n| n.oid == oid)
                .map(|n| n.name.clone()),
        }
    }

    /// The OID of the schema `name`.
    fn namespace_named(&self, name: &str) -> Option<u32> {
        match name {
            "pg_catalog" => Some(PG_CATALOG_OID),
            "information_schema" => Some(INFORMATION_SCHEMA_OID),
            name => self
                .namespaces()
                .iter()
                .find(|n| n.name == name)
                .map(|n| n.oid),
        }
    }

    /// The relation `oid`, if the catalog has it; if it has not been read, the evaluation needs
    /// it.
    fn relation(&self, oid: u32) -> Option<&Relation> {
        if let Some(relation) = self.data.relations.get(&oid) {
            return Some(relation);
        }
        if self.data.namespaces.is_none() {
            self.need(Need::Namespaces);
            return None;
        }
        let key = self.lock().key(oid).cloned();
        if matches!(key, Some(ObjectKey::Relation { .. })) && !self.data.resolved.contains(&oid) {
            self.need(Need::Resolve(oid));
        }
        None
    }

    /// The relation `oid`, read in full.
    fn detailed(&self, oid: u32) -> Option<&Relation> {
        let relation = self.relation(oid)?;
        if !relation.detailed {
            self.need(Need::Detail(oid));
        }
        Some(relation)
    }

    /// The key whose index or constraint is `oid`, and its relation.
    fn key_of(&self, oid: u32) -> Option<(&Relation, &Key)> {
        let key = self.lock().key(oid).cloned();
        let relation = match key {
            Some(ObjectKey::Index { relation, .. } | ObjectKey::Constraint { relation, .. }) => {
                relation
            }
            _ => return None,
        };
        let relation = self.detailed(relation)?;
        let key = relation
            .keys
            .iter()
            .find(|k| k.oid == oid || k.index == oid)?;
        Some((relation, key))
    }

    /// Whether the search path finds `relation` by its name alone: temporary views first, then
    /// `pg_catalog`, then `public`.
    fn visible(&self, relation: &Relation) -> bool {
        match relation.kind {
            RelKind::TempView => true,
            _ => {
                self.namespace_name(relation.namespace).as_deref() == Some(PUBLIC)
                    && system_relation_named("pg_catalog", &relation.name).is_none()
                    && !self
                        .data
                        .named(relation.namespace, &relation.name)
                        .any(|t| t.kind == RelKind::TempView)
            }
        }
    }

    /// The relation the search path finds by `name`.
    fn find_visible(&self, name: &str) -> Option<u32> {
        self.namespaces();
        if let Some(temp) = self.namespace_named(PUBLIC).and_then(|public| {
            self.data
                .named(public, name)
                .find(|t| t.kind == RelKind::TempView)
        }) {
            return Some(temp.oid);
        }
        if let Some(system) = system_relation_named("pg_catalog", name) {
            return Some(system.0);
        }
        let public = self.namespace_named(PUBLIC)?;
        self.relation_named(public, name)
    }

    /// The relation `name` of the schema `namespace`.
    fn relation_named(&self, namespace: u32, name: &str) -> Option<u32> {
        if namespace == PG_CATALOG_OID || namespace == INFORMATION_SCHEMA_OID {
            let schema = self.namespace_name(namespace)?;
            return system_relation_named(&schema, name).map(|r| r.0);
        }
        let named = |kind: Option<RelKind>| {
            self.data
                .named(namespace, name)
                .filter(|r| {
                    kind.is_none_or(|k| (r.kind == RelKind::TempView) == (k == RelKind::TempView))
                })
                .map(|r| r.oid)
                .min()
        };
        // A name qualified by its schema is of the table, not of a temporary view of its name.
        let found = named(Some(RelKind::Table));
        if found.is_none()
            && !self.data.listed.contains(&namespace)
            && !self.data.looked_up.contains(&(namespace, name.to_string()))
        {
            self.need(Need::Lookup(namespace, name.to_string()));
        }
        found.or_else(|| named(None))
    }

    /// The relations of Lakeserve's catalog that a scan reads: those of `oids`, or of `names`,
    /// in `namespaces`, read in full if `detail`.
    fn select(
        &self,
        oids: Option<Vec<u32>>,
        names: Option<Vec<String>>,
        namespaces: Option<Vec<u32>>,
        detail: bool,
    ) -> Vec<&Relation> {
        let all = self.namespaces();
        let mut candidates: Vec<u32> = all.iter().map(|n| n.oid).collect();
        if let Some(wanted) = &namespaces {
            candidates.retain(|n| wanted.contains(n));
        }
        let mut out: Vec<&Relation> = Vec::new();
        if let Some(oids) = oids {
            for oid in oids {
                if oid < FIRST_OID {
                    continue;
                }
                if let Some(relation) = self.relation(oid)
                    && candidates.contains(&relation.namespace)
                    && names.as_ref().is_none_or(|n| n.contains(&relation.name))
                {
                    out.push(relation);
                }
            }
        } else if let Some(names) = names {
            // Names that would be looked up in more places than a query may read tables are
            // read by listing their schemas instead.
            let list = names.len().saturating_mul(candidates.len()) > MAX_DETAILS;
            if list {
                for namespace in &candidates {
                    if !self.data.listed.contains(namespace) {
                        self.need(Need::List(*namespace));
                    }
                }
            }
            for namespace in &candidates {
                if list && !self.data.listed.contains(namespace) {
                    continue;
                }
                for name in &names {
                    if let Some(oid) = self.relation_named(*namespace, name)
                        && let Some(relation) = self.data.relations.get(&oid)
                    {
                        out.push(relation);
                    }
                    // A temporary view beside a table of its name.
                    let temp: Vec<&Relation> = self
                        .data
                        .named(*namespace, name)
                        .filter(|t| {
                            t.kind == RelKind::TempView && !out.iter().any(|r| r.oid == t.oid)
                        })
                        .collect();
                    out.extend(temp);
                }
            }
            out.sort_by_key(|r| r.oid);
        } else {
            for namespace in &candidates {
                if !self.data.listed.contains(namespace) {
                    self.need(Need::List(*namespace));
                }
            }
            let mut relations: Vec<&Relation> = self
                .data
                .relations
                .values()
                .filter(|r| candidates.contains(&r.namespace))
                .collect();
            relations.sort_by_key(|r| r.oid);
            out = relations;
        }
        if detail {
            for relation in &out {
                if !relation.detailed {
                    self.need(Need::Detail(relation.oid));
                }
            }
        }
        out
    }

    /// The relations of a scan of a view of tables by schema and table name.
    fn select_by_names(
        &self,
        filter: &Filter,
        schema: usize,
        table: usize,
        detail: bool,
    ) -> Vec<&Relation> {
        let namespaces = text_values(filter.values(schema)).map(|names| {
            names
                .iter()
                .filter_map(|n| self.namespace_named(n))
                .collect()
        });
        self.select(None, text_values(filter.values(table)), namespaces, detail)
    }

    fn has_name(&self, names: &[&str]) -> bool {
        names.iter().any(|n| self.names.contains(*n))
    }

    fn database(&self) -> &str {
        &self.session.database
    }

    fn class_row(
        &self,
        oid: u32,
        name: &str,
        namespace: u32,
        kind: char,
        natts: usize,
        has_index: bool,
        persistence: char,
    ) -> Row {
        let am = match kind {
            'r' => 2u32,
            'i' => BTREE_OID,
            _ => 0,
        };
        row![
            oid,
            name,
            namespace,
            0u32,
            0u32,
            USER_OID,
            am,
            0u32,
            0u32,
            0i32,
            -1.0f64,
            0i32,
            0u32,
            has_index,
            false,
            persistence,
            kind,
            natts as i32,
            0i32,
            false,
            false,
            false,
            false,
            false,
            true,
            if kind == 'i' { 'n' } else { 'd' },
            false,
            0u32,
            0i64,
            0i64,
            Cell::Null,
            Cell::Null,
            Cell::Null
        ]
    }

    fn relation_class_rows(&self, relation: &Relation, out: &mut Vec<Row>) {
        let (kind, persistence) = match relation.kind {
            RelKind::Table => ('r', 'p'),
            RelKind::View => ('v', 'p'),
            RelKind::TempView => ('v', 't'),
        };
        out.push(self.class_row(
            relation.oid,
            &relation.name,
            relation.namespace,
            kind,
            relation.columns.len(),
            !relation.keys.is_empty(),
            persistence,
        ));
        for key in &relation.keys {
            out.push(self.index_row(relation, key));
        }
    }

    fn index_row(&self, relation: &Relation, key: &Key) -> Row {
        self.class_row(
            key.index,
            &key.index_name,
            relation.namespace,
            'i',
            key.columns.len(),
            false,
            'p',
        )
    }

    fn pg_class(&self, filter: &Filter) -> Vec<Row> {
        let oids = oid_values(filter.values(0));
        let names = text_values(filter.values(1));
        let namespaces = oid_values(filter.values(2));
        let mut out = Vec::new();
        for (oid, schema, name, view) in SYSTEM_RELATIONS {
            let namespace = if *schema == "pg_catalog" {
                PG_CATALOG_OID
            } else {
                INFORMATION_SCHEMA_OID
            };
            if oids.as_ref().is_some_and(|o| !o.contains(oid))
                || names.as_ref().is_some_and(|n| !n.iter().any(|n| n == name))
                || namespaces.as_ref().is_some_and(|n| !n.contains(&namespace))
            {
                continue;
            }
            let natts = table_spec(schema, name).map_or(0, |s| columns(s).len());
            out.push(self.class_row(
                *oid,
                name,
                namespace,
                if *view { 'v' } else { 'r' },
                natts,
                false,
                'p',
            ));
        }
        let user_namespaces = namespaces.clone().map(|n| {
            n.into_iter()
                .filter(|n| *n != PG_CATALOG_OID && *n != INFORMATION_SCHEMA_OID)
                .collect::<Vec<_>>()
        });
        if user_namespaces.as_ref().is_some_and(Vec::is_empty) {
            return out;
        }
        let mut indexes: HashSet<u32> = HashSet::new();
        // An index is named by its OID; its relation is read to tell it.
        if let Some(oids) = &oids {
            for oid in oids {
                if let Some((relation, key)) = self.key_of(*oid)
                    && key.index == *oid
                    && indexes.insert(key.index)
                {
                    out.push(self.index_row(relation, key));
                }
            }
        } else if let Some(names) = &names {
            // An index is named after its table, whose keys are read to tell it.
            let candidates: Vec<u32> = match &user_namespaces {
                Some(n) => n.clone(),
                None => self.namespaces().iter().map(|n| n.oid).collect(),
            };
            for (relation, key) in self.indexes_named(&candidates, names) {
                if indexes.insert(key.index) {
                    out.push(self.index_row(relation, key));
                }
            }
        }
        // The relations' keys are read whenever the result may hold an index or tell of one.
        let kinds = text_values(filter.values(16));
        let keys = kinds.as_ref().is_none_or(|k| k.iter().any(|k| k == "i"));
        let detail = keys
            || self.has_name(&[
                "relnatts",
                "relhasindex",
                "relchecks",
                "pg_index",
                "indexrelid",
            ]);
        for relation in self.select(oids.clone(), names.clone(), user_namespaces, detail) {
            let (kind, persistence) = match relation.kind {
                RelKind::Table => ('r', 'p'),
                RelKind::View => ('v', 'p'),
                RelKind::TempView => ('v', 't'),
            };
            out.push(self.class_row(
                relation.oid,
                &relation.name,
                relation.namespace,
                kind,
                relation.columns.len(),
                !relation.keys.is_empty(),
                persistence,
            ));
            if oids.is_none() && keys {
                for key in &relation.keys {
                    if names.as_ref().is_none_or(|n| n.contains(&key.index_name))
                        && indexes.insert(key.index)
                    {
                        out.push(self.index_row(relation, key));
                    }
                }
            }
        }
        let _ = Self::relation_class_rows;
        out
    }

    /// The keys of the relations of `namespaces` whose indexes are named one of `names`, which
    /// PostgreSQL names after their table: `<table>_pkey` and `<table>_<columns>_key`.
    fn indexes_named(&self, namespaces: &[u32], names: &[String]) -> Vec<(&Relation, &Key)> {
        let mut out: Vec<(&Relation, &Key)> = Vec::new();
        let namespaces: Vec<u32> = namespaces
            .iter()
            .copied()
            .filter(|n| *n != PG_CATALOG_OID && *n != INFORMATION_SCHEMA_OID)
            .collect();
        // Tables that would be looked up in more places than a query may read tables are
        // found by listing their schemas instead.
        let candidates = names
            .iter()
            .map(|n| tables_of(n).len())
            .fold(0usize, usize::saturating_add)
            .saturating_mul(namespaces.len());
        let list = candidates > MAX_DETAILS;
        if list {
            for namespace in &namespaces {
                if !self.data.listed.contains(namespace) {
                    self.need(Need::List(*namespace));
                }
            }
        }
        for name in names {
            let tables = tables_of(name);
            for namespace in &namespaces {
                if list && !self.data.listed.contains(namespace) {
                    continue;
                }
                for table in &tables {
                    let Some(relation) = self
                        .relation_named(*namespace, table)
                        .and_then(|oid| self.detailed(oid))
                    else {
                        continue;
                    };
                    for key in &relation.keys {
                        if key.index_name == *name && !out.iter().any(|(_, k)| k.index == key.index)
                        {
                            out.push((relation, key));
                        }
                    }
                }
            }
        }
        out
    }

    fn attribute_row(
        &self,
        relation: u32,
        name: &str,
        number: i64,
        column: &TableColumnStatus,
    ) -> Row {
        let (type_oid, modifier) = pg_type_of(&column.field());
        let info = pg_type(type_oid);
        let len = info.map_or(-1, |t| t.len);
        let identity = match &column.identity {
            Some(identity) if identity.allow_explicit_insert => "d",
            Some(_) => "a",
            None => "",
        };
        row![
            relation,
            name,
            type_oid,
            -1i32,
            i32::from(len),
            number,
            i32::from(element_of(type_oid).is_some()),
            -1i32,
            modifier,
            info.is_some_and(|t| t.byval),
            info.map_or('i', |t| t.align),
            info.map_or('x', |t| t.storage),
            "",
            !column.nullable,
            column.default.is_some() || column.generated_always_as.is_some(),
            false,
            identity,
            if column.generated_always_as.is_some() {
                "s"
            } else {
                ""
            },
            false,
            true,
            0i32,
            info.map_or(0u32, |t| t.collation),
            Cell::Null,
            Cell::Null,
            Cell::Null,
            Cell::Null
        ]
    }

    fn system_attribute_rows(&self, oid: u32, out: &mut Vec<Row>) {
        let Some((_, schema, name, _)) = system_relation(oid) else {
            return;
        };
        let Some(spec) = table_spec(schema, name) else {
            return;
        };
        for (i, (column, t)) in columns(spec).into_iter().enumerate() {
            let info = pg_type(t);
            out.push(row![
                oid,
                column,
                t,
                -1i32,
                i32::from(info.map_or(-1, |t| t.len)),
                i as i64 + 1,
                i32::from(element_of(t).is_some()),
                -1i32,
                -1i32,
                info.is_some_and(|t| t.byval),
                info.map_or('i', |t| t.align),
                info.map_or('x', |t| t.storage),
                "",
                false,
                false,
                false,
                "",
                "",
                false,
                true,
                0i32,
                info.map_or(0u32, |t| t.collation),
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null
            ]);
        }
    }

    fn relation_attribute_rows(&self, relation: &Relation, out: &mut Vec<Row>) {
        for (i, column) in relation.columns.iter().enumerate() {
            out.push(self.attribute_row(relation.oid, &column.name, i as i64 + 1, column));
        }
        for key in &relation.keys {
            for (i, attnum) in key.columns.iter().enumerate() {
                if let Some(column) = usize::try_from(*attnum - 1)
                    .ok()
                    .and_then(|i| relation.columns.get(i))
                {
                    out.push(self.attribute_row(key.index, &column.name, i as i64 + 1, column));
                }
            }
        }
    }

    fn pg_attribute(&self, filter: &Filter) -> Vec<Row> {
        let mut out = Vec::new();
        match oid_values(filter.values(0)) {
            Some(oids) => {
                for oid in oids {
                    if oid < FIRST_OID {
                        self.system_attribute_rows(oid, &mut out);
                    } else if let Some((relation, key)) = self.key_of(oid) {
                        for (i, attnum) in key.columns.iter().enumerate() {
                            if let Some(column) = usize::try_from(*attnum - 1)
                                .ok()
                                .and_then(|i| relation.columns.get(i))
                            {
                                out.push(self.attribute_row(
                                    oid,
                                    &column.name,
                                    i as i64 + 1,
                                    column,
                                ));
                            }
                        }
                    } else if let Some(relation) = self.detailed(oid) {
                        for (i, column) in relation.columns.iter().enumerate() {
                            out.push(self.attribute_row(oid, &column.name, i as i64 + 1, column));
                        }
                    }
                }
            }
            None => {
                for (oid, ..) in SYSTEM_RELATIONS {
                    self.system_attribute_rows(*oid, &mut out);
                }
                for relation in self.select(None, None, None, true) {
                    self.relation_attribute_rows(relation, &mut out);
                }
            }
        }
        out
    }

    /// The relations of a scan of the objects of relations, as `pg_constraint` and `pg_index`:
    /// those of the relations that `relations` names, or of the objects of `objects`.
    fn key_relations(
        &self,
        objects: Option<Vec<u32>>,
        relations: Option<Vec<u32>>,
    ) -> Vec<&Relation> {
        if let Some(objects) = objects {
            let mut out: Vec<&Relation> = Vec::new();
            for oid in objects {
                if let Some((relation, _)) = self.key_of(oid)
                    && !out.iter().any(|r| r.oid == relation.oid)
                {
                    out.push(relation);
                }
            }
            return out;
        }
        match relations {
            Some(oids) => oids
                .into_iter()
                .filter_map(|oid| self.detailed(oid))
                .collect(),
            None => self.select(None, None, None, true),
        }
    }

    fn pg_constraint(&self, filter: &Filter) -> Vec<Row> {
        let mut out = Vec::new();
        // Lakeserve's constraints are keys, which reference no table: a query of other kinds
        // of constraints, as of foreign keys, reads no table to tell there are none.
        let kinds = text_values(filter.values(3));
        if kinds.is_some_and(|k| !k.iter().any(|k| k == "p" || k == "u"))
            || oid_values(filter.values(11)).is_some_and(|o| !o.contains(&0))
        {
            return out;
        }
        for relation in
            self.key_relations(oid_values(filter.values(0)), oid_values(filter.values(7)))
        {
            for key in &relation.keys {
                out.push(row![
                    key.oid,
                    key.name.clone(),
                    relation.namespace,
                    if key.primary { 'p' } else { 'u' },
                    false,
                    false,
                    true,
                    relation.oid,
                    0u32,
                    key.index,
                    0u32,
                    0u32,
                    ' ',
                    ' ',
                    ' ',
                    true,
                    0i32,
                    true,
                    ints(&key.columns),
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null
                ]);
            }
        }
        out
    }

    /// What the keys of Lakeserve's tables depend on, as PostgreSQL records it: the index of a
    /// key on its constraint, internally, and both on the columns of their table, automatically.
    fn pg_depend(&self, filter: &Filter) -> Vec<Row> {
        let classes = |i: usize| oid_values(filter.values(i));
        let wanted = |values: &Option<Vec<u32>>, class: u32| {
            values.as_ref().is_none_or(|v| v.contains(&class))
        };
        let (classid, refclassid) = (classes(0), classes(3));
        if !(wanted(&classid, PG_CLASS_OID) || wanted(&classid, PG_CONSTRAINT_OID))
            || !(wanted(&refclassid, PG_CLASS_OID) || wanted(&refclassid, PG_CONSTRAINT_OID))
        {
            return vec![];
        }
        let objects = oid_values(filter.values(1));
        let referenced = oid_values(filter.values(4));
        let relations: Vec<&Relation> = match (objects, referenced) {
            (Some(objects), _) => self.key_relations(Some(objects), None),
            (None, Some(referenced)) => {
                let mut out: Vec<&Relation> = Vec::new();
                for oid in referenced {
                    let relation = match self.key_of(oid) {
                        Some((relation, _)) => Some(relation),
                        None if oid >= FIRST_OID => self.detailed(oid),
                        None => None,
                    };
                    if let Some(relation) = relation
                        && !out.iter().any(|r| r.oid == relation.oid)
                    {
                        out.push(relation);
                    }
                }
                out
            }
            (None, None) => self.key_relations(None, None),
        };
        let mut out = Vec::new();
        for relation in relations {
            for key in &relation.keys {
                out.push(row![
                    PG_CLASS_OID,
                    key.index,
                    0i32,
                    PG_CONSTRAINT_OID,
                    key.oid,
                    0i32,
                    'i'
                ]);
                for column in &key.columns {
                    for (class, object) in [(PG_CONSTRAINT_OID, key.oid), (PG_CLASS_OID, key.index)]
                    {
                        out.push(row![
                            class,
                            object,
                            0i32,
                            PG_CLASS_OID,
                            relation.oid,
                            *column as i32,
                            'a'
                        ]);
                    }
                }
            }
        }
        out
    }

    fn pg_index(&self, filter: &Filter) -> Vec<Row> {
        let mut out = Vec::new();
        for relation in
            self.key_relations(oid_values(filter.values(0)), oid_values(filter.values(1)))
        {
            for key in &relation.keys {
                let n = key.columns.len();
                out.push(row![
                    key.index,
                    relation.oid,
                    n as i32,
                    n as i32,
                    true,
                    false,
                    key.primary,
                    false,
                    true,
                    false,
                    true,
                    false,
                    true,
                    true,
                    false,
                    ints(&key.columns),
                    ints(&vec![0; n]),
                    ints(&vec![0; n]),
                    ints(&vec![0; n]),
                    Cell::Null,
                    Cell::Null
                ]);
            }
        }
        out
    }

    fn pg_attrdef(&self, filter: &Filter) -> Vec<Row> {
        let relations: Vec<&Relation> = match oid_values(filter.values(1)) {
            Some(oids) => oids
                .into_iter()
                .filter_map(|oid| self.detailed(oid))
                .collect(),
            None => match oid_values(filter.values(0)) {
                Some(defaults) => {
                    let mut out: Vec<&Relation> = Vec::new();
                    for oid in defaults {
                        let key = self.lock().key(oid).cloned();
                        if let Some(ObjectKey::Default { relation, .. }) = key
                            && let Some(relation) = self.detailed(relation)
                            && !out.iter().any(|r| r.oid == relation.oid)
                        {
                            out.push(relation);
                        }
                    }
                    out
                }
                None => self.select(None, None, None, true),
            },
        };
        let mut out = Vec::new();
        let mut oids = self.lock();
        for relation in relations {
            for (i, column) in relation.columns.iter().enumerate() {
                let Some(expression) = column
                    .generated_always_as
                    .as_ref()
                    .or(column.default.as_ref())
                else {
                    continue;
                };
                let number = i as i32 + 1;
                out.push(row![
                    relation.default_oid(&mut oids, number),
                    relation.oid,
                    number,
                    expression.clone()
                ]);
            }
        }
        out
    }

    fn pg_description(&self, filter: &Filter) -> Vec<Row> {
        let mut out = Vec::new();
        let objects = oid_values(filter.values(0));
        let namespaces = self.namespaces();
        for namespace in namespaces {
            if objects.as_ref().is_none_or(|o| o.contains(&namespace.oid))
                && let Some(comment) = &namespace.comment
            {
                out.push(row![namespace.oid, PG_NAMESPACE_OID, 0i32, comment.clone()]);
            }
        }
        let relations = match objects {
            Some(oids) => oids
                .into_iter()
                .filter(|oid| *oid >= FIRST_OID && !namespaces.iter().any(|n| n.oid == *oid))
                .filter_map(|oid| {
                    let key = self.lock().key(oid).cloned();
                    match key {
                        Some(ObjectKey::Relation { .. } | ObjectKey::TempRelation { .. }) => {
                            self.detailed(oid)
                        }
                        _ => None,
                    }
                })
                .collect(),
            None => self.select(None, None, None, true),
        };
        for relation in relations {
            if let Some(comment) = &relation.comment {
                out.push(row![relation.oid, PG_CLASS_OID, 0i32, comment.clone()]);
            }
            for (i, column) in relation.columns.iter().enumerate() {
                if let Some(comment) = &column.comment {
                    out.push(row![
                        relation.oid,
                        PG_CLASS_OID,
                        i as i32 + 1,
                        comment.clone()
                    ]);
                }
            }
        }
        out
    }

    fn all_namespaces(&self) -> Vec<(u32, String)> {
        let mut out = vec![
            (PG_CATALOG_OID, "pg_catalog".to_string()),
            (INFORMATION_SCHEMA_OID, "information_schema".to_string()),
        ];
        out.extend(self.namespaces().iter().map(|n| (n.oid, n.name.clone())));
        out
    }

    fn schema_of(&self, relation: &Relation) -> String {
        self.namespace_name(relation.namespace).unwrap_or_default()
    }

    fn index_definition(&self, relation: &Relation, key: &Key) -> String {
        let columns: Vec<String> = key
            .columns
            .iter()
            .filter_map(|n| {
                usize::try_from(*n - 1)
                    .ok()
                    .and_then(|i| relation.columns.get(i))
            })
            .map(|c| query::quote_ident(&c.name))
            .collect();
        format!(
            "CREATE UNIQUE INDEX {} ON {}.{} USING btree ({})",
            query::quote_ident(&key.index_name),
            query::quote_ident(&self.schema_of(relation)),
            query::quote_ident(&relation.name),
            columns.join(", ")
        )
    }

    fn constraint_definition(&self, relation: &Relation, key: &Key) -> String {
        let columns: Vec<String> = key
            .columns
            .iter()
            .filter_map(|n| {
                usize::try_from(*n - 1)
                    .ok()
                    .and_then(|i| relation.columns.get(i))
            })
            .map(|c| query::quote_ident(&c.name))
            .collect();
        format!(
            "{} ({})",
            if key.primary { "PRIMARY KEY" } else { "UNIQUE" },
            columns.join(", ")
        )
    }

    fn rows(&self, schema: &str, name: &str, filter: &Filter) -> Vec<Row> {
        let user = self.session.user.as_str();
        let database = self.database().to_string();
        match (schema, name) {
            ("pg_catalog", "pg_namespace") => self
                .all_namespaces()
                .into_iter()
                .map(|(oid, name)| row![oid, name, USER_OID, Cell::Null])
                .collect(),
            ("pg_catalog", "pg_class") => self.pg_class(filter),
            ("pg_catalog", "pg_attribute") => self.pg_attribute(filter),
            ("pg_catalog", "pg_attrdef") => self.pg_attrdef(filter),
            ("pg_catalog", "pg_constraint") => self.pg_constraint(filter),
            ("pg_catalog", "pg_index") => self.pg_index(filter),
            ("pg_catalog", "pg_description") => self.pg_description(filter),
            ("pg_catalog", "pg_type") => {
                let oids = oid_values(filter.values(0));
                let names = text_values(filter.values(1));
                PG_TYPES
                    .iter()
                    .filter(|t| oids.as_ref().is_none_or(|o| o.contains(&t.oid)))
                    .filter(|t| names.as_ref().is_none_or(|n| n.iter().any(|n| n == t.name)))
                    .map(|t| {
                        let array = t.category == 'A' && t.elem != 0;
                        row![
                            t.oid,
                            t.name,
                            PG_CATALOG_OID,
                            USER_OID,
                            i32::from(t.len),
                            t.byval,
                            t.typtype,
                            t.category,
                            t.preferred,
                            true,
                            t.delimiter,
                            0u32,
                            if array { 6179u32 } else { 0 },
                            t.elem,
                            t.array,
                            t.input,
                            t.output,
                            t.receive,
                            t.send,
                            t.modin,
                            t.modout,
                            if array { 3816u32 } else { 0 },
                            t.align,
                            t.storage,
                            false,
                            0u32,
                            -1i32,
                            0i32,
                            t.collation,
                            Cell::Null,
                            Cell::Null,
                            Cell::Null
                        ]
                    })
                    .collect()
            }
            ("pg_catalog", "pg_proc") => {
                let oids = oid_values(filter.values(0));
                let names = text_values(filter.values(1));
                PG_PROCS
                    .iter()
                    .filter(|p| oids.as_ref().is_none_or(|o| o.contains(&p.0)))
                    .filter(|p| names.as_ref().is_none_or(|n| n.iter().any(|n| n == p.1)))
                    .map(|(oid, name, result, args, volatility)| {
                        row![
                            *oid,
                            *name,
                            PG_CATALOG_OID,
                            USER_OID,
                            12u32,
                            1.0f64,
                            0.0f64,
                            0u32,
                            0u32,
                            'f',
                            false,
                            false,
                            true,
                            false,
                            *volatility,
                            's',
                            args.len() as i32,
                            0i32,
                            *result,
                            Cell::List(args.iter().map(|a| Cell::Int(i64::from(*a))).collect()),
                            Cell::Null,
                            Cell::Null,
                            Cell::Null,
                            Cell::Null,
                            Cell::Null,
                            *name,
                            Cell::Null,
                            Cell::Null,
                            Cell::Null,
                            Cell::Null
                        ]
                    })
                    .collect()
            }
            ("pg_catalog", "pg_database") => self
                .namespaces()
                .iter()
                .map(|n| {
                    let name = if n.name == PUBLIC {
                        database.clone()
                    } else {
                        n.database_name.clone()
                    };
                    row![
                        n.database_oid,
                        name,
                        USER_OID,
                        6i32,
                        'c',
                        false,
                        true,
                        -1i32,
                        0i64,
                        0i64,
                        1663u32,
                        "C",
                        "C",
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null
                    ]
                })
                .collect(),
            ("pg_catalog", "pg_settings") => self.setting_rows(),
            ("pg_catalog", "pg_tables") => self
                .select_by_names(filter, 0, 1, self.has_name(&["hasindexes"]))
                .into_iter()
                .filter(|r| r.kind == RelKind::Table)
                .map(|r| {
                    row![
                        self.schema_of(r),
                        r.name.clone(),
                        user,
                        Cell::Null,
                        r.detailed && !r.keys.is_empty(),
                        false,
                        false,
                        false
                    ]
                })
                .collect(),
            ("pg_catalog", "pg_views") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 0, 1, false) {
                    if r.kind == RelKind::Table {
                        continue;
                    }
                    let r = self.detailed(r.oid).unwrap_or(r);
                    out.push(row![
                        self.schema_of(r),
                        r.name.clone(),
                        user,
                        r.definition.clone()
                    ]);
                }
                out
            }
            ("pg_catalog", "pg_indexes") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 0, 1, true) {
                    for key in &r.keys {
                        out.push(row![
                            self.schema_of(r),
                            r.name.clone(),
                            key.index_name.clone(),
                            Cell::Null,
                            self.index_definition(r, key)
                        ]);
                    }
                }
                out
            }
            ("pg_catalog", "pg_am") => vec![
                row![2u32, "heap", 3u32, 't'],
                row![BTREE_OID, "btree", 330u32, 'i'],
            ],
            ("pg_catalog", "pg_roles") | ("pg_catalog", "pg_authid") => vec![row![
                USER_OID,
                user,
                true,
                true,
                true,
                true,
                true,
                false,
                -1i32,
                "********",
                Cell::Null,
                false,
                Cell::Null
            ]],
            ("pg_catalog", "pg_user") => vec![row![
                user,
                USER_OID,
                true,
                true,
                false,
                false,
                "********",
                Cell::Null,
                Cell::Null
            ]],
            ("pg_catalog", "pg_tablespace") => vec![row![
                1663u32,
                "pg_default",
                USER_OID,
                Cell::Null,
                Cell::Null
            ]],
            ("pg_catalog", "pg_collation") => vec![row![
                100u32,
                "default",
                PG_CATALOG_OID,
                USER_OID,
                'd',
                true,
                -1i32,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null
            ]],
            ("pg_catalog", "pg_language") => vec![
                row![
                    12u32,
                    "internal",
                    USER_OID,
                    false,
                    false,
                    0u32,
                    0u32,
                    2246u32,
                    Cell::Null
                ],
                row![
                    14u32,
                    "sql",
                    USER_OID,
                    false,
                    true,
                    0u32,
                    0u32,
                    2248u32,
                    Cell::Null
                ],
            ],
            ("pg_catalog", "pg_depend") => self.pg_depend(filter),
            ("pg_catalog", "pg_stat_activity") => vec![row![
                Cell::Null,
                database.clone(),
                self.session.pid,
                Cell::Null,
                USER_OID,
                user,
                self.session.application_name.clone(),
                Cell::Null,
                Cell::Null,
                Cell::Null,
                self.session.started,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                "active",
                Cell::Null,
                Cell::Null,
                Cell::Null,
                Cell::Null,
                "client backend"
            ]],
            ("information_schema", "schemata") => self
                .all_namespaces()
                .into_iter()
                .map(|(_, name)| {
                    row![
                        database.clone(),
                        name,
                        user,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null
                    ]
                })
                .collect(),
            ("information_schema", "tables") => self
                .select_by_names(filter, 1, 2, false)
                .into_iter()
                .map(|r| {
                    let view = r.kind != RelKind::Table;
                    row![
                        database.clone(),
                        self.schema_of(r),
                        r.name.clone(),
                        match r.kind {
                            RelKind::Table => "BASE TABLE",
                            RelKind::View | RelKind::TempView => "VIEW",
                        },
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        if view { "NO" } else { "YES" },
                        "NO",
                        Cell::Null
                    ]
                })
                .collect(),
            ("information_schema", "columns") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 1, 2, true) {
                    for (i, column) in r.columns.iter().enumerate() {
                        out.push(self.information_column(&database, r, i, column));
                    }
                }
                out
            }
            ("information_schema", "views") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 1, 2, false) {
                    if r.kind == RelKind::Table {
                        continue;
                    }
                    let r = self.detailed(r.oid).unwrap_or(r);
                    out.push(row![
                        database.clone(),
                        self.schema_of(r),
                        r.name.clone(),
                        r.definition.clone(),
                        "NONE",
                        "NO",
                        "NO",
                        "NO",
                        "NO",
                        "NO"
                    ]);
                }
                out
            }
            ("information_schema", "table_constraints") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 4, 5, true) {
                    let schema = self.schema_of(r);
                    for key in &r.keys {
                        out.push(row![
                            database.clone(),
                            schema.clone(),
                            key.name.clone(),
                            database.clone(),
                            schema.clone(),
                            r.name.clone(),
                            if key.primary { "PRIMARY KEY" } else { "UNIQUE" },
                            "NO",
                            "NO",
                            "NO",
                            if key.primary { None } else { Some("YES") }
                        ]);
                    }
                }
                out
            }
            ("information_schema", "key_column_usage") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 4, 5, true) {
                    let schema = self.schema_of(r);
                    for key in &r.keys {
                        for (i, attnum) in key.columns.iter().enumerate() {
                            let Some(column) = usize::try_from(*attnum - 1)
                                .ok()
                                .and_then(|i| r.columns.get(i))
                            else {
                                continue;
                            };
                            out.push(row![
                                database.clone(),
                                schema.clone(),
                                key.name.clone(),
                                database.clone(),
                                schema.clone(),
                                r.name.clone(),
                                column.name.clone(),
                                i as i32 + 1,
                                Cell::Null
                            ]);
                        }
                    }
                }
                out
            }
            ("information_schema", "constraint_column_usage") => {
                let mut out = Vec::new();
                for r in self.select_by_names(filter, 1, 2, true) {
                    let schema = self.schema_of(r);
                    for key in &r.keys {
                        for attnum in &key.columns {
                            let Some(column) = usize::try_from(*attnum - 1)
                                .ok()
                                .and_then(|i| r.columns.get(i))
                            else {
                                continue;
                            };
                            out.push(row![
                                database.clone(),
                                schema.clone(),
                                r.name.clone(),
                                column.name.clone(),
                                database.clone(),
                                schema.clone(),
                                key.name.clone()
                            ]);
                        }
                    }
                }
                out
            }
            ("information_schema", "enabled_roles") => vec![row![user]],
            ("pg_catalog", "pg_stat_gssapi") => {
                vec![row![self.session.pid, false, Cell::Null, false, false]]
            }
            _ => vec![],
        }
    }

    fn information_column(
        &self,
        database: &str,
        r: &Relation,
        i: usize,
        column: &TableColumnStatus,
    ) -> Row {
        let (type_oid, modifier) = pg_type_of(&column.field());
        let info = pg_type(type_oid);
        let (data_type, udt) = match info {
            Some(info) if element_of(type_oid).is_some() => {
                ("ARRAY".to_string(), info.name.to_string())
            }
            Some(info) => (type_sql_name(type_oid, -1), info.name.to_string()),
            None => ("USER-DEFINED".to_string(), "unknown".to_string()),
        };
        let (precision, radix, scale): (Option<i32>, Option<i32>, Option<i32>) = match type_oid {
            oid::INT2 => (Some(16), Some(2), Some(0)),
            oid::INT4 => (Some(32), Some(2), Some(0)),
            oid::INT8 => (Some(64), Some(2), Some(0)),
            oid::FLOAT4 => (Some(24), Some(2), None),
            oid::FLOAT8 => (Some(53), Some(2), None),
            oid::NUMERIC => match numeric_typmod_parts(modifier) {
                Some((precision, scale)) => (Some(precision), Some(10), Some(scale)),
                None => (None, Some(10), None),
            },
            _ => (None, None, None),
        };
        let datetime_precision = matches!(
            type_oid,
            oid::TIMESTAMP | oid::TIMESTAMPTZ | oid::TIME | oid::DATE
        )
        .then_some(if type_oid == oid::DATE { 0 } else { 6 });
        let mut row = row![
            database,
            self.schema_of(r),
            r.name.clone(),
            column.name.clone(),
            (i + 1) as i32,
            column.default.clone(),
            if column.nullable { "YES" } else { "NO" },
            data_type,
            Cell::Null,
            Cell::Null,
            precision,
            radix,
            scale,
            datetime_precision
        ];
        row.extend(std::iter::repeat_n(Cell::Null, 11));
        row.extend(row![database, "pg_catalog", udt]);
        row.extend(std::iter::repeat_n(Cell::Null, 4));
        row.extend(row![(i + 1).to_string(), "NO"]);
        row.push(Cell::from(if column.identity.is_some() {
            "YES"
        } else {
            "NO"
        }));
        row.push(match &column.identity {
            Some(identity) if identity.allow_explicit_insert => Cell::from("BY DEFAULT"),
            Some(_) => Cell::from("ALWAYS"),
            None => Cell::Null,
        });
        row.extend(std::iter::repeat_n(Cell::Null, 5));
        row.extend(row![
            if column.generated_always_as.is_some() {
                "ALWAYS"
            } else {
                "NEVER"
            },
            column.generated_always_as.clone(),
            if r.kind == RelKind::Table {
                "YES"
            } else {
                "NO"
            }
        ]);
        row
    }
}

/// The type of the result of the catalog's function `name`.
fn function_type(name: &str) -> Option<Ty> {
    Some(match name {
        "version"
        | "format_type"
        | "pg_get_expr"
        | "pg_get_indexdef"
        | "pg_get_constraintdef"
        | "pg_get_triggerdef"
        | "pg_get_ruledef"
        | "pg_get_partkeydef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_get_function_arguments"
        | "pg_get_function_result"
        | "pg_get_function_identity_arguments"
        | "pg_get_serial_sequence"
        | "pg_get_partition_constraintdef"
        | "pg_get_function_sqlbody"
        | "pg_get_viewdef"
        | "inet_server_addr"
        | "inet_client_addr"
        | "pg_tablespace_location"
        | "obj_description"
        | "col_description"
        | "shobj_description"
        | "current_setting"
        | "set_config"
        | "pg_size_pretty" => ty::TEXT,
        "current_database"
        | "current_catalog"
        | "current_schema"
        | "current_user"
        | "session_user"
        | "user"
        | "current_role"
        | "getpgusername"
        | "pg_get_userbyid"
        | "pg_encoding_to_char" => ty::NAME,
        "current_schemas" => 1003,
        "pg_backend_pid" | "inet_server_port" | "inet_client_port" | "pg_char_to_encoding" => {
            ty::INT4
        }
        "txid_current"
        | "pg_current_xact_id"
        | "pg_relation_size"
        | "pg_total_relation_size"
        | "pg_table_size"
        | "pg_indexes_size"
        | "pg_database_size" => ty::INT8,
        "pg_postmaster_start_time" | "pg_conf_load_time" => ty::TIMESTAMPTZ,
        "pg_stat_get_numscans"
        | "pg_stat_get_tuples_returned"
        | "pg_stat_get_tuples_fetched"
        | "pg_stat_get_blocks_fetched"
        | "pg_stat_get_blocks_hit"
        | "pg_stat_get_live_tuples"
        | "pg_stat_get_dead_tuples" => ty::INT8,
        "pg_is_wal_replay_paused" => ty::BOOL,
        "pg_is_in_recovery"
        | "pg_is_other_temp_schema"
        | "pg_relation_is_publishable"
        | "pg_table_is_visible"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_opclass_is_visible"
        | "pg_collation_is_visible"
        | "pg_operator_is_visible"
        | "pg_conversion_is_visible"
        | "pg_statistics_obj_is_visible"
        | "pg_ts_config_is_visible"
        | "has_table_privilege"
        | "has_schema_privilege"
        | "has_database_privilege"
        | "has_column_privilege"
        | "has_any_column_privilege"
        | "has_function_privilege"
        | "has_sequence_privilege"
        | "has_type_privilege"
        | "pg_has_role"
        | "has_tablespace_privilege"
        | "pg_jit_available" => ty::BOOL,
        "to_regclass" => ty::REGCLASS,
        "to_regtype" => ty::REGTYPE,
        "to_regproc" => ty::REGPROC,
        "to_regprocedure" => ty::REGPROCEDURE,
        "to_regnamespace" => ty::REGNAMESPACE,
        "to_regrole" => ty::REGROLE,
        "pg_my_temp_schema" => ty::OID,
        "pg_advisory_unlock_all" | "pg_sleep" => ty::VOID,
        "pg_cancel_backend" | "pg_terminate_backend" => ty::BOOL,
        "pg_blocking_pids" => 1007,
        "acldefault" => 1034,
        _ => return None,
    })
}

/// The types of the parameters of the catalog's function `name` that takes arguments of
/// `args`, as PostgreSQL resolves its overloads; untyped arguments take them. A function of no
/// signatures here takes text of as many arguments as its arity allows.
fn function_params(name: &str, args: &[Ty]) -> Option<Vec<Ty>> {
    match function_signatures(name) {
        Some(overloads) => query::resolve_overload(overloads, args),
        None => {
            let (min, max) = function_arity(name);
            (min..=max)
                .contains(&args.len())
                .then(|| vec![ty::TEXT; args.len()])
        }
    }
}

/// The signatures of the catalog's functions of arguments, as `pg_proc` has them.
fn function_signatures(name: &str) -> Option<&'static [&'static [Ty]]> {
    use ty::{BOOL, INT4, INT8, NAME, NUMERIC, OID, PG_NODE_TREE, REGCLASS, TEXT};
    Some(match name {
        "current_schemas" => &[&[BOOL]],
        "pg_get_userbyid"
        | "pg_table_is_visible"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_opclass_is_visible"
        | "pg_collation_is_visible"
        | "pg_operator_is_visible"
        | "pg_conversion_is_visible"
        | "pg_statistics_obj_is_visible"
        | "pg_ts_config_is_visible"
        | "pg_is_other_temp_schema"
        | "pg_relation_is_publishable"
        | "pg_get_function_arguments"
        | "pg_get_function_result"
        | "pg_get_function_identity_arguments"
        | "pg_get_function_sqlbody"
        | "pg_get_partkeydef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_get_partition_constraintdef"
        | "pg_tablespace_location"
        | "pg_stat_get_numscans"
        | "pg_stat_get_tuples_returned"
        | "pg_stat_get_tuples_fetched"
        | "pg_stat_get_blocks_fetched"
        | "pg_stat_get_blocks_hit"
        | "pg_stat_get_live_tuples"
        | "pg_stat_get_dead_tuples" => &[&[OID]],
        "pg_encoding_to_char" => &[&[INT4]],
        "pg_char_to_encoding" => &[&[NAME]],
        "pg_size_pretty" => &[&[INT8], &[NUMERIC]],
        "pg_indexes_size" | "pg_table_size" | "pg_total_relation_size" => &[&[REGCLASS]],
        "pg_relation_size" => &[&[REGCLASS], &[REGCLASS, TEXT]],
        "pg_database_size" => &[&[NAME], &[OID]],
        "to_regclass" | "to_regtype" | "to_regproc" | "to_regprocedure" | "to_regnamespace"
        | "to_regrole" => &[&[TEXT]],
        "format_type" => &[&[OID, INT4]],
        "col_description" => &[&[OID, INT4]],
        "shobj_description" | "obj_description" => &[&[OID], &[OID, NAME]],
        "pg_get_serial_sequence" => &[&[TEXT, TEXT]],
        "pg_get_expr" => &[&[PG_NODE_TREE, OID], &[PG_NODE_TREE, OID, BOOL]],
        "pg_get_constraintdef" | "pg_get_triggerdef" | "pg_get_ruledef" => &[&[OID], &[OID, BOOL]],
        "pg_get_viewdef" => &[&[TEXT], &[TEXT, BOOL], &[OID], &[OID, BOOL], &[OID, INT4]],
        "pg_get_indexdef" => &[&[OID], &[OID, INT4, BOOL]],
        "current_setting" => &[&[TEXT], &[TEXT, BOOL]],
        "set_config" => &[&[TEXT, TEXT, BOOL]],
        "has_table_privilege"
        | "has_sequence_privilege"
        | "has_any_column_privilege"
        | "has_schema_privilege"
        | "has_database_privilege"
        | "has_function_privilege"
        | "has_type_privilege"
        | "has_tablespace_privilege"
        | "pg_has_role" => &[
            &[TEXT, TEXT],
            &[OID, TEXT],
            &[NAME, TEXT, TEXT],
            &[NAME, OID, TEXT],
            &[OID, TEXT, TEXT],
            &[OID, OID, TEXT],
        ],
        "has_column_privilege" => &[
            &[TEXT, TEXT, TEXT],
            &[TEXT, INT4, TEXT],
            &[OID, TEXT, TEXT],
            &[OID, INT4, TEXT],
            &[NAME, TEXT, TEXT, TEXT],
            &[NAME, TEXT, INT4, TEXT],
            &[NAME, OID, TEXT, TEXT],
            &[NAME, OID, INT4, TEXT],
            &[OID, TEXT, TEXT, TEXT],
            &[OID, TEXT, INT4, TEXT],
            &[OID, OID, TEXT, TEXT],
            &[OID, OID, INT4, TEXT],
        ],
        _ => return None,
    })
}

/// The tables an index of `name` may be of, as PostgreSQL names indexes after their table.
fn tables_of(name: &str) -> Vec<&str> {
    let mut tables: Vec<&str> = Vec::new();
    if let Some(table) = name.strip_suffix("_pkey") {
        tables.push(table);
    }
    if let Some(rest) = name.strip_suffix("_key") {
        tables.extend(rest.match_indices('_').map(|(i, _)| &rest[..i]));
    }
    tables
}

/// The fewest and most arguments of the catalog's function `name`.
fn function_arity(name: &str) -> (usize, usize) {
    match name {
        "version"
        | "current_database"
        | "current_catalog"
        | "current_schema"
        | "current_user"
        | "session_user"
        | "user"
        | "current_role"
        | "getpgusername"
        | "pg_backend_pid"
        | "txid_current"
        | "pg_current_xact_id"
        | "pg_postmaster_start_time"
        | "pg_conf_load_time"
        | "pg_is_in_recovery"
        | "pg_jit_available"
        | "pg_is_wal_replay_paused"
        | "pg_my_temp_schema"
        | "pg_advisory_unlock_all"
        | "inet_server_addr"
        | "inet_client_addr"
        | "inet_server_port"
        | "inet_client_port" => (0, 0),
        "current_schemas"
        | "pg_get_userbyid"
        | "pg_encoding_to_char"
        | "pg_char_to_encoding"
        | "pg_table_is_visible"
        | "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_opclass_is_visible"
        | "pg_collation_is_visible"
        | "pg_operator_is_visible"
        | "pg_conversion_is_visible"
        | "pg_statistics_obj_is_visible"
        | "pg_ts_config_is_visible"
        | "pg_is_other_temp_schema"
        | "pg_relation_is_publishable"
        | "pg_get_function_arguments"
        | "pg_get_function_result"
        | "pg_get_function_identity_arguments"
        | "pg_get_function_sqlbody"
        | "pg_get_partkeydef"
        | "pg_get_statisticsobjdef_columns"
        | "pg_get_partition_constraintdef"
        | "pg_tablespace_location"
        | "pg_size_pretty"
        | "pg_indexes_size"
        | "pg_table_size"
        | "pg_total_relation_size"
        | "pg_database_size"
        | "to_regclass"
        | "to_regtype"
        | "to_regproc"
        | "to_regprocedure"
        | "to_regnamespace"
        | "to_regrole"
        | "pg_stat_get_numscans"
        | "pg_stat_get_tuples_returned"
        | "pg_stat_get_tuples_fetched"
        | "pg_stat_get_blocks_fetched"
        | "pg_stat_get_blocks_hit"
        | "pg_stat_get_live_tuples"
        | "pg_stat_get_dead_tuples"
        | "pg_sleep"
        | "pg_cancel_backend"
        | "pg_blocking_pids" => (1, 1),
        "pg_terminate_backend" => (1, 2),
        "format_type"
        | "col_description"
        | "shobj_description"
        | "pg_get_serial_sequence"
        | "acldefault" => (2, 2),
        "pg_get_expr" => (2, 3),
        "pg_get_constraintdef"
        | "pg_get_viewdef"
        | "pg_get_triggerdef"
        | "pg_get_ruledef"
        | "obj_description"
        | "current_setting"
        | "pg_relation_size" => (1, 2),
        "pg_get_indexdef" => (1, 3),
        "set_config" => (3, 3),
        "has_table_privilege"
        | "has_schema_privilege"
        | "has_database_privilege"
        | "has_function_privilege"
        | "has_sequence_privilege"
        | "has_type_privilege"
        | "has_tablespace_privilege"
        | "pg_has_role"
        | "has_any_column_privilege" => (2, 3),
        "has_column_privilege" => (3, 4),
        _ => (0, usize::MAX),
    }
}

/// A qualified name as PostgreSQL reads it: its parts, unquoted, and lowercased unless quoted.
fn qualified_name(text: &str) -> Result<Vec<String>, PgError> {
    let invalid = || {
        PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("invalid name syntax: \"{text}\""),
        )
    };
    let mut parts = Vec::new();
    let mut chars = text.trim().chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') if chars.peek() == Some(&'"') => {
                        chars.next();
                        part.push('"');
                    }
                    Some('"') => break,
                    Some(c) => part.push(c),
                    None => return Err(invalid()),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                if c == '"' || c.is_whitespace() {
                    return Err(invalid());
                }
                part.extend(c.to_lowercase());
                chars.next();
            }
            if part.is_empty() {
                return Err(invalid());
            }
        }
        parts.push(part);
        match chars.next() {
            Some('.') => {}
            None => break,
            Some(_) => return Err(invalid()),
        }
    }
    Ok(parts)
}

impl Source for CatalogSource<'_> {
    fn relation(&self, schema: Option<&str>, name: &str) -> Option<RelationRef> {
        let schema = match schema {
            None | Some("pg_catalog") => "pg_catalog",
            Some("information_schema") => "information_schema",
            Some(_) => return None,
        };
        let spec = table_spec(schema, name)?;
        let (oid, schema, name, _) = system_relation_named(schema, name)?;
        Some(RelationRef {
            oid: *oid,
            schema,
            name,
            columns: columns(spec),
        })
    }

    fn scan(&self, relation: &RelationRef, filter: &Filter) -> Result<Vec<Row>, PgError> {
        self.interrupt.check()?;
        Ok(self.rows(relation.schema, relation.name, filter))
    }

    fn function_type(&self, name: &str, args: &[Ty]) -> Option<Ty> {
        // `to_char` is Lakeserve's in other queries: a catalog query, as pgAdmin's of
        // `pg_stat_activity`, formats its own times.
        if name == "to_char" {
            return (args.len() == 2).then_some(ty::TEXT);
        }
        function_params(name, args)?;
        function_type(name)
    }

    fn function_params(&self, name: &str, args: &[Ty]) -> Option<Vec<Ty>> {
        function_params(name, args)
    }

    fn selective(&self, relation: &RelationRef, filter: &Filter) -> bool {
        // The columns by which a relation of Lakeserve's tables is read without listing the
        // catalog; relations of fixed rows are small.
        let keys: &[usize] = match (relation.schema, relation.name) {
            (
                "pg_catalog",
                "pg_namespace" | "pg_type" | "pg_proc" | "pg_am" | "pg_database" | "pg_settings"
                | "pg_roles" | "pg_authid" | "pg_user" | "pg_tablespace" | "pg_collation"
                | "pg_language",
            )
            | ("information_schema", "schemata") => return true,
            ("pg_catalog", "pg_class") => &[0, 1, 2],
            ("pg_catalog", "pg_attribute" | "pg_description") => &[0],
            ("pg_catalog", "pg_attrdef" | "pg_index") => &[0, 1],
            ("pg_catalog", "pg_constraint") => &[0, 7],
            ("pg_catalog", "pg_tables" | "pg_views" | "pg_indexes") => &[0, 1],
            ("information_schema", "tables" | "columns" | "views" | "constraint_column_usage") => {
                &[1, 2]
            }
            ("information_schema", "table_constraints" | "key_column_usage") => &[4, 5],
            _ => return false,
        };
        keys.iter().any(|k| filter.values(*k).is_some())
    }

    fn table_function(&self, name: &str, args: &[Ty]) -> Option<query::Output> {
        if !args.is_empty() {
            return None;
        }
        match name {
            "pg_get_keywords" => Some(columns(
                "word text, catcode char, barelabel bool, catdesc text, baredesc text",
            )),
            "pg_show_all_settings" => table_spec("pg_catalog", "pg_settings").map(columns),
            "pg_available_extensions" => {
                Some(columns("name name, default_version text, comment text"))
            }
            "pg_available_extension_versions" => Some(columns(
                "name name, version text, superuser bool, trusted bool, relocatable bool, schema name, requires name[], comment text",
            )),
            _ => None,
        }
    }

    fn call_table(&self, name: &str, _args: &[Cell]) -> Result<Vec<Row>, PgError> {
        Ok(match name {
            "pg_get_keywords" => KEYWORDS
                .lines()
                .filter_map(|line| {
                    let (word, kind) = line.split_once(' ')?;
                    let mut kind = kind.chars();
                    let category = kind.next()?;
                    let bare = kind.next() == Some('1');
                    Some(row![
                        word,
                        category.to_ascii_uppercase(),
                        bare,
                        match category {
                            'U' => "unreserved",
                            'C' => "unreserved (cannot be function or type name)",
                            'T' => "reserved (can be function or type name)",
                            _ => "reserved",
                        },
                        if bare {
                            "can be bare label"
                        } else {
                            "requires AS"
                        }
                    ])
                })
                .collect(),
            "pg_show_all_settings" => self.setting_rows(),
            // Lakeserve has no extensions to install.
            "pg_available_extensions" | "pg_available_extension_versions" => vec![],
            other => {
                return Err(PgError::new(
                    code::UNDEFINED_FUNCTION,
                    format!("function {other}() does not exist"),
                ));
            }
        })
    }

    fn call(&self, name: &str, args: &[Cell], types: &[Ty]) -> Result<Cell, PgError> {
        let int = |i: usize| args.get(i).and_then(Cell::to_int);
        let text = |i: usize| args.get(i).and_then(Cell::to_text);
        let oid_arg = |i: usize| int(i).and_then(|v| u32::try_from(v).ok());
        let session = self.session;
        Ok(match name {
            "version" => Cell::Text(format!(
                "PostgreSQL {SERVER_VERSION} (Lakeserve {}) on {}, compiled by rustc",
                env!("CARGO_PKG_VERSION"),
                std::env::consts::ARCH
            )),
            "current_database" | "current_catalog" => Cell::Text(session.database.clone()),
            "current_schema" => Cell::Text(PUBLIC.to_string()),
            "current_user" | "session_user" | "user" | "current_role" | "getpgusername" => {
                Cell::Text(session.user.clone())
            }
            "current_schemas" => {
                let mut schemas = vec![];
                if args.first().and_then(|a| match a {
                    Cell::Bool(b) => Some(*b),
                    _ => None,
                }) == Some(true)
                {
                    schemas.push(Cell::Text("pg_catalog".into()));
                }
                schemas.push(Cell::Text(PUBLIC.into()));
                Cell::List(schemas)
            }
            "pg_backend_pid" => Cell::Int(i64::from(session.pid)),
            "txid_current" | "pg_current_xact_id" => Cell::Int(1),
            "pg_postmaster_start_time" | "pg_conf_load_time" => Cell::Int(session.started),
            "pg_is_in_recovery"
            | "pg_is_other_temp_schema"
            | "pg_relation_is_publishable"
            | "pg_jit_available" => Cell::Bool(false),
            "pg_table_is_visible" => match oid_arg(0) {
                Some(oid) if oid < FIRST_OID => {
                    Cell::Bool(system_relation(oid).is_some_and(|r| r.1 == "pg_catalog"))
                }
                Some(oid) => match self.relation(oid) {
                    Some(relation) => Cell::Bool(self.visible(relation)),
                    None => match self.key_of(oid) {
                        Some((relation, _)) => Cell::Bool(self.visible(relation)),
                        None => Cell::Null,
                    },
                },
                None => Cell::Null,
            },
            "pg_type_is_visible"
            | "pg_function_is_visible"
            | "pg_opclass_is_visible"
            | "pg_collation_is_visible"
            | "pg_operator_is_visible"
            | "pg_conversion_is_visible"
            | "pg_statistics_obj_is_visible"
            | "pg_ts_config_is_visible"
            | "has_table_privilege"
            | "has_schema_privilege"
            | "has_database_privilege"
            | "has_column_privilege"
            | "has_any_column_privilege"
            | "has_function_privilege"
            | "has_sequence_privilege"
            | "has_type_privilege"
            | "pg_has_role"
            | "has_tablespace_privilege" => {
                if args.iter().any(|a| matches!(a, Cell::Null)) {
                    Cell::Null
                } else {
                    Cell::Bool(true)
                }
            }
            "format_type" => match int(0) {
                Some(oid) => Cell::Text(format_type(oid as u32, int(1).unwrap_or(-1) as i32)),
                None => Cell::Null,
            },
            "pg_get_userbyid" => match oid_arg(0) {
                Some(USER_OID) => Cell::Text(session.user.clone()),
                Some(oid) => Cell::Text(format!("unknown (OID={oid})")),
                None => Cell::Null,
            },
            // The text of an expression of `pg_attrdef`, which holds it as such.
            "pg_get_expr" => args.first().cloned().unwrap_or(Cell::Null),
            "pg_get_indexdef" => match oid_arg(0) {
                Some(oid) => match self.key_of(oid) {
                    Some((relation, key)) if key.index == oid => match int(1).unwrap_or(0) {
                        0 => Cell::Text(self.index_definition(relation, key)),
                        n => key
                            .columns
                            .get(usize::try_from(n - 1).unwrap_or(usize::MAX))
                            .and_then(|a| usize::try_from(*a - 1).ok())
                            .and_then(|a| relation.columns.get(a))
                            .map_or(Cell::Null, |c| Cell::Text(query::quote_ident(&c.name))),
                    },
                    _ => Cell::Null,
                },
                None => Cell::Null,
            },
            "pg_get_constraintdef" => match oid_arg(0) {
                Some(oid) => match self.key_of(oid) {
                    Some((relation, key)) if key.oid == oid => {
                        Cell::Text(self.constraint_definition(relation, key))
                    }
                    _ => Cell::Null,
                },
                None => Cell::Null,
            },
            "pg_get_function_result" => match oid_arg(0).and_then(pg_proc) {
                Some(p) => Cell::Text(type_sql_name(p.2, -1)),
                None => Cell::Null,
            },
            "pg_get_function_arguments" | "pg_get_function_identity_arguments" => {
                match oid_arg(0).and_then(pg_proc) {
                    Some(p) => Cell::Text(
                        p.3.iter()
                            .map(|t| type_sql_name(*t, -1))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                    None => Cell::Null,
                }
            }
            // Lakeserve has no sequences, triggers, rules, partitioned tables in PostgreSQL's
            // sense or tablespaces, so there is no object these could describe.
            "pg_get_triggerdef"
            | "pg_get_ruledef"
            | "pg_get_partkeydef"
            | "pg_get_statisticsobjdef_columns"
            | "pg_get_serial_sequence"
            | "pg_get_partition_constraintdef"
            | "pg_get_function_sqlbody"
            | "pg_tablespace_location"
            | "inet_server_addr"
            | "inet_client_addr"
            | "shobj_description" => Cell::Null,
            "inet_server_port" | "inet_client_port" => Cell::Null,
            "pg_get_viewdef" => match oid_arg(0) {
                Some(oid) => self
                    .detailed(oid)
                    .and_then(|r| r.definition.clone())
                    .map_or(Cell::Null, Cell::Text),
                None => Cell::Null,
            },
            "obj_description" => match oid_arg(0) {
                Some(oid) => {
                    let catalog = text(1);
                    match catalog.as_deref() {
                        None | Some("pg_class") if oid >= FIRST_OID => self
                            .relation(oid)
                            .map(|r| r.oid)
                            .and_then(|oid| self.detailed(oid))
                            .and_then(|r| r.comment.clone())
                            .map_or(Cell::Null, Cell::Text),
                        Some("pg_namespace") | None => self
                            .namespaces()
                            .iter()
                            .find(|n| n.oid == oid)
                            .and_then(|n| n.comment.clone())
                            .map_or(Cell::Null, Cell::Text),
                        _ => Cell::Null,
                    }
                }
                None => Cell::Null,
            },
            "col_description" => match (oid_arg(0), int(1)) {
                (Some(oid), Some(column)) if oid >= FIRST_OID => self
                    .detailed(oid)
                    .and_then(|r| {
                        usize::try_from(column - 1)
                            .ok()
                            .and_then(|i| r.columns.get(i))
                    })
                    .and_then(|c| c.comment.clone())
                    .map_or(Cell::Null, Cell::Text),
                _ => Cell::Null,
            },
            "pg_encoding_to_char" => match int(0) {
                Some(6) => Cell::Text("UTF8".into()),
                Some(0) => Cell::Text("SQL_ASCII".into()),
                Some(_) => Cell::Text(String::new()),
                None => Cell::Null,
            },
            "pg_char_to_encoding" => match text(0).map(|t| t.to_ascii_uppercase()) {
                Some(t) if t == "UTF8" || t == "UTF-8" || t == "UNICODE" => Cell::Int(6),
                Some(t) if t == "SQL_ASCII" => Cell::Int(0),
                Some(_) => Cell::Int(-1),
                None => Cell::Null,
            },
            "current_setting" => {
                let Some(name) = text(0) else {
                    return Ok(Cell::Null);
                };
                match self.setting(&name) {
                    Some(value) => Cell::Text(value),
                    None if args.get(1).and_then(|a| match a {
                        Cell::Bool(b) => Some(*b),
                        _ => None,
                    }) == Some(true) =>
                    {
                        Cell::Null
                    }
                    None => {
                        return Err(PgError::new(
                            code::UNDEFINED_OBJECT,
                            format!("unrecognized configuration parameter \"{name}\""),
                        ));
                    }
                }
            }
            "set_config" => {
                let (Some(name), value) = (text(0), text(1)) else {
                    return Err(PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        "SET requires parameter name",
                    ));
                };
                let value = value.unwrap_or_default();
                match self.setting(&name) {
                    // Setting a parameter to what it is changes nothing.
                    Some(current) if current == value => Cell::Text(value),
                    Some(_) => {
                        let mut error = PgError::unsupported(format!(
                            "set_config of \"{name}\" is not supported; use SET {name} TO ..."
                        ));
                        error.hint =
                            Some("SET and SET LOCAL change the session's settings.".to_string());
                        return Err(error);
                    }
                    None => {
                        return Err(PgError::new(
                            code::UNDEFINED_OBJECT,
                            format!("unrecognized configuration parameter \"{name}\""),
                        ));
                    }
                }
            }
            // Lakeserve does not tell the sizes of its tables here.
            "pg_relation_size"
            | "pg_total_relation_size"
            | "pg_table_size"
            | "pg_indexes_size"
            | "pg_database_size" => Cell::Null,
            "pg_size_pretty" => match int(0) {
                Some(n) => Cell::Text(size_pretty(n)),
                None => Cell::Null,
            },
            "to_regclass" | "to_regtype" | "to_regproc" | "to_regprocedure" | "to_regnamespace"
            | "to_regrole" => {
                let t = function_type(name).unwrap_or(ty::OID);
                match text(0) {
                    Some(n) => match self.reg_in(t, &n) {
                        Ok(oid) => Cell::Int(oid),
                        Err(e) if e.code == code::FEATURE_NOT_SUPPORTED => return Err(e),
                        Err(_) => Cell::Null,
                    },
                    None => Cell::Null,
                }
            }
            "pg_my_temp_schema" => Cell::Int(0),
            // Lakeserve keeps no statistics of scans or blocks, which PostgreSQL counts as none.
            "pg_stat_get_numscans"
            | "pg_stat_get_tuples_returned"
            | "pg_stat_get_tuples_fetched"
            | "pg_stat_get_blocks_fetched"
            | "pg_stat_get_blocks_hit"
            | "pg_stat_get_live_tuples"
            | "pg_stat_get_dead_tuples" => match args.first() {
                Some(Cell::Null) | None => Cell::Null,
                Some(_) => Cell::Int(0),
            },
            "pg_is_wal_replay_paused" => {
                return Err(PgError::new("55000", "recovery is not in progress"));
            }
            // Lakeserve takes no advisory locks, so a session holds none to release.
            "pg_advisory_unlock_all" => Cell::Text(String::new()),
            "pg_sleep" => {
                let seconds = match args.first() {
                    Some(Cell::Int(v)) => *v as f64,
                    Some(Cell::Float(v)) => *v,
                    Some(Cell::Numeric(v)) => v.to_string().parse().unwrap_or(0.0),
                    Some(Cell::Text(v)) => v.trim().parse().map_err(|_| {
                        PgError::new(
                            code::INVALID_TEXT_REPRESENTATION,
                            format!("invalid input syntax for type double precision: \"{v}\""),
                        )
                    })?,
                    _ => 0.0,
                };
                let call = {
                    let mut sleeps = self.sleeps.borrow_mut();
                    *sleeps += 1;
                    *sleeps - 1
                };
                if call >= self.data.slept {
                    let micros = if seconds.is_nan() || seconds <= 0.0 {
                        0
                    } else {
                        (seconds * 1e6).min(MAX_SLEEP_MICROS as f64) as u64
                    };
                    self.need(Need::Sleep(call, micros));
                }
                Cell::Text(String::new())
            }
            // No connection waits on another's locks: Lakeserve takes none.
            "pg_blocking_pids" => Cell::List(vec![]),
            "acldefault" => match (text(0), oid_arg(1)) {
                (Some(kind), Some(owner)) => {
                    let owner = if owner == USER_OID {
                        session.user.clone()
                    } else {
                        return Err(PgError::new(
                            code::UNDEFINED_OBJECT,
                            format!("role with OID {owner} does not exist"),
                        ));
                    };
                    let owner = query::quote_ident(&owner);
                    let (public, privileges) = match kind.as_str() {
                        "c" => ("", ""),
                        "r" => ("", "arwdDxt"),
                        "s" => ("", "rwU"),
                        "d" => ("Tc", "CTc"),
                        "f" => ("X", "X"),
                        "l" => ("U", "U"),
                        "L" => ("", "rw"),
                        "n" => ("", "UC"),
                        "p" => ("", ""),
                        "t" => ("", "C"),
                        "F" | "S" => ("", "U"),
                        "T" => ("U", "U"),
                        other => {
                            return Err(PgError::internal(format!(
                                "unrecognized object type abbreviation: {other}"
                            )));
                        }
                    };
                    let mut items = Vec::new();
                    if !public.is_empty() {
                        items.push(Cell::Text(format!("={public}/{owner}")));
                    }
                    if !privileges.is_empty() {
                        items.push(Cell::Text(format!("{owner}={privileges}/{owner}")));
                    }
                    Cell::List(items)
                }
                _ => Cell::Null,
            },
            "to_char" => match (args.first(), text(1)) {
                (Some(Cell::Null), _) | (_, None) => Cell::Null,
                (Some(Cell::Int(micros)), Some(format))
                    if matches!(types.first(), Some(&ty::TIMESTAMPTZ | &ty::TIMESTAMP)) =>
                {
                    let zone = (types.first() == Some(&ty::TIMESTAMPTZ)).then(|| {
                        self.setting("TimeZone")
                            .and_then(|z| z.parse::<chrono_tz::Tz>().ok())
                            .unwrap_or(chrono_tz::UTC)
                    });
                    Cell::Text(to_char_timestamp(*micros, zone, &format)?)
                }
                _ => {
                    return Err(PgError::unsupported(format!(
                        "to_char of {} in a query of the system catalogs",
                        crate::query::type_name(types.first().copied().unwrap_or(ty::UNKNOWN))
                    )));
                }
            },
            "pg_cancel_backend" | "pg_terminate_backend" => match int(0) {
                Some(pid) => {
                    let terminate = name == "pg_terminate_backend";
                    let pid = i32::try_from(pid).unwrap_or(0);
                    match self.data.signals.get(&(pid, terminate)) {
                        Some(found) => Cell::Bool(*found),
                        None => {
                            self.need(Need::Signal(pid, terminate));
                            Cell::Null
                        }
                    }
                }
                None => Cell::Null,
            },
            other => {
                return Err(PgError::new(
                    code::UNDEFINED_FUNCTION,
                    format!("function {other} does not exist"),
                ));
            }
        })
    }

    fn reg_in(&self, t: Ty, name: &str) -> Result<i64, PgError> {
        let name = name.trim();
        if let Ok(oid) = name.parse::<u32>() {
            return Ok(i64::from(oid));
        }
        match t {
            ty::REGCLASS => {
                let parts = qualified_name(name)?;
                let found = match parts.as_slice() {
                    [relation] => self.find_visible(relation),
                    [schema, relation] | [_, schema, relation] => self
                        .namespace_named(schema)
                        .and_then(|ns| self.relation_named(ns, relation)),
                    _ => None,
                };
                // Or an index, which is named after its table.
                let found = found.or_else(|| {
                    let (namespace, index) = match parts.as_slice() {
                        [index] => (self.namespace_named(PUBLIC)?, index),
                        [schema, index] | [_, schema, index] => {
                            (self.namespace_named(schema)?, index)
                        }
                        _ => return None,
                    };
                    self.indexes_named(&[namespace], std::slice::from_ref(index))
                        .first()
                        .map(|(_, key)| key.index)
                });
                found.map(i64::from).ok_or_else(|| {
                    PgError::new(
                        code::UNDEFINED_TABLE,
                        format!("relation \"{name}\" does not exist"),
                    )
                })
            }
            ty::REGTYPE => {
                let lower = name.to_lowercase();
                let found = query::type_by_name(&lower);
                found.map(i64::from).ok_or_else(|| {
                    PgError::new(
                        code::UNDEFINED_OBJECT,
                        format!("type \"{name}\" does not exist"),
                    )
                })
            }
            // A function and the types of its arguments, as `substr(text,integer)`.
            ty::REGPROCEDURE => {
                let syntax = |what: &str| PgError::new(code::INVALID_TEXT_REPRESENTATION, what);
                let (base, rest) = name
                    .split_once('(')
                    .ok_or_else(|| syntax("expected a left parenthesis"))?;
                let args = rest
                    .trim_end()
                    .strip_suffix(')')
                    .ok_or_else(|| syntax("expected a right parenthesis"))?;
                let base = base.trim().to_lowercase();
                let base = base.strip_prefix("pg_catalog.").unwrap_or(&base);
                let mut types = Vec::new();
                let mut depth = 0usize;
                let mut start = 0;
                for (i, c) in args.char_indices().chain([(args.len(), ',')]) {
                    match c {
                        '(' => depth += 1,
                        ')' => depth = depth.saturating_sub(1),
                        ',' if depth == 0 => {
                            let arg = args[start..i].trim();
                            start = i + 1;
                            if arg.is_empty() && types.is_empty() && i == args.len() {
                                break;
                            }
                            types.push(query::type_by_name(&arg.to_lowercase()).ok_or_else(
                                || {
                                    PgError::new(
                                        code::UNDEFINED_OBJECT,
                                        format!("type \"{arg}\" does not exist"),
                                    )
                                },
                            )?);
                        }
                        _ => {}
                    }
                }
                PG_PROCS
                    .iter()
                    .find(|p| p.1 == base && p.3 == types.as_slice())
                    .map(|p| i64::from(p.0))
                    .ok_or_else(|| {
                        PgError::new(
                            code::UNDEFINED_FUNCTION,
                            format!("function \"{name}\" does not exist"),
                        )
                    })
            }
            ty::REGPROC => {
                let lower = name.to_lowercase();
                let base = lower.split('(').next().unwrap_or_default().trim();
                let base = base.strip_prefix("pg_catalog.").unwrap_or(base);
                let found: Vec<&PgProc> = PG_PROCS.iter().filter(|p| p.1 == base).collect();
                match found.as_slice() {
                    [p] => Ok(i64::from(p.0)),
                    [] => Err(PgError::new(
                        code::UNDEFINED_FUNCTION,
                        format!("function \"{name}\" does not exist"),
                    )),
                    _ => Err(PgError::new(
                        "42725",
                        format!("more than one function named \"{name}\""),
                    )),
                }
            }
            ty::REGNAMESPACE => {
                let parts = qualified_name(name)?;
                match parts.as_slice() {
                    [schema] => self.namespace_named(schema).map(i64::from).ok_or_else(|| {
                        PgError::new(
                            code::INVALID_SCHEMA_NAME,
                            format!("schema \"{name}\" does not exist"),
                        )
                    }),
                    _ => Err(PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        format!("invalid name syntax: \"{name}\""),
                    )),
                }
            }
            ty::REGROLE => {
                if qualified_name(name)?.as_slice() == [self.session.user.to_lowercase()]
                    || name == self.session.user
                {
                    Ok(i64::from(USER_OID))
                } else {
                    Err(PgError::new(
                        code::UNDEFINED_OBJECT,
                        format!("role \"{name}\" does not exist"),
                    ))
                }
            }
            _ => Err(PgError::unsupported(format!(
                "values of the type {t} are not supported in queries of the system catalogs"
            ))),
        }
    }

    fn reg_out(&self, t: Ty, oid: i64) -> String {
        let Ok(oid) = u32::try_from(oid) else {
            return oid.to_string();
        };
        let named = match t {
            ty::REGCLASS => {
                if let Some((_, schema, name, _)) = system_relation(oid) {
                    Some(if *schema == "pg_catalog" {
                        name.to_string()
                    } else {
                        format!("{schema}.{name}")
                    })
                } else if let Some(relation) = self.relation(oid) {
                    Some(if self.visible(relation) {
                        query::quote_ident(&relation.name)
                    } else {
                        format!(
                            "{}.{}",
                            query::quote_ident(&self.schema_of(relation)),
                            query::quote_ident(&relation.name)
                        )
                    })
                } else {
                    // An index is in its table's schema, which names it unless the search path
                    // finds it.
                    self.key_of(oid).map(|(relation, key)| {
                        let schema = self.schema_of(relation);
                        let found = schema == PUBLIC
                            && self
                                .data
                                .named(relation.namespace, &key.index_name)
                                .next()
                                .is_none();
                        if found {
                            query::quote_ident(&key.index_name)
                        } else {
                            format!(
                                "{}.{}",
                                query::quote_ident(&schema),
                                query::quote_ident(&key.index_name)
                            )
                        }
                    })
                }
            }
            ty::REGTYPE => (oid != 0 && pg_type(oid).is_some()).then(|| format_type(oid, -1)),
            ty::REGPROC | ty::REGPROCEDURE if oid == 0 => return "-".to_string(),
            ty::REGPROC => pg_proc(oid).map(|p| p.1.to_string()),
            ty::REGPROCEDURE => pg_proc(oid).map(|p| {
                let args: Vec<String> = p.3.iter().map(|t| format_type(*t, -1)).collect();
                format!("{}({})", p.1, args.join(","))
            }),
            ty::REGNAMESPACE => self.namespace_name(oid),
            ty::REGROLE => (oid == USER_OID).then(|| self.session.user.clone()),
            _ => None,
        };
        named.unwrap_or_else(|| oid.to_string())
    }

    fn check(&self) -> Result<(), PgError> {
        self.interrupt.check()
    }
}

impl CatalogSource<'_> {
    /// The settings of the session, with those PostgreSQL presets.
    fn settings(&self) -> Vec<(&'static str, String, &'static str, bool)> {
        let mut out: Vec<(&'static str, String, &'static str, bool)> = self
            .session
            .settings
            .iter()
            .map(|(name, value, description)| (*name, value.clone(), *description, false))
            .collect();
        for (name, value, description) in PRESETS {
            if !out.iter().any(|(n, ..)| n.eq_ignore_ascii_case(name)) {
                out.push((name, (*value).to_string(), description, true));
            }
        }
        out
    }

    fn setting(&self, name: &str) -> Option<String> {
        self.settings()
            .into_iter()
            .find(|(n, ..)| n.eq_ignore_ascii_case(name))
            .map(|(_, v, ..)| v)
    }

    /// The rows of `pg_settings`.
    fn setting_rows(&self) -> Vec<Row> {
        self.settings()
            .into_iter()
            .map(|(name, value, description, preset)| {
                row![
                    name,
                    value.clone(),
                    Cell::Null,
                    if preset {
                        "Preset Options"
                    } else {
                        "Lakeserve"
                    },
                    description,
                    Cell::Null,
                    if preset { "internal" } else { "user" },
                    "string",
                    "default",
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    value.clone(),
                    value,
                    Cell::Null,
                    Cell::Null,
                    false
                ]
            })
            .collect()
    }
}

fn size_pretty(bytes: i64) -> String {
    let mut size = bytes as f64;
    for unit in ["bytes", "kB", "MB", "GB", "TB"] {
        if size.abs() < 10.0 * 1024.0 || unit == "TB" {
            return format!("{} {unit}", size.round() as i64);
        }
        size /= 1024.0;
    }
    format!("{bytes} bytes")
}

/// The Arrow type of a result column of `t`, a type of [`query::output_type`], with the
/// PostgreSQL type that its Arrow type alone does not tell.
fn arrow_field(name: &str, t: Ty) -> Field {
    let (data_type, pg) = match t {
        ty::BOOL => (DataType::Boolean, None),
        ty::INT2 => (DataType::Int16, None),
        ty::INT4 => (DataType::Int32, None),
        ty::INT8 => (DataType::Int64, None),
        ty::FLOAT4 => (DataType::Float32, None),
        ty::FLOAT8 => (DataType::Float64, None),
        ty::OID => (DataType::UInt32, Some("oid")),
        ty::TIMESTAMPTZ => (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            None,
        ),
        ty::TIMESTAMP => (DataType::Timestamp(TimeUnit::Microsecond, None), None),
        t if element_of(t).is_some() => {
            let element = element_of(t).unwrap_or(ty::TEXT);
            (DataType::List(Arc::new(arrow_field("item", element))), None)
        }
        t => (
            DataType::Utf8,
            match t {
                ty::TEXT => None,
                t => crate::types::type_info(t)
                    .filter(|info| info.category != 'A')
                    .map(|info| info.name),
            },
        ),
    };
    let field = Field::new(name, data_type, true);
    match pg {
        Some(pg) => field.with_metadata(HashMap::from([(PG_TYPE_KEY.to_string(), pg.to_string())])),
        None => field,
    }
}

/// The schema of a result of `columns`.
fn schema(columns: &[(String, Ty)]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, t)| arrow_field(name, query::output_type(*t)))
            .collect::<Vec<_>>(),
    ))
}

/// `rows`, of the columns of `schema`, as Arrow.
fn batch(schema: &SchemaRef, rows: &[Row]) -> Result<RecordBatch, PgError> {
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            column(
                field.data_type(),
                rows.iter().map(|row| row.get(i).unwrap_or(&Cell::Null)),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

/// The error of a value that its column cannot hold, which is not sent as a null.
fn unrepresentable(cell: &Cell, data_type: &DataType) -> PgError {
    PgError::internal(format!(
        "a value of a catalog query, {}, is not of its column's type {data_type}",
        cell.to_text().unwrap_or_default()
    ))
}

fn column<'a>(
    data_type: &DataType,
    cells: impl Iterator<Item = &'a Cell>,
) -> Result<ArrayRef, PgError> {
    macro_rules! build {
        ($builder:expr, $value:expr) => {{
            let mut builder = $builder;
            for cell in cells {
                if cell.is_null() {
                    builder.append_null();
                    continue;
                }
                match $value(cell) {
                    Some(value) => builder.append_value(value),
                    None => return Err(unrepresentable(cell, data_type)),
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        }};
    }
    let float = |c: &Cell| match c {
        Cell::Float(v) => Some(*v),
        other => other.to_float(),
    };
    match data_type {
        DataType::Boolean => build!(BooleanBuilder::new(), |c: &Cell| match c {
            Cell::Bool(b) => Some(*b),
            _ => None,
        }),
        DataType::UInt32 => build!(UInt32Builder::new(), |c: &Cell| c
            .to_int()
            .and_then(|v| u32::try_from(v).ok())),
        DataType::Int16 => build!(Int16Builder::new(), |c: &Cell| c
            .to_int()
            .and_then(|v| i16::try_from(v).ok())),
        DataType::Int32 => build!(Int32Builder::new(), |c: &Cell| c
            .to_int()
            .and_then(|v| i32::try_from(v).ok())),
        DataType::Int64 => build!(Int64Builder::new(), |c: &Cell| c.to_int()),
        DataType::Float32 => build!(Float32Builder::new(), |c: &Cell| float(c).map(|v| v as f32)),
        DataType::Float64 => build!(Float64Builder::new(), float),
        DataType::Timestamp(_, zone) => build!(
            TimestampMicrosecondBuilder::new().with_timezone_opt(zone.clone()),
            |c: &Cell| match c {
                Cell::Int(v) => Some(*v),
                _ => None,
            }
        ),
        DataType::List(element) => {
            let mut offsets = vec![0i32];
            let mut valid = Vec::new();
            let mut all: Vec<Cell> = Vec::new();
            for cell in cells {
                match cell {
                    Cell::List(items) => {
                        all.extend(items.iter().cloned());
                        valid.push(true);
                    }
                    Cell::Null => valid.push(false),
                    other => return Err(unrepresentable(other, data_type)),
                }
                offsets.push(i32::try_from(all.len()).map_err(|_| query::too_large())?);
            }
            let values = column(element.data_type(), all.iter())?;
            Ok(Arc::new(datafusion::arrow::array::ListArray::new(
                Arc::clone(element),
                datafusion::arrow::buffer::OffsetBuffer::new(offsets.into()),
                values,
                Some(valid.into()),
            )))
        }
        _ => build!(StringBuilder::new(), |c: &Cell| c.to_text()),
    }
}

/// A parameter's value as the evaluator compares it: a value of a type that the evaluator has
/// no values of is refused rather than read as another.
fn cell(value: &Value) -> Result<Cell, PgError> {
    Ok(match value {
        Value::Null => Cell::Null,
        Value::Bool(b) => Cell::Bool(*b),
        Value::Int(i, _) => Cell::Int(*i),
        Value::Float(f, _) => Cell::Float(*f),
        Value::Numeric(text) => query::numeric(text)?,
        Value::Text(text) => Cell::Text(text.clone()),
        Value::Timestamp(t) => Cell::Int(t.and_utc().timestamp_micros()),
        Value::Timestamptz(t) => Cell::Int(t.timestamp_micros()),
        Value::Array(values, _) => Cell::List(values.iter().map(cell).collect::<Result<_, _>>()?),
        Value::Bytes(_) | Value::Date(_) | Value::Time(_) | Value::Interval { .. } => {
            return Err(PgError::unsupported(
                "parameters of this type are not supported in queries of the system catalogs",
            ));
        }
    })
}

/// Whether `sql` reads the system catalogs or calls their functions, and is answered by the
/// endpoint's evaluator rather than by Lakeserve.
pub(crate) fn is_catalog_query(sql: &str) -> bool {
    if names_catalog(sql) {
        return true;
    }
    let Ok(query) = query::parse(sql) else {
        return false;
    };
    let mut found = false;
    query::references(&query, &mut |reference| {
        found |= match reference {
            Reference::Relation(parts) => match parts.as_slice() {
                [name] => table_spec("pg_catalog", name).is_some(),
                [.., schema, name] => {
                    matches!(schema.as_str(), "pg_catalog" | "information_schema")
                        && table_spec(schema, name).is_some()
                }
                [] => false,
            },
            Reference::Function(parts) => match parts.as_slice() {
                [.., schema, _] if schema == "pg_catalog" => true,
                [.., name] => {
                    name.starts_with("pg_")
                        || FUNCTIONS.contains(&name.as_str())
                        || function_type(name).is_some()
                }
                [] => false,
            },
        };
    });
    found
}

/// Whether the words of `sql` name the catalogs, as a query that the parser does not read
/// is told apart.
fn names_catalog(sql: &str) -> bool {
    let Ok(tokens) = significant(sql) else {
        return false;
    };
    let starts_as_query = tokens
        .first()
        .is_some_and(|t| t.is("select") || t.is("with"));
    if !starts_as_query {
        return false;
    }
    tokens.iter().enumerate().any(|(i, t)| {
        if t.kind != Kind::Word {
            return false;
        }
        let word = t.text.to_ascii_lowercase();
        let called = tokens.get(i + 1).is_some_and(|n| n.kind == Kind::LeftParen);
        word == "pg_catalog"
            || word == "information_schema"
            || (word.starts_with("pg_") && (called || table_spec("pg_catalog", &word).is_some()))
            || (called && FUNCTIONS.contains(&word.as_str()))
            || matches!(
                word.as_str(),
                "current_user" | "session_user" | "current_role"
            )
            || (word == "user" && tokens.len() == 2)
    })
}

/// Functions of PostgreSQL's that a catalog query calls, besides those starting `pg_`.
const FUNCTIONS: &[&str] = &[
    "version",
    "current_database",
    "current_schema",
    "current_schemas",
    "current_setting",
    "set_config",
    "txid_current",
    "obj_description",
    "col_description",
    "shobj_description",
    "format_type",
    "has_table_privilege",
    "has_schema_privilege",
    "has_database_privilege",
    "has_column_privilege",
    "has_any_column_privilege",
    "has_function_privilege",
    "has_sequence_privilege",
    "to_regclass",
    "to_regtype",
    "quote_ident",
    "format",
    "parse_ident",
    "inet_server_addr",
    "inet_server_port",
    "inet_client_addr",
    "getpgusername",
];

/// The most rows of a batch of a catalog query's result.
const BATCH_ROWS: usize = 8192;

/// The rows of a result, each value written as its column's type.
fn output_rows(
    rows: Vec<Row>,
    columns: &[(String, Ty)],
    source: &CatalogSource<'_>,
    interrupt: &Interrupt,
) -> Result<Vec<Row>, PgError> {
    let mut out = Vec::with_capacity(rows.len());
    for (i, row) in rows.into_iter().enumerate() {
        if i % 1024 == 0 {
            interrupt.check()?;
        }
        out.push(
            row.into_iter()
                .zip(columns)
                .map(|(cell, (_, t))| query::output_cell(cell, *t, source))
                .collect::<Result<Row, PgError>>()?,
        );
    }
    Ok(out)
}

/// A catalog query, bound: its result and parameters are known, and running it reads what it
/// selects of the session's catalog.
pub(crate) struct CatalogQuery<'a> {
    /// The query, boxed before it is bound, as binding knows its parts by their addresses.
    query: Box<Query>,
    bound: Bound,
    ctx: SessionContext,
    session: CatalogSession,
    oids: &'a Mutex<Oids>,
    /// The table and column number of each column of the result that reads a catalog table's.
    origins: Option<Vec<Option<(u32, i16)>>>,
}

/// Binds `sql`, a catalog query with parameters of the types `given` (0 where the client gave
/// none): `None` if it reads a relation that is not a catalog table, which makes it a query of
/// Lakeserve's.
pub(crate) fn plan<'a>(
    sql: &str,
    ctx: &SessionContext,
    session: CatalogSession,
    oids: &'a Mutex<Oids>,
    given: &[u32],
) -> Result<Option<CatalogQuery<'a>>, PgError> {
    let query = Box::new(query::parse(sql)?);
    let data = CatalogData::default();
    let interrupt = Interrupt {
        token: CancellationToken::new(),
        deadline: None,
    };
    let names = HashSet::new();
    let source = CatalogSource {
        data: &data,
        session: &session,
        oids,
        interrupt: &interrupt,
        names: &names,
        needs: RefCell::new(Vec::new()),
        needed: RefCell::new(HashSet::new()),
        sleeps: RefCell::new(0),
    };
    let Some(bound) = query::bind(&query, &source, given)? else {
        return Ok(None);
    };
    let origins = origins::tables(&query).and_then(|names| {
        let tables = names.iter().map(system_table).collect::<Option<Vec<_>>>()?;
        origins::origins(&query, &tables, bound.columns.len())
    });
    Ok(Some(CatalogQuery {
        query,
        bound,
        ctx: ctx.clone(),
        session,
        oids,
        origins,
    }))
}

impl CatalogQuery<'_> {
    /// The types of the query's parameters.
    pub fn parameter_types(&self) -> Vec<u32> {
        self.bound.params.clone()
    }

    /// The columns of the query's result, which binding tells without reading the catalog.
    pub fn describe(&self) -> SchemaRef {
        self.schema()
    }

    fn schema(&self) -> SchemaRef {
        let schema = schema(&self.bound.columns);
        match &self.origins {
            Some(found) => origins::with_origins(&schema, found),
            None => schema,
        }
    }

    /// Runs the query with `params`, reading what it selects of the catalog, until `interrupt`
    /// stops it.
    pub async fn run(
        &self,
        params: &[Value],
        interrupt: Interrupt,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), PgError> {
        let params: Vec<Cell> = params.iter().map(cell).collect::<Result<_, _>>()?;
        let schema = self.schema();
        let mut data = CatalogData::default();
        let mut previous: Vec<Need> = Vec::new();
        for _ in 0..MAX_PASSES {
            interrupt.check()?;
            let source = CatalogSource {
                data: &data,
                session: &self.session,
                oids: self.oids,
                interrupt: &interrupt,
                names: &self.bound.names,
                needs: RefCell::new(Vec::new()),
                needed: RefCell::new(HashSet::new()),
                sleeps: RefCell::new(0),
            };
            // The values of the result are written as their types in the pass, as writing
            // an OID as a name may need what the catalog has not read yet.
            let result = query::run(&self.query, &self.bound, &source, &params)
                .and_then(|rows| output_rows(rows, &self.bound.columns, &source, &interrupt));
            let needs = source.needs.take();
            // An evaluation that read all it needed is the query's result; so is one that
            // needs only what reading the catalog could not give it.
            if needs.is_empty() || needs == previous {
                let rows = result?;
                let mut batches = Vec::new();
                for chunk in rows.chunks(BATCH_ROWS) {
                    interrupt.check()?;
                    batches.push(batch(&schema, chunk)?);
                }
                if batches.is_empty() {
                    batches.push(batch(&schema, &[])?);
                }
                return Ok((schema, batches));
            }
            if let Err(error) = &result
                && error.code == code::QUERY_CANCELED
            {
                return result.map(|_| (Arc::clone(&schema), vec![]));
            }
            load(
                &mut data,
                needs.clone(),
                &self.ctx,
                &self.session,
                self.oids,
                &interrupt,
            )
            .await?;
            previous = needs;
        }
        Err(PgError::new(
            code::INSUFFICIENT_RESOURCES,
            "the query needs too many reads of the catalog",
        ))
    }
}

/// A template pattern of `to_char`, and what it writes.
type Pattern<'a> = (&'static str, &'a dyn Fn(&str) -> String);

/// `to_char` of a `timestamp`, or of a `timestamptz` shown in `zone`, with PostgreSQL's
/// template patterns for dates and times; other characters are copied.
fn to_char_timestamp(
    micros: i64,
    zone: Option<chrono_tz::Tz>,
    format: &str,
) -> Result<String, PgError> {
    use chrono::{Datelike, Offset, TimeZone, Timelike};
    use chrono_tz::OffsetName;
    let utc = chrono::DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| PgError::new(code::DATETIME_FIELD_OVERFLOW, "timestamp out of range"))?;
    let (t, offset, abbreviation) = match zone {
        Some(zone) => {
            let local = zone.from_utc_datetime(&utc.naive_utc());
            let offset = local.offset().fix().local_minus_utc();
            let abbreviation = local.offset().abbreviation().map(str::to_string);
            (local.naive_local(), Some(offset), abbreviation)
        }
        None => (utc.naive_utc(), None, None),
    };
    let numeric_offset = |offset: i32| {
        let sign = if offset < 0 { '-' } else { '+' };
        let (h, m) = (offset.abs() / 3600, offset.abs() % 3600 / 60);
        if m == 0 {
            format!("{sign}{h:02}")
        } else {
            format!("{sign}{h:02}:{m:02}")
        }
    };
    const MONTHS: [&str; 12] = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    const DAYS: [&str; 7] = [
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
    ];
    let cased = |name: &str, pattern: &str| -> String {
        if pattern.chars().all(|c| c.is_ascii_uppercase()) {
            name.to_uppercase()
        } else if pattern.chars().all(|c| c.is_ascii_lowercase()) {
            name.to_lowercase()
        } else {
            name.to_string()
        }
    };
    let mut out = String::new();
    let mut rest = format;
    let mut fill = true;
    while let Some(c) = rest.chars().next() {
        if c == '"' {
            let inner = &rest[1..];
            let end = inner.find('"').unwrap_or(inner.len());
            out.push_str(&inner[..end]);
            rest = inner.get(end + 1..).unwrap_or("");
            continue;
        }
        if rest.starts_with("FM") || rest.starts_with("fm") {
            fill = false;
            rest = &rest[2..];
            continue;
        }
        let number = |value: i64, width: usize| {
            if fill {
                format!("{value:0width$}")
            } else {
                value.to_string()
            }
        };
        let name = |name: String, width: usize| {
            if fill { format!("{name:width$}") } else { name }
        };
        let hour12 = i64::from(if t.hour() % 12 == 0 {
            12
        } else {
            t.hour() % 12
        });
        let patterns: &[Pattern<'_>] = &[
            ("HH24", &|_| number(i64::from(t.hour()), 2)),
            ("HH12", &|_| number(hour12, 2)),
            ("HH", &|_| number(hour12, 2)),
            ("MI", &|_| number(i64::from(t.minute()), 2)),
            ("SSSSS", &|_| {
                number(i64::from(t.num_seconds_from_midnight()), 1)
            }),
            ("SSSS", &|_| {
                number(i64::from(t.num_seconds_from_midnight()), 1)
            }),
            ("SS", &|_| number(i64::from(t.second()), 2)),
            ("MS", &|_| number(i64::from(t.nanosecond() / 1_000_000), 3)),
            ("US", &|_| number(i64::from(t.nanosecond() / 1_000), 6)),
            ("YYYY", &|_| number(i64::from(t.year()), 4)),
            ("YYY", &|_| number(i64::from(t.year() % 1000), 3)),
            ("YY", &|_| number(i64::from(t.year() % 100), 2)),
            ("MONTH", &|p| name(cased(MONTHS[t.month0() as usize], p), 9)),
            ("Month", &|p| name(cased(MONTHS[t.month0() as usize], p), 9)),
            ("month", &|p| name(cased(MONTHS[t.month0() as usize], p), 9)),
            ("MON", &|p| cased(&MONTHS[t.month0() as usize][..3], p)),
            ("Mon", &|p| cased(&MONTHS[t.month0() as usize][..3], p)),
            ("mon", &|p| cased(&MONTHS[t.month0() as usize][..3], p)),
            ("MM", &|_| number(i64::from(t.month()), 2)),
            ("DAY", &|p| {
                name(
                    cased(DAYS[t.weekday().num_days_from_sunday() as usize], p),
                    9,
                )
            }),
            ("Day", &|p| {
                name(
                    cased(DAYS[t.weekday().num_days_from_sunday() as usize], p),
                    9,
                )
            }),
            ("day", &|p| {
                name(
                    cased(DAYS[t.weekday().num_days_from_sunday() as usize], p),
                    9,
                )
            }),
            ("DY", &|p| {
                cased(&DAYS[t.weekday().num_days_from_sunday() as usize][..3], p)
            }),
            ("Dy", &|p| {
                cased(&DAYS[t.weekday().num_days_from_sunday() as usize][..3], p)
            }),
            ("dy", &|p| {
                cased(&DAYS[t.weekday().num_days_from_sunday() as usize][..3], p)
            }),
            ("DDD", &|_| number(i64::from(t.ordinal()), 3)),
            ("DD", &|_| number(i64::from(t.day()), 2)),
            ("D", &|_| {
                number(i64::from(t.weekday().number_from_sunday()), 1)
            }),
            ("AM", &|_| {
                if t.hour() < 12 { "AM" } else { "PM" }.to_string()
            }),
            ("PM", &|_| {
                if t.hour() < 12 { "AM" } else { "PM" }.to_string()
            }),
            ("am", &|_| {
                if t.hour() < 12 { "am" } else { "pm" }.to_string()
            }),
            ("pm", &|_| {
                if t.hour() < 12 { "am" } else { "pm" }.to_string()
            }),
            ("TZH", &|_| {
                let offset = offset.unwrap_or(0);
                format!(
                    "{}{:02}",
                    if offset < 0 { '-' } else { '+' },
                    offset.abs() / 3600
                )
            }),
            ("TZM", &|_| {
                format!("{:02}", offset.unwrap_or(0).abs() % 3600 / 60)
            }),
            ("TZ", &|_| match (&abbreviation, offset) {
                (Some(a), _) => a.to_uppercase(),
                (None, Some(o)) => numeric_offset(o),
                (None, None) => String::new(),
            }),
            ("tz", &|_| match (&abbreviation, offset) {
                (Some(a), _) => a.to_lowercase(),
                (None, Some(o)) => numeric_offset(o),
                (None, None) => String::new(),
            }),
            ("OF", &|_| offset.map(numeric_offset).unwrap_or_default()),
        ];
        match patterns.iter().find(|(p, _)| rest.starts_with(p)) {
            Some((pattern, render)) => {
                out.push_str(&render(pattern));
                rest = &rest[pattern.len()..];
                fill = true;
            }
            None => {
                let skip = if c == '\\' && rest.len() > 1 { 1 } else { 0 };
                let next = rest[skip..].chars().next().unwrap_or(c);
                out.push(next);
                rest = &rest[skip + next.len_utf8()..];
            }
        }
    }
    Ok(out)
}

/// The SQL name of the type `oid` with `modifier`, as `format_type` gives it: of the types of
/// Lakeserve's columns, and of the catalog's own, as `pg_node_tree` and `int2vector`.
fn format_type(oid: u32, modifier: i32) -> String {
    match oid {
        ty::INT2VECTOR => return "int2vector".to_string(),
        ty::OIDVECTOR => return "oidvector".to_string(),
        ty::UNKNOWN => return "unknown".to_string(),
        _ => {}
    }
    let name = type_sql_name(oid, modifier);
    if name != "unknown" {
        return name;
    }
    match pg_type(oid) {
        Some(t) if t.category == 'A' && t.elem != 0 => format!("{}[]", format_type(t.elem, -1)),
        Some(t) => t.name.to_string(),
        None => "???".to_string(),
    }
}

/// The catalog table that `name` names, as a catalog query reads it.
fn system_table(name: &origins::TableName) -> Option<origins::Table> {
    let (schema, table) = match name.parts.as_slice() {
        [table] => ("pg_catalog", table.as_str()),
        [schema, table] => (schema.as_str(), table.as_str()),
        _ => return None,
    };
    let (oid, ..) = system_relation_named(schema, table)?;
    let spec = table_spec(schema, table)?;
    Some(origins::Table {
        oid: *oid,
        name: name.alias.clone().unwrap_or_else(|| table.to_string()),
        schema: name
            .alias
            .is_none()
            .then(|| name.parts.first().cloned())
            .flatten()
            .filter(|_| name.parts.len() == 2),
        columns: columns(spec).into_iter().map(|(c, _)| c).collect(),
    })
}

/// `schema`, the result of `sql`, a query of Lakeserve's tables, with the table and column
/// number of each column that reads a column of a table as its metadata, as a
/// `RowDescription` tells them. The tables are those the session's catalog has now, with
/// the OIDs that the catalog queries give them.
pub(crate) async fn with_table_origins(
    sql: &str,
    schema: SchemaRef,
    ctx: &SessionContext,
    oids: &Mutex<Oids>,
) -> SchemaRef {
    let Ok(query) = query::parse(sql) else {
        return schema;
    };
    let Some(names) = origins::tables(&query) else {
        return schema;
    };
    let Some(tables) = user_tables(&names, ctx, oids).await else {
        return schema;
    };
    match origins::origins(&query, &tables, schema.fields().len()) {
        Some(found) => origins::with_origins(&schema, &found),
        None => schema,
    }
}

/// The tables of Lakeserve's catalog that `names` name, as a query of Lakeserve's reads them:
/// `None` unless each is a table or view.
async fn user_tables(
    names: &[origins::TableName],
    ctx: &SessionContext,
    oids: &Mutex<Oids>,
) -> Option<Vec<origins::Table>> {
    let manager = ctx.extension::<CatalogManager>().ok()?;
    let current: Vec<String> = Vec::<Arc<str>>::from(manager.default_database().ok()?)
        .iter()
        .map(|s| s.to_string())
        .collect();
    let default_catalog = manager.default_catalog().ok()?.to_string();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let path = match name.parts.as_slice() {
            [table] => vec![table.clone()],
            [schema, table] if schema == PUBLIC => {
                let mut path = current.clone();
                path.push(table.clone());
                path
            }
            [schema, table] if schema != "pg_catalog" && schema != "information_schema" => {
                vec![schema.clone(), table.clone()]
            }
            _ => return None,
        };
        let status = manager.get_table_or_view(&path).await.ok()?;
        let columns = match &status.kind {
            TableKind::Table { columns, .. }
            | TableKind::View { columns, .. }
            | TableKind::TemporaryView { columns, .. }
            | TableKind::GlobalTemporaryView { columns, .. } => {
                columns.iter().map(|c| c.name.clone()).collect()
            }
        };
        let key = if is_temporary(&status.kind) {
            ObjectKey::TempRelation {
                name: status.name.clone(),
            }
        } else {
            ObjectKey::Relation {
                catalog: status
                    .catalog
                    .clone()
                    .unwrap_or_else(|| default_catalog.clone()),
                database: if status.database.is_empty() {
                    path[..path.len() - 1].to_vec()
                } else {
                    status.database.clone()
                },
                name: status.name.clone(),
            }
        };
        let oid = oids.lock().unwrap_or_else(PoisonError::into_inner).of(key);
        out.push(origins::Table {
            oid,
            name: name
                .alias
                .clone()
                .or_else(|| name.parts.last().cloned())
                .unwrap_or_default(),
            schema: if name.alias.is_none() && name.parts.len() == 2 {
                name.parts.first().cloned()
            } else {
                None
            },
            columns,
        });
    }
    Some(out)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn catalog_queries_are_told_apart() {
        assert!(is_catalog_query("SELECT version()"));
        assert!(is_catalog_query(
            "SELECT n.nspname FROM pg_catalog.pg_namespace n"
        ));
        assert!(is_catalog_query("select * from information_schema.tables"));
        assert!(is_catalog_query("SELECT current_user"));
        assert!(!is_catalog_query("SELECT * FROM users"));
        assert!(!is_catalog_query("INSERT INTO t SELECT version()"));
        assert!(!is_catalog_query("SELECT 'pg_class' AS x"));
        assert!(is_catalog_query("SELECT format('%I', 'a b')"));
    }

    #[test]
    fn quoted_catalog_names_are_catalog_queries() {
        assert!(is_catalog_query(
            r#"SELECT typname FROM "pg_catalog"."pg_type""#
        ));
        assert!(is_catalog_query(r#"SELECT * FROM "pg_class""#));
        assert!(!is_catalog_query(r#"SELECT * FROM "users""#));
    }

    #[test]
    fn every_catalog_schema_parses() {
        for name in [
            "pg_class",
            "pg_attribute",
            "pg_type",
            "pg_namespace",
            "pg_index",
            "pg_constraint",
            "pg_proc",
            "pg_roles",
        ] {
            let spec = table_spec("pg_catalog", name).unwrap_or_default();
            assert!(columns(spec).len() > 2, "{name}");
        }
        for name in ["tables", "columns", "schemata", "views"] {
            assert!(table_spec("information_schema", name).is_some(), "{name}");
        }
    }

    #[test]
    fn every_system_relation_has_a_schema() {
        for (oid, schema, name, _) in SYSTEM_RELATIONS {
            assert!(*oid < FIRST_OID, "{schema}.{name}");
            assert!(table_spec(schema, name).is_some(), "{schema}.{name}");
        }
        assert_eq!(
            system_relation_named("pg_catalog", "pg_class").unwrap().0,
            1259
        );
        assert_eq!(
            system_relation_named("pg_catalog", "pg_type").unwrap().0,
            1247
        );
    }

    fn session() -> CatalogSession {
        CatalogSession {
            database: "default".to_string(),
            user: "tester".to_string(),
            pid: 7,
            settings: vec![("bytea_output", "hex".to_string(), "")],
            application_name: String::new(),
            started: 0,
            signal: None,
        }
    }

    /// A catalog that has read its schemas, `public` alone, and nothing of its tables.
    fn catalog(oids: &Mutex<Oids>) -> CatalogData {
        let mut oids = oids.lock().unwrap();
        let key = |catalog: &str| ObjectKey::Namespace {
            catalog: catalog.to_string(),
            database: vec!["default".to_string()],
        };
        let namespace = Namespace {
            oid: oids.of(key("local")),
            name: PUBLIC.to_string(),
            catalog: "local".to_string(),
            database: vec!["default".to_string()],
            database_oid: oids.of(ObjectKey::Database {
                catalog: "local".to_string(),
                database: vec!["default".to_string()],
            }),
            database_name: "default".to_string(),
            comment: None,
        };
        CatalogData {
            namespaces: Some(vec![namespace]),
            ..CatalogData::default()
        }
    }

    /// What evaluating `sql` over `data` needs of the catalog that `data` has not read.
    fn needs(
        sql: &str,
        data: &CatalogData,
        oids: &Mutex<Oids>,
        interrupt: &Interrupt,
    ) -> Result<Vec<Need>, PgError> {
        let session = session();
        let query = query::parse(sql)?;
        let names = HashSet::new();
        let binding = CatalogSource {
            data,
            session: &session,
            oids,
            interrupt,
            names: &names,
            needs: RefCell::new(Vec::new()),
            needed: RefCell::new(HashSet::new()),
            sleeps: RefCell::new(0),
        };
        let bound = query::bind(&query, &binding, &[])?.unwrap();
        let source = CatalogSource {
            names: &bound.names,
            ..binding
        };
        // An evaluation that needs what it has not read may fail for it, as a name that is
        // not found; it is evaluated again once it has read it.
        let result = query::run(&query, &bound, &source, &[]);
        let needs = source.needs.take();
        if needs.is_empty()
            || result
                .as_ref()
                .is_err_and(|e| e.code == code::QUERY_CANCELED)
        {
            result?;
        }
        Ok(needs)
    }

    #[test]
    fn queries_read_only_what_they_select_of_the_catalog() {
        let oids = Mutex::new(Oids::default());
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: None,
        };
        let empty = CatalogData::default();
        // A query of no catalog relation reads nothing of the catalog.
        assert_eq!(
            needs(
                "SELECT version(), current_database()",
                &empty,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![]
        );
        assert_eq!(
            needs(
                "SELECT typname FROM pg_type WHERE oid = 23",
                &empty,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![]
        );
        let data = catalog(&oids);
        let public = data.namespaces.as_ref().unwrap()[0].oid;
        // A table selected by name is looked up alone, not by listing its schema.
        for sql in [
            "SELECT relname FROM pg_class WHERE oid = 'orders'::regclass",
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname = 'orders' AND n.nspname = 'public'",
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 'orders'",
        ] {
            assert_eq!(
                needs(sql, &data, &oids, &interrupt).unwrap(),
                vec![Need::Lookup(public, "orders".to_string())],
                "{sql}"
            );
        }
        // Listing the tables of a schema reads their names, not each table.
        assert_eq!(
            needs(
                "SELECT relname FROM pg_class WHERE relkind = 'r'",
                &data,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![Need::List(public)]
        );
        // Lakeserve has no foreign keys, which a query of them tells without reading a table.
        assert_eq!(
            needs(
                "SELECT conname FROM pg_constraint WHERE contype = 'f'",
                &data,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![]
        );
        // pgjdbc's getExportedKeys reads the table it is asked of, and no other.
        assert_eq!(
            needs(
                "SELECT fkc.relname, fka.attname, pos.n FROM pg_catalog.pg_namespace pkn, \
                 pg_catalog.pg_class pkc, pg_catalog.pg_attribute pka, \
                 pg_catalog.pg_namespace fkn, pg_catalog.pg_class fkc, \
                 pg_catalog.pg_attribute fka, pg_catalog.pg_constraint con, \
                 pg_catalog.generate_series(1, 32) pos(n), pg_catalog.pg_class pkic \
                 WHERE pkn.oid = pkc.relnamespace AND pkc.oid = pka.attrelid \
                 AND pka.attnum = con.confkey[pos.n] AND con.confrelid = pkc.oid \
                 AND fkn.oid = fkc.relnamespace AND fkc.oid = fka.attrelid \
                 AND fka.attnum = con.conkey[pos.n] AND con.conrelid = fkc.oid \
                 AND con.contype = 'f' AND (pkic.relkind = 'i' OR pkic.relkind = 'I') \
                 AND pkic.oid = con.conindid AND pkn.nspname = E'public' \
                 AND pkc.relname = E'orders' ORDER BY fkn.nspname, fkc.relname, con.conname, pos.n",
                &data,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![Need::Lookup(public, "orders".to_string())]
        );
    }

    /// What evaluating `sql` over `data` returns, once `data` has all it needs.
    fn rows_of(sql: &str, data: &CatalogData, oids: &Mutex<Oids>) -> Vec<Row> {
        let session = session();
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: None,
        };
        let query = query::parse(sql).unwrap();
        let names = HashSet::new();
        let binding = CatalogSource {
            data,
            session: &session,
            oids,
            interrupt: &interrupt,
            names: &names,
            needs: RefCell::new(Vec::new()),
            needed: RefCell::new(HashSet::new()),
            sleeps: RefCell::new(0),
        };
        let bound = query::bind(&query, &binding, &[]).unwrap().unwrap();
        let source = CatalogSource {
            names: &bound.names,
            ..binding
        };
        let rows = query::run(&query, &bound, &source, &[]).unwrap();
        assert_eq!(source.needs.take(), vec![], "{sql}");
        rows.into_iter()
            .map(|row| {
                row.into_iter()
                    .zip(&bound.columns)
                    .map(|(cell, (_, t))| query::output_cell(cell, *t, &source).unwrap())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn defaults_and_comments_are_described() {
        let oids = Mutex::new(Oids::default());
        let mut data = catalog(&oids);
        let public = data.namespaces.as_ref().unwrap()[0].oid;
        let column = |name: &str, default: Option<&str>, comment: Option<&str>| TableColumnStatus {
            name: name.to_string(),
            data_type: DataType::Int32,
            type_metadata: Default::default(),
            nullable: true,
            comment: comment.map(str::to_string),
            default: default.map(str::to_string),
            generated_always_as: None,
            identity: None,
            is_partition: false,
            is_bucket: false,
            is_cluster: false,
        };
        let oid = oids.lock().unwrap().of(ObjectKey::Relation {
            catalog: "local".to_string(),
            database: vec!["default".to_string()],
            name: "sample".to_string(),
        });
        data.insert(Relation {
            oid,
            namespace: public,
            name: "sample".to_string(),
            kind: RelKind::Table,
            catalog: "local".to_string(),
            database: vec!["default".to_string()],
            columns: vec![
                column("id", None, None),
                column("v", Some("42"), Some("nm")),
            ],
            comment: Some("a table".to_string()),
            definition: None,
            keys: vec![],
            detailed: true,
        });
        data.listed.insert(public);
        // SQLAlchemy's and pgjdbc's columns of a table.
        let rows = rows_of(
            "SELECT a.attname, pg_catalog.pg_get_expr(d.adbin, d.adrelid), a.atthasdef, \
             pg_catalog.col_description(a.attrelid, a.attnum), \
             pg_catalog.obj_description(a.attrelid, 'pg_class') \
             FROM pg_catalog.pg_attribute a \
             LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
             WHERE a.attrelid = 'sample'::regclass AND a.attnum > 0 ORDER BY a.attnum",
            &data,
            &oids,
        );
        let text = |v: &str| Cell::Text(v.to_string());
        assert_eq!(
            rows,
            vec![
                vec![
                    text("id"),
                    Cell::Null,
                    Cell::Bool(false),
                    Cell::Null,
                    text("a table")
                ],
                vec![
                    text("v"),
                    text("42"),
                    Cell::Bool(true),
                    text("nm"),
                    text("a table")
                ],
            ]
        );
    }

    #[test]
    fn a_canceled_catalog_query_stops() {
        let oids = Mutex::new(Oids::default());
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: None,
        };
        interrupt.token.cancel();
        let data = catalog(&oids);
        let error = needs("SELECT relname FROM pg_class", &data, &oids, &interrupt).unwrap_err();
        assert_eq!(error.code, code::QUERY_CANCELED);
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: Some(Instant::now()),
        };
        let error = needs("SELECT relname FROM pg_class", &data, &oids, &interrupt).unwrap_err();
        assert_eq!(error.code, "57014");
    }

    #[test]
    fn results_are_sent_as_their_types() {
        let schema = schema(&[
            ("n".to_string(), ty::NAME),
            ("o".to_string(), ty::OID_ARRAY),
            ("k".to_string(), ty::INT2VECTOR),
            ("r".to_string(), ty::REGPROC),
        ]);
        assert_eq!(pg_type_of(schema.field(0)).0, 19);
        assert_eq!(pg_type_of(schema.field(1)).0, 1028);
        assert_eq!(pg_type_of(schema.field(2)).0, 1005);
        assert_eq!(pg_type_of(schema.field(3)).0, oid::TEXT);
    }

    #[test]
    fn tables_named_in_every_schema_are_read_by_their_schema() {
        let oids = Mutex::new(Oids::default());
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: None,
        };
        let mut data = catalog(&oids);
        let public = data.namespaces.as_ref().unwrap()[0].oid;
        let other = {
            let mut oids = oids.lock().unwrap();
            let database = vec!["other".to_string()];
            Namespace {
                oid: oids.of(ObjectKey::Namespace {
                    catalog: "local".to_string(),
                    database: database.clone(),
                }),
                name: "other".to_string(),
                catalog: "local".to_string(),
                database: database.clone(),
                database_oid: oids.of(ObjectKey::Database {
                    catalog: "local".to_string(),
                    database,
                }),
                database_name: "other".to_string(),
                comment: None,
            }
        };
        let other_oid = other.oid;
        data.namespaces.as_mut().unwrap().push(other);
        // SQLAlchemy's tables of one schema: the schema selects where the names are looked up.
        assert_eq!(
            needs(
                "SELECT pg_catalog.pg_class.oid, pg_catalog.pg_class.relname \
                 FROM pg_catalog.pg_class JOIN pg_catalog.pg_namespace \
                 ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace \
                 WHERE pg_catalog.pg_class.relkind = ANY (ARRAY['r', 'p', 'f']) \
                 AND pg_catalog.pg_namespace.nspname = 'other' \
                 AND pg_catalog.pg_class.relname IN ('a', 'b')",
                &data,
                &oids,
                &interrupt
            )
            .unwrap(),
            vec![
                Need::Lookup(other_oid, "a".to_string()),
                Need::Lookup(other_oid, "b".to_string())
            ]
        );
        // Names that would be looked up in more places than a query may read tables are read
        // by listing the schemas, and an index name of many parts names no table per part.
        let names: Vec<String> = (0..MAX_DETAILS / 2 + 1)
            .map(|i| format!("'t{i}'"))
            .collect();
        let sql = format!(
            "SELECT relname FROM pg_class WHERE relname IN ({})",
            names.join(", ")
        );
        assert_eq!(
            needs(&sql, &data, &oids, &interrupt).unwrap(),
            vec![Need::List(public), Need::List(other_oid)]
        );
        // Each name of an index, `<table>_<columns>_key`, names a table per part.
        let names: Vec<String> = (0..200)
            .map(|i| format!("'{i}{}_key'", "_a".repeat(28)))
            .collect();
        let sql = format!(
            "SELECT relname FROM pg_class WHERE relname IN ({})",
            names.join(", ")
        );
        let needed = needs(&sql, &data, &oids, &interrupt).unwrap();
        assert_eq!(needed[..2], [Need::List(public), Need::List(other_oid)]);
        assert!(needed.len() <= 2 + 2 * names.len(), "{}", needed.len());
    }

    #[test]
    fn functions_of_the_catalog_check_the_types_of_their_arguments() {
        let oids = Mutex::new(Oids::default());
        let interrupt = Interrupt {
            token: CancellationToken::new(),
            deadline: None,
        };
        let data = catalog(&oids);
        let session = session();
        let names = HashSet::new();
        let source = CatalogSource {
            data: &data,
            session: &session,
            oids: &oids,
            interrupt: &interrupt,
            names: &names,
            needs: RefCell::new(Vec::new()),
            needed: RefCell::new(HashSet::new()),
            sleeps: RefCell::new(0),
        };
        let bind = |sql: &str| query::bind(&query::parse(sql).unwrap(), &source, &[]);
        for sql in [
            "SELECT pg_get_userbyid('test'::text)",
            "SELECT format_type(23, true)",
            "SELECT col_description('x'::text, 1)",
            "SELECT pg_table_is_visible(now())",
        ] {
            assert_eq!(
                bind(sql).err().map(|e| e.code),
                Some(code::UNDEFINED_FUNCTION),
                "{sql}"
            );
        }
        for sql in [
            "SELECT pg_get_userbyid(10)",
            "SELECT pg_get_userbyid('10')",
            "SELECT format_type(23::oid, -1::int2)",
            "SELECT has_table_privilege('public.t', 'SELECT')",
            "SELECT has_table_privilege(1259::oid, 'SELECT')",
            "SELECT pg_size_pretty(10::bigint), pg_size_pretty(10::numeric)",
        ] {
            assert!(bind(sql).is_ok(), "{sql}");
        }
        // An untyped parameter takes the type of the overload it calls.
        let params = |sql: &str| bind(sql).unwrap().unwrap().params;
        assert_eq!(params("SELECT pg_get_userbyid($1)"), vec![ty::OID]);
        assert_eq!(
            params("SELECT format_type($1, $2)"),
            vec![ty::OID, ty::INT4]
        );
        assert_eq!(params("SELECT pg_get_viewdef($1)"), vec![ty::TEXT]);
        assert_eq!(
            params("SELECT current_setting($1, $2)"),
            vec![ty::TEXT, ty::BOOL]
        );
    }

    #[test]
    fn types_and_functions_are_postgresqls() {
        let int4 = pg_type(23).unwrap();
        assert_eq!(pg_proc(int4.receive).unwrap().1, "int4recv");
        let array = pg_type(1007).unwrap();
        assert_eq!(array.receive, 2400);
        assert_eq!(pg_proc(2400).unwrap().1, "array_recv");
    }

    #[test]
    fn oids_are_stable_and_distinct() {
        let key = |name: &str| ObjectKey::Relation {
            catalog: "local".to_string(),
            database: vec!["shop".to_string()],
            name: name.to_string(),
        };
        let (mut first, mut second) = (Oids::default(), Oids::default());
        let a = first.of(key("a"));
        let b = first.of(key("b"));
        // Another registry meeting them in another order gives each the same OID.
        assert_eq!(second.of(key("b")), b);
        assert_eq!(second.of(key("a")), a);
        assert_ne!(a, b);
        assert!((FIRST_OID..=i32::MAX as u32).contains(&a));
        // The OIDs of a table and of a temporary view of its name differ.
        assert_ne!(
            first.of(ObjectKey::TempRelation {
                name: "a".to_string()
            }),
            a
        );
        // An object whose OID another already has takes the next one free.
        let mut taken = Oids::default();
        taken.by_oid.insert(a, key("other"));
        assert_eq!(taken.of(key("a")), a + 1);
        assert_eq!(taken.key(a + 1), Some(&key("a")));
        assert_eq!(taken.of(key("a")), a + 1);
    }

    #[test]
    fn to_char_writes_postgresql_s_template_patterns() {
        // 2024-07-04 12:05:06.123456 UTC.
        let micros = 1_720_094_706_123_456;
        let new_york = Some(chrono_tz::America::New_York);
        assert_eq!(
            to_char_timestamp(micros, new_york, "YYYY-MM-DD HH24:MI:SS TZ").unwrap(),
            "2024-07-04 08:05:06 EDT"
        );
        assert_eq!(
            to_char_timestamp(micros, new_york, "HH12:MI AM tz OF MS US").unwrap(),
            "08:05 AM edt -04 123 123456"
        );
        assert_eq!(
            to_char_timestamp(micros, None, "Day DD Mon YYYY \"at\" HH24").unwrap(),
            "Thursday  04 Jul 2024 at 12"
        );
        assert_eq!(
            to_char_timestamp(
                micros,
                Some(chrono_tz::Asia::Kolkata),
                "FMDD FMMonth TZH:TZM"
            )
            .unwrap(),
            "4 July +05:30"
        );
    }

    #[test]
    fn format_type_names_the_catalog_s_own_types() {
        assert_eq!(format_type(194, -1), "pg_node_tree");
        assert_eq!(format_type(28, -1), "xid");
        assert_eq!(format_type(ty::INT2VECTOR, -1), "int2vector");
        assert_eq!(format_type(2211, -1), "regtype[]");
        assert_eq!(format_type(ty::INT4, -1), "integer");
        assert_eq!(format_type(999_999, -1), "???");
    }
}
