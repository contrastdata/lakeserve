//! PostgreSQL's system catalogs, as clients read them on connecting and to list what a database
//! holds: `pg_catalog` and `information_schema` views of Lakeserve's catalog, with the functions
//! their queries call.
//!
//! Catalog queries are PostgreSQL SQL, which Lakeserve's Spark parser does not read: they run in
//! the endpoint's own evaluator ([`crate::query`]) over rows made at each query from what the
//! session's catalog holds. Columns of tables are read only for queries that list them.
//!
//! The session's database is the schema `public`, as clients and ORMs expect; the other
//! databases of its catalog are schemas of their own names.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, ListBuilder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder,
    UInt32Builder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common_datafusion::catalog::{TableColumnStatus, TableKind};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use sqlparser::ast::Query;

use crate::error::PgError;
use crate::lexer::{Kind, significant};
use crate::query::{self, Cell, Source, Table};
use crate::session::SERVER_VERSION;
use crate::types::{
    PG_TYPE_KEY, TYPES, Value, numeric_typmod_parts, oid, pg_type_of, type_info, type_sql_name,
};

/// The OID of the namespace `pg_catalog`.
const PG_CATALOG_OID: u32 = 11;
/// The OID of the namespace `information_schema`.
const INFORMATION_SCHEMA_OID: u32 = 13_000;
/// The OID of the session's user.
const USER_OID: u32 = 10;
/// The first OID of the objects of Lakeserve's catalog, as PostgreSQL's first normal OID.
const FIRST_OID: u32 = 16_384;

/// The schema that stands for the session's database.
pub(crate) const PUBLIC: &str = "public";

/// The OIDs a connection gives the objects of its catalog, which stay the same for as long as
/// it is open, so that a client can look up a table by the OID an earlier query gave it.
#[derive(Default)]
pub(crate) struct Oids {
    by_name: HashMap<String, u32>,
    next: u32,
}

impl Oids {
    fn of(&mut self, key: String) -> u32 {
        if self.next == 0 {
            self.next = FIRST_OID;
        }
        *self.by_name.entry(key).or_insert_with(|| {
            let oid = self.next;
            self.next += 1;
            oid
        })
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
}

/// A table or view of Lakeserve's catalog.
#[derive(Clone)]
struct Relation {
    oid: u32,
    namespace: u32,
    schema: String,
    name: String,
    view: bool,
    columns: Vec<TableColumnStatus>,
    comment: Option<String>,
    definition: Option<String>,
}

/// What the session's catalog holds, as the catalog tables show it.
struct Snapshot {
    /// The schemas besides `pg_catalog` and `information_schema`, with their OIDs.
    namespaces: Vec<(u32, String)>,
    relations: Vec<Relation>,
    /// The databases of the session's catalog, as `pg_database` lists them.
    databases: Vec<(u32, String)>,
}

fn database_name(parts: &[impl AsRef<str>]) -> String {
    parts
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>()
        .join(".")
}

/// Reads what the catalog of `ctx` holds, with the columns of its tables if `columns`.
async fn snapshot(
    ctx: &SessionContext,
    session: &CatalogSession,
    oids: &Mutex<Oids>,
    columns: bool,
) -> std::result::Result<Snapshot, PgError> {
    let manager = ctx.extension::<CatalogManager>()?;
    let current: Vec<String> =
        Vec::<Arc<str>>::from(manager.default_database().map_err(PgError::internal)?)
            .iter()
            .map(|s| s.to_string())
            .collect();
    let empty: [&str; 0] = [];
    let databases = manager
        .list_databases(&empty, None)
        .await
        .map_err(PgError::internal)?;
    let mut namespaces = Vec::new();
    let mut database_rows = Vec::new();
    let mut relations = Vec::new();
    let mut listed = Vec::new();
    {
        let mut guard = oids.lock().unwrap_or_else(PoisonError::into_inner);
        for database in databases {
            let name = database_name(&database.database);
            let oid = guard.of(format!("database:{name}"));
            database_rows.push((oid, name.clone()));
            let schema = if database.database == current {
                PUBLIC.to_string()
            } else {
                name.clone()
            };
            let namespace = guard.of(format!("namespace:{schema}:{name}"));
            namespaces.push((namespace, schema.clone()));
            listed.push((database.database.clone(), schema, namespace));
        }
    }
    for (database, schema, namespace) in listed {
        let tables = match manager.list_tables_and_views(&database, None).await {
            Ok(tables) => tables,
            Err(_) => continue,
        };
        for table in tables {
            let temporary = matches!(
                table.kind,
                TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
            );
            // Temporary views belong to the session, whose schema is `public`.
            if temporary && schema != PUBLIC {
                continue;
            }
            let mut qualified = database.clone();
            qualified.push(table.name.clone());
            let (view, mut table_columns, comment, definition) = match &table.kind {
                TableKind::Table {
                    columns, comment, ..
                } => (false, columns.clone(), comment.clone(), None),
                TableKind::View {
                    definition,
                    columns,
                    comment,
                    ..
                } => (
                    true,
                    columns.clone(),
                    comment.clone(),
                    Some(definition.clone()),
                ),
                TableKind::TemporaryView {
                    columns, comment, ..
                }
                | TableKind::GlobalTemporaryView {
                    columns, comment, ..
                } => (true, columns.clone(), comment.clone(), None),
            };
            if columns
                && table_columns.is_empty()
                && !temporary
                && let Ok(status) = manager.get_table(&qualified).await
                && let TableKind::Table { columns, .. } | TableKind::View { columns, .. } =
                    status.kind
            {
                table_columns = columns;
            }
            let oid = oids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .of(format!(
                    "relation:{}.{}",
                    database_name(&database),
                    table.name
                ));
            relations.push(Relation {
                oid,
                namespace,
                schema: schema.clone(),
                name: table.name.clone(),
                view,
                columns: table_columns,
                comment,
                definition,
            });
        }
    }
    let _ = session;
    Ok(Snapshot {
        namespaces,
        relations,
        databases: database_rows,
    })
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

/// The columns of a catalog table written as `name type, ...`, where a type is `oid`, `name`,
/// `char`, `text`, `bool`, `int2`, `int4`, `int8`, `float4`, `timestamptz` or one of them with
/// `[]`.
fn columns(spec: &'static str) -> Vec<(String, &'static str)> {
    spec.split(',')
        .map(|column| {
            let column = column.trim();
            let (name, ty) = column.split_once(' ').unwrap_or((column, "text"));
            (name.to_string(), ty.trim())
        })
        .collect()
}

/// The Arrow type of a column of the type `ty`, and the PostgreSQL type that its Arrow type
/// alone does not tell.
fn column_type(ty: &str) -> (DataType, Option<&'static str>) {
    if let Some(element) = ty.strip_suffix("[]") {
        let element = if element == "int2" {
            DataType::Int16
        } else {
            DataType::Utf8
        };
        return (
            DataType::List(Arc::new(Field::new_list_field(element, true))),
            None,
        );
    }
    match ty {
        "oid" => (DataType::UInt32, Some("oid")),
        "name" => (DataType::Utf8, Some("name")),
        "char" => (DataType::Utf8, Some("char")),
        "bool" => (DataType::Boolean, None),
        "int2" => (DataType::Int16, None),
        "int4" => (DataType::Int32, None),
        "int8" => (DataType::Int64, None),
        "float4" => (DataType::Float32, None),
        "float8" => (DataType::Float64, None),
        "timestamptz" => (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            None,
        ),
        _ => (DataType::Utf8, None),
    }
}

/// `table` as Arrow.
fn batch(table: &Table) -> Result<(SchemaRef, RecordBatch)> {
    let fields = table
        .columns
        .iter()
        .map(|(name, ty)| {
            let (data_type, pg) = column_type(ty);
            let field = Field::new(name, data_type, true);
            match pg {
                Some(pg) => {
                    field.with_metadata(HashMap::from([(PG_TYPE_KEY.to_string(), pg.to_string())]))
                }
                None => field,
            }
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            column(
                field.data_type(),
                table
                    .rows
                    .iter()
                    .map(|row| row.get(i).unwrap_or(&Cell::Null)),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let options =
        datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(table.rows.len()));
    let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)?;
    Ok((schema, batch))
}

fn column<'a>(data_type: &DataType, cells: impl Iterator<Item = &'a Cell>) -> Result<ArrayRef> {
    macro_rules! build {
        ($builder:expr, $value:expr) => {{
            let mut builder = $builder;
            for cell in cells {
                match $value(cell) {
                    Some(value) => builder.append_value(value),
                    None => builder.append_null(),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        }};
    }
    Ok(match data_type {
        DataType::UInt32 => build!(UInt32Builder::new(), |c: &Cell| c
            .to_int()
            .map(|v| v as u32)),
        DataType::Int16 => build!(Int16Builder::new(), |c: &Cell| c.to_int().map(|v| v as i16)),
        DataType::Int32 => build!(Int32Builder::new(), |c: &Cell| c.to_int().map(|v| v as i32)),
        DataType::Int64 => build!(Int64Builder::new(), |c: &Cell| c.to_int()),
        DataType::Float32 => build!(Float32Builder::new(), |c: &Cell| match c {
            Cell::Float(v) => Some(*v as f32),
            other => other.to_int().map(|v| v as f32),
        }),
        DataType::Float64 => build!(Float64Builder::new(), |c: &Cell| match c {
            Cell::Float(v) => Some(*v),
            other => other.to_int().map(|v| v as f64),
        }),
        DataType::Boolean => build!(BooleanBuilder::new(), |c: &Cell| match c {
            Cell::Bool(v) => Some(*v),
            Cell::Text(t) => match t.as_str() {
                "t" | "true" => Some(true),
                "f" | "false" => Some(false),
                _ => None,
            },
            _ => None,
        }),
        DataType::Timestamp(_, _) => build!(
            TimestampMicrosecondBuilder::new().with_timezone("UTC"),
            |c: &Cell| c.to_int()
        ),
        DataType::List(element) if element.data_type() == &DataType::Int16 => {
            let mut builder = ListBuilder::new(Int16Builder::new());
            for cell in cells {
                match cell {
                    Cell::List(values) => {
                        for v in values {
                            builder.values().append_option(v.to_int().map(|v| v as i16));
                        }
                        builder.append(true);
                    }
                    _ => builder.append(false),
                }
            }
            Arc::new(builder.finish())
        }
        DataType::List(_) => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for cell in cells {
                match cell {
                    Cell::List(values) => {
                        for v in values {
                            builder.values().append_option(v.to_text());
                        }
                        builder.append(true);
                    }
                    _ => builder.append(false),
                }
            }
            Arc::new(builder.finish())
        }
        _ => build!(StringBuilder::new(), |c: &Cell| c.to_text()),
    })
}

/// The schemas of the catalog tables, by schema and name.
fn table_spec(schema: &str, name: &str) -> Option<&'static str> {
    Some(match (schema, name) {
        ("pg_catalog", "pg_namespace") => "oid oid, nspname name, nspowner oid, nspacl text[]",
        ("pg_catalog", "pg_class") => {
            "oid oid, relname name, relnamespace oid, reltype oid, reloftype oid, relowner oid, relam oid, relfilenode oid, reltablespace oid, relpages int4, reltuples float4, relallvisible int4, reltoastrelid oid, relhasindex bool, relisshared bool, relpersistence char, relkind char, relnatts int2, relchecks int2, relhasrules bool, relhastriggers bool, relhassubclass bool, relrowsecurity bool, relforcerowsecurity bool, relispopulated bool, relreplident char, relispartition bool, relrewrite oid, relfrozenxid int8, relminmxid int8, relacl text[], reloptions text[], relpartbound text"
        }
        ("pg_catalog", "pg_attribute") => {
            "attrelid oid, attname name, atttypid oid, attstattarget int2, attlen int2, attnum int2, attndims int2, attcacheoff int4, atttypmod int4, attbyval bool, attalign char, attstorage char, attcompression char, attnotnull bool, atthasdef bool, atthasmissing bool, attidentity char, attgenerated char, attisdropped bool, attislocal bool, attinhcount int2, attcollation oid, attacl text[], attoptions text[], attfdwoptions text[], attmissingval text"
        }
        ("pg_catalog", "pg_type") => {
            "oid oid, typname name, typnamespace oid, typowner oid, typlen int2, typbyval bool, typtype char, typcategory char, typispreferred bool, typisdefined bool, typdelim char, typrelid oid, typsubscript oid, typelem oid, typarray oid, typinput text, typoutput text, typreceive text, typsend text, typmodin text, typmodout text, typanalyze text, typalign char, typstorage char, typnotnull bool, typbasetype oid, typtypmod int4, typndims int4, typcollation oid, typdefaultbin text, typdefault text, typacl text[]"
        }
        ("pg_catalog", "pg_database") => {
            "oid oid, datname name, datdba oid, encoding int4, datlocprovider char, datistemplate bool, datallowconn bool, datconnlimit int4, datfrozenxid int8, datminmxid int8, dattablespace oid, datcollate text, datctype text, daticulocale text, daticurules text, datcollversion text, datacl text[]"
        }
        ("pg_catalog", "pg_index") => {
            "indexrelid oid, indrelid oid, indnatts int2, indnkeyatts int2, indisunique bool, indnullsnotdistinct bool, indisprimary bool, indisexclusion bool, indimmediate bool, indisclustered bool, indisvalid bool, indcheckxmin bool, indisready bool, indislive bool, indisreplident bool, indkey int2[], indcollation oid[], indclass oid[], indoption int2[], indexprs text, indpred text"
        }
        ("pg_catalog", "pg_constraint") => {
            "oid oid, conname name, connamespace oid, contype char, condeferrable bool, condeferred bool, convalidated bool, conrelid oid, contypid oid, conindid oid, conparentid oid, confrelid oid, confupdtype char, confdeltype char, confmatchtype char, conislocal bool, coninhcount int2, connoinherit bool, conkey int2[], confkey int2[], conpfeqop oid[], conppeqop oid[], conffeqop oid[], confdelsetcols int2[], conexclop oid[], conbin text"
        }
        ("pg_catalog", "pg_settings") => {
            "name text, setting text, unit text, category text, short_desc text, extra_desc text, context text, vartype text, source text, min_val text, max_val text, enumvals text[], boot_val text, reset_val text, sourcefile text, sourceline int4, pending_restart bool"
        }
        ("pg_catalog", "pg_proc") => {
            "oid oid, proname name, pronamespace oid, proowner oid, prolang oid, procost float4, prorows float4, provariadic oid, prosupport oid, prokind char, prosecdef bool, proleakproof bool, proisstrict bool, proretset bool, provolatile char, proparallel char, pronargs int2, pronargdefaults int2, prorettype oid, proargtypes oid[], proallargtypes oid[], proargmodes char[], proargnames text[], proargdefaults text, protrftypes oid[], prosrc text, probin text, prosqlbody text, proconfig text[], proacl text[]"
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
        ("pg_catalog", "pg_attrdef") => "oid oid, adrelid oid, adnum int2, adbin text",
        ("pg_catalog", "pg_description") => {
            "objoid oid, classoid oid, objsubid int4, description text"
        }
        ("pg_catalog", "pg_shdescription") => "objoid oid, classoid oid, description text",
        ("pg_catalog", "pg_inherits") => {
            "inhrelid oid, inhparent oid, inhseqno int4, inhdetachpending bool"
        }
        ("pg_catalog", "pg_trigger") => {
            "oid oid, tgrelid oid, tgparentid oid, tgname name, tgfoid oid, tgtype int2, tgenabled char, tgisinternal bool, tgconstrrelid oid, tgconstrindid oid, tgconstraint oid, tgdeferrable bool, tginitdeferred bool, tgnargs int2, tgattr int2[], tgargs text, tgqual text, tgoldtable name, tgnewtable name"
        }
        ("pg_catalog", "pg_policy") => {
            "oid oid, polname name, polrelid oid, polcmd char, polpermissive bool, polroles oid[], polqual text, polwithcheck text"
        }
        ("pg_catalog", "pg_policies") => {
            "schemaname name, tablename name, policyname name, permissive text, roles name[], cmd text, qual text, with_check text"
        }
        ("pg_catalog", "pg_statistic_ext") => {
            "oid oid, stxrelid oid, stxname name, stxnamespace oid, stxowner oid, stxstattarget int4, stxkeys int2[], stxkind char[], stxexprs text"
        }
        ("pg_catalog", "pg_publication") => {
            "oid oid, pubname name, pubowner oid, puballtables bool, pubinsert bool, pubupdate bool, pubdelete bool, pubtruncate bool, pubviaroot bool"
        }
        ("pg_catalog", "pg_publication_rel") => {
            "oid oid, prpubid oid, prrelid oid, prqual text, prattrs int2[]"
        }
        ("pg_catalog", "pg_publication_namespace") => "oid oid, pnpubid oid, pnnspid oid",
        ("pg_catalog", "pg_publication_tables") => {
            "pubname name, schemaname name, tablename name, attnames name[], rowfilter text"
        }
        ("pg_catalog", "pg_subscription") => {
            "oid oid, subdbid oid, subname name, subowner oid, subenabled bool"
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
            "partrelid oid, partstrat char, partnatts int2, partdefid oid, partattrs int2[], partclass oid[], partcollation oid[], partexprs text"
        }
        ("pg_catalog", "pg_rewrite") => {
            "oid oid, rulename name, ev_class oid, ev_type char, ev_enabled char, is_instead bool, ev_qual text, ev_action text"
        }
        ("pg_catalog", "pg_depend") => {
            "classid oid, objid oid, objsubid int4, refclassid oid, refobjid oid, refobjsubid int4, deptype char"
        }
        ("pg_catalog", "pg_range") => {
            "rngtypid oid, rngsubtype oid, rngmultitypid oid, rngcollation oid, rngsubopc oid, rngcanonical text, rngsubdiff text"
        }
        ("pg_catalog", "pg_language") => {
            "oid oid, lanname name, lanowner oid, lanispl bool, lanpltrusted bool"
        }
        ("pg_catalog", "pg_operator") => {
            "oid oid, oprname name, oprnamespace oid, oprowner oid, oprkind char, oprleft oid, oprright oid, oprresult oid"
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
            "relid oid, schemaname name, relname name, seq_scan int8, n_live_tup int8, n_dead_tup int8"
        }
        ("pg_catalog", "pg_statio_user_tables") => {
            "relid oid, schemaname name, relname name, heap_blks_read int8, heap_blks_hit int8"
        }
        ("pg_catalog", "pg_locks") => {
            "locktype text, database oid, relation oid, pid int4, mode text, granted bool"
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

/// The rows of the catalog table `name` of `schema`.
fn rows(schema: &str, name: &str, snapshot: &Snapshot, session: &CatalogSession) -> Vec<Vec<Cell>> {
    let user = session.user.as_str();
    let database = session.database.as_str();
    let all_namespaces = || {
        let mut namespaces = vec![
            (PG_CATALOG_OID, "pg_catalog".to_string()),
            (INFORMATION_SCHEMA_OID, "information_schema".to_string()),
        ];
        namespaces.extend(snapshot.namespaces.iter().cloned());
        namespaces
    };
    match (schema, name) {
        ("pg_catalog", "pg_namespace") => all_namespaces()
            .into_iter()
            .map(|(oid, name)| row![oid, name, USER_OID, Cell::Null])
            .collect(),
        ("pg_catalog", "pg_class") => snapshot
            .relations
            .iter()
            .map(|r| {
                row![
                    r.oid,
                    r.name.clone(),
                    r.namespace,
                    0u32,
                    0u32,
                    USER_OID,
                    if r.view { 0u32 } else { 2u32 },
                    0u32,
                    0u32,
                    0i32,
                    -1i64 as i32,
                    0i32,
                    0u32,
                    false,
                    false,
                    'p',
                    if r.view { 'v' } else { 'r' },
                    r.columns.len() as i32,
                    0i32,
                    false,
                    false,
                    false,
                    false,
                    false,
                    true,
                    'd',
                    false,
                    0u32,
                    0i64,
                    0i64,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null
                ]
            })
            .map(|mut row| {
                // reltuples is a float.
                row[10] = Cell::Float(-1.0);
                row
            })
            .collect(),
        ("pg_catalog", "pg_attribute") => snapshot
            .relations
            .iter()
            .flat_map(|r| {
                r.columns.iter().enumerate().map(move |(i, column)| {
                    let (type_oid, modifier) = pg_type_of(&column.field());
                    let len = type_info(type_oid).map_or(-1, |t| t.len);
                    row![
                        r.oid,
                        column.name.clone(),
                        type_oid,
                        -1i32,
                        i32::from(len),
                        (i + 1) as i32,
                        0i32,
                        -1i32,
                        modifier,
                        len > 0 && len <= 8,
                        'i',
                        'p',
                        Cell::Text(String::new()),
                        !column.nullable,
                        column.default.is_some(),
                        false,
                        "",
                        "",
                        false,
                        true,
                        0i32,
                        0u32,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null,
                        Cell::Null
                    ]
                })
            })
            .collect(),
        ("pg_catalog", "pg_type") => TYPES
            .iter()
            .map(|t| {
                row![
                    t.oid,
                    t.name,
                    PG_CATALOG_OID,
                    USER_OID,
                    i32::from(t.len),
                    t.len > 0 && t.len <= 8,
                    if t.category == 'P' { 'p' } else { 'b' },
                    t.category,
                    false,
                    true,
                    ',',
                    0u32,
                    0u32,
                    t.element,
                    t.array,
                    format!("{}in", t.name),
                    format!("{}out", t.name),
                    format!("{}recv", t.name),
                    format!("{}send", t.name),
                    "-",
                    "-",
                    "-",
                    if t.len == 8 { 'd' } else { 'i' },
                    if t.len > 0 { 'p' } else { 'x' },
                    false,
                    0u32,
                    -1i32,
                    0i32,
                    0u32,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null
                ]
            })
            .collect(),
        ("pg_catalog", "pg_database") => snapshot
            .databases
            .iter()
            .map(|(oid, name)| {
                row![
                    *oid,
                    name.clone(),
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
        ("pg_catalog", "pg_settings") => session
            .settings
            .iter()
            .map(|(name, value, description)| {
                row![
                    *name,
                    value.clone(),
                    Cell::Null,
                    "Lakeserve",
                    *description,
                    Cell::Null,
                    "user",
                    "string",
                    "default",
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    value.clone(),
                    value.clone(),
                    Cell::Null,
                    Cell::Null,
                    false
                ]
            })
            .collect(),
        ("pg_catalog", "pg_tables") => snapshot
            .relations
            .iter()
            .filter(|r| !r.view)
            .map(|r| {
                row![
                    r.schema.clone(),
                    r.name.clone(),
                    user,
                    Cell::Null,
                    false,
                    false,
                    false,
                    false
                ]
            })
            .collect(),
        ("pg_catalog", "pg_views") => snapshot
            .relations
            .iter()
            .filter(|r| r.view)
            .map(|r| row![r.schema.clone(), r.name.clone(), user, r.definition.clone()])
            .collect(),
        ("pg_catalog", "pg_am") => vec![
            row![2u32, "heap", 0u32, 't'],
            row![403u32, "btree", 0u32, 'i'],
        ],
        ("pg_catalog", "pg_description") => snapshot
            .relations
            .iter()
            .flat_map(|r| {
                let table = r.comment.clone().map(|c| row![r.oid, 1259u32, 0i32, c]);
                let columns = r.columns.iter().enumerate().filter_map(move |(i, c)| {
                    c.comment
                        .clone()
                        .map(|comment| row![r.oid, 1259u32, (i + 1) as i32, comment])
                });
                table.into_iter().chain(columns)
            })
            .collect(),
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
            row![12u32, "internal", USER_OID, false, false],
            row![14u32, "sql", USER_OID, false, true],
        ],
        ("pg_catalog", "pg_stat_activity") => vec![row![
            Cell::Null,
            database,
            session.pid,
            Cell::Null,
            USER_OID,
            user,
            session.application_name.clone(),
            Cell::Null,
            Cell::Null,
            Cell::Null,
            session.started,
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
        ("information_schema", "schemata") => all_namespaces()
            .into_iter()
            .map(|(_, name)| {
                row![
                    database,
                    name,
                    user,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null
                ]
            })
            .collect(),
        ("information_schema", "tables") => snapshot
            .relations
            .iter()
            .map(|r| {
                row![
                    database,
                    r.schema.clone(),
                    r.name.clone(),
                    if r.view { "VIEW" } else { "BASE TABLE" },
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    Cell::Null,
                    if r.view { "NO" } else { "YES" },
                    "NO",
                    Cell::Null
                ]
            })
            .collect(),
        ("information_schema", "columns") => snapshot
            .relations
            .iter()
            .flat_map(|r| {
                r.columns.iter().enumerate().map(move |(i, column)| {
                    let (type_oid, modifier) = pg_type_of(&column.field());
                    let info = type_info(type_oid);
                    let (data_type, udt) = match info {
                        Some(info) if info.element != 0 => {
                            ("ARRAY".to_string(), info.name.to_string())
                        }
                        Some(info) => (type_sql_name(type_oid, -1), info.name.to_string()),
                        None => ("USER-DEFINED".to_string(), "unknown".to_string()),
                    };
                    let (precision, radix, scale): (Option<i32>, Option<i32>, Option<i32>) =
                        match type_oid {
                            oid::INT2 => (Some(16), Some(2), Some(0)),
                            oid::INT4 => (Some(32), Some(2), Some(0)),
                            oid::INT8 => (Some(64), Some(2), Some(0)),
                            oid::FLOAT4 => (Some(24), Some(2), None),
                            oid::FLOAT8 => (Some(53), Some(2), None),
                            oid::NUMERIC => match numeric_typmod_parts(modifier) {
                                Some((precision, scale)) => {
                                    (Some(precision), Some(10), Some(scale))
                                }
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
                        r.schema.clone(),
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
                    row.extend(row![(i + 1).to_string(), "NO", "NO"]);
                    row.extend(std::iter::repeat_n(Cell::Null, 6));
                    row.extend(row![
                        if column.generated_always_as.is_some() {
                            "ALWAYS"
                        } else {
                            "NEVER"
                        },
                        column.generated_always_as.clone(),
                        if r.view { "NO" } else { "YES" }
                    ]);
                    row
                })
            })
            .collect(),
        ("information_schema", "views") => snapshot
            .relations
            .iter()
            .filter(|r| r.view)
            .map(|r| {
                row![
                    database,
                    r.schema.clone(),
                    r.name.clone(),
                    r.definition.clone(),
                    "NONE",
                    "NO",
                    "NO",
                    "NO",
                    "NO",
                    "NO"
                ]
            })
            .collect(),
        ("information_schema", "enabled_roles") => vec![row![user]],
        _ => vec![],
    }
}

/// Whether `sql` reads the system catalogs or calls their functions, and so runs in the
/// catalog's context rather than in Lakeserve.
pub(crate) fn is_catalog_query(sql: &str) -> bool {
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
    "inet_server_addr",
    "inet_server_port",
    "inet_client_addr",
    "getpgusername",
];

/// A catalog query, ready to run: the query, and what the session's catalog held when it was
/// planned.
pub(crate) struct CatalogQuery {
    query: Query,
    source: CatalogSource,
}

/// The type of a column of a catalog query's result, by PostgreSQL's name, as an OID.
fn type_oid(ty: &str) -> u32 {
    if let Some(element) = ty.strip_suffix("[]") {
        return TYPES
            .iter()
            .find(|t| t.name == element)
            .map_or(oid::TEXT_ARRAY, |t| t.array);
    }
    TYPES
        .iter()
        .find(|t| t.name == ty)
        .map_or(oid::TEXT, |t| t.oid)
}

/// A parameter's value as the evaluator compares it.
fn cell(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Bool(b) => Cell::Bool(*b),
        Value::Int(i, _) => Cell::Int(*i),
        Value::Float(f, _) => Cell::Float(*f),
        Value::Numeric(text) | Value::Text(text) => Cell::Text(text.clone()),
        Value::Array(values, _) => Cell::List(values.iter().map(cell).collect()),
        other => Cell::Text(format!("{other:?}")),
    }
}

impl CatalogQuery {
    /// The types of `count` parameters, as the query compares them, or `text`.
    pub fn parameter_types(&self, count: usize) -> Result<Vec<u32>, PgError> {
        let (_, types) = query::run(&self.query, &self.source, &vec![Cell::Null; count])?;
        Ok(types
            .into_iter()
            .map(|ty| ty.map_or(oid::TEXT, type_oid))
            .collect())
    }

    /// The columns of the result with `count` parameters, which the query is run to tell.
    pub fn describe(&self, count: usize) -> Result<SchemaRef, PgError> {
        let (table, _) = query::run(&self.query, &self.source, &vec![Cell::Null; count])?;
        Ok(batch(&table)?.0)
    }

    /// Runs the query with `params`, and returns its rows.
    pub fn run(&self, params: &[Value]) -> Result<(SchemaRef, Vec<RecordBatch>), PgError> {
        let params: Vec<Cell> = params.iter().map(cell).collect();
        let (table, _) = query::run(&self.query, &self.source, &params)?;
        let (schema, batch) = batch(&table)?;
        Ok((schema, vec![batch]))
    }
}

/// Plans `sql`, a catalog query, against the catalog of `lakeserve`'s session.
pub(crate) async fn plan(
    sql: &str,
    lakeserve: &SessionContext,
    session: CatalogSession,
    oids: &Mutex<Oids>,
) -> Result<CatalogQuery, PgError> {
    let query = query::parse(sql)?;
    let lower = sql.to_ascii_lowercase();
    let columns = [
        "pg_attribute",
        "pg_class",
        "pg_description",
        "columns",
        "col_description",
        "obj_description",
        "pg_get_viewdef",
    ]
    .iter()
    .any(|name| lower.contains(name));
    let snapshot = snapshot(lakeserve, &session, oids, columns).await?;
    Ok(CatalogQuery {
        query,
        source: CatalogSource { snapshot, session },
    })
}

struct CatalogSource {
    snapshot: Snapshot,
    session: CatalogSession,
}

impl CatalogSource {
    fn relation_by_oid(&self, oid: i64) -> Option<&Relation> {
        self.snapshot
            .relations
            .iter()
            .find(|r| i64::from(r.oid) == oid)
    }

    fn comment(&self, oid: i64, column: i64) -> Option<String> {
        let relation = self.relation_by_oid(oid)?;
        if column == 0 {
            relation.comment.clone()
        } else {
            relation
                .columns
                .get(usize::try_from(column - 1).ok()?)
                .and_then(|c| c.comment.clone())
        }
    }

    fn regclass_oid(&self, name: &str) -> Option<i64> {
        let parts: Vec<String> = name
            .split('.')
            .map(|p| {
                if p.starts_with('"') {
                    p.trim_matches('"').replace("\"\"", "\"")
                } else {
                    p.to_lowercase()
                }
            })
            .collect();
        let (schema, table) = match parts.as_slice() {
            [table] => (None, table.as_str()),
            [.., schema, table] => (Some(schema.as_str()), table.as_str()),
            [] => return None,
        };
        self.snapshot
            .relations
            .iter()
            .find(|r| r.name == table && schema.is_none_or(|s| r.schema == s))
            .map(|r| i64::from(r.oid))
    }
}

impl Source for CatalogSource {
    fn table(&self, schema: Option<&str>, name: &str) -> Option<Table> {
        let schema = match schema {
            Some(schema) => schema,
            None if table_spec("pg_catalog", name).is_some() => "pg_catalog",
            None => return None,
        };
        let spec = table_spec(schema, name)?;
        Some(Table {
            columns: columns(spec),
            rows: rows(schema, name, &self.snapshot, &self.session),
        })
    }

    fn call(&self, name: &str, args: &[Cell]) -> Option<(Cell, Option<&'static str>)> {
        let int = |i: usize| args.get(i).and_then(Cell::to_int);
        let text = |i: usize| args.get(i).and_then(Cell::to_text);
        let session = &self.session;
        let value = |cell: Cell, ty: &'static str| Some((cell, Some(ty)));
        match name {
            "version" => value(
                Cell::Text(format!(
                    "PostgreSQL {SERVER_VERSION} (Lakeserve {}) on {}, compiled by rustc",
                    env!("CARGO_PKG_VERSION"),
                    std::env::consts::ARCH
                )),
                "text",
            ),
            "current_database" | "current_catalog" => {
                value(Cell::Text(session.database.clone()), "name")
            }
            "current_schema" => value(Cell::Text(PUBLIC.to_string()), "name"),
            "current_user" | "session_user" | "user" | "current_role" | "getpgusername" => {
                value(Cell::Text(session.user.clone()), "name")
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
                value(Cell::List(schemas), "name[]")
            }
            "pg_backend_pid" => value(Cell::Int(i64::from(session.pid)), "int4"),
            "txid_current" | "pg_current_xact_id" => value(Cell::Int(1), "int8"),
            "pg_postmaster_start_time" => value(Cell::Int(session.started), "timestamptz"),
            "pg_is_in_recovery" | "pg_is_other_temp_schema" | "pg_relation_is_publishable" => {
                value(Cell::Bool(false), "bool")
            }
            "pg_table_is_visible" => value(
                match int(0) {
                    Some(oid) => Cell::Bool(
                        oid < i64::from(FIRST_OID)
                            || self
                                .relation_by_oid(oid)
                                .is_some_and(|r| r.schema == PUBLIC),
                    ),
                    None => Cell::Null,
                },
                "bool",
            ),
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
            | "has_tablespace_privilege" => value(Cell::Bool(true), "bool"),
            "format_type" => value(
                match int(0) {
                    Some(oid) => Cell::Text(type_sql_name(oid as u32, int(1).unwrap_or(-1) as i32)),
                    None => Cell::Null,
                },
                "text",
            ),
            "pg_get_userbyid" => value(Cell::Text(session.user.clone()), "name"),
            "pg_get_expr"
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
            | "inet_server_addr"
            | "inet_client_addr"
            | "pg_tablespace_location"
            | "shobj_description" => value(Cell::Null, "text"),
            "inet_server_port" | "inet_client_port" => value(Cell::Null, "int4"),
            "pg_get_viewdef" => value(
                int(0)
                    .and_then(|oid| self.relation_by_oid(oid))
                    .and_then(|r| r.definition.clone())
                    .map_or(Cell::Null, Cell::Text),
                "text",
            ),
            "obj_description" => value(
                int(0)
                    .and_then(|oid| self.comment(oid, 0))
                    .map_or(Cell::Null, Cell::Text),
                "text",
            ),
            "col_description" => value(
                match (int(0), int(1)) {
                    (Some(oid), Some(column)) => {
                        self.comment(oid, column).map_or(Cell::Null, Cell::Text)
                    }
                    _ => Cell::Null,
                },
                "text",
            ),
            "pg_encoding_to_char" => value(Cell::Text("UTF8".into()), "name"),
            "pg_char_to_encoding" => value(Cell::Int(6), "int4"),
            "current_setting" => {
                let name = text(0).unwrap_or_default().to_ascii_lowercase();
                value(
                    session
                        .settings
                        .iter()
                        .find(|(n, _, _)| n.eq_ignore_ascii_case(&name))
                        .map_or(Cell::Null, |(_, v, _)| Cell::Text(v.clone())),
                    "text",
                )
            }
            "set_config" => value(text(1).map_or(Cell::Null, Cell::Text), "text"),
            "pg_relation_size"
            | "pg_total_relation_size"
            | "pg_table_size"
            | "pg_indexes_size"
            | "pg_database_size" => value(Cell::Int(0), "int8"),
            "pg_size_pretty" => value(
                int(0).map_or(Cell::Null, |n| Cell::Text(format!("{n} bytes"))),
                "text",
            ),
            "quote_ident" => value(
                text(0).map_or(Cell::Null, |n| Cell::Text(quote_ident(&n))),
                "text",
            ),
            "regclass_oid" | "to_regclass" => value(
                text(0)
                    .and_then(|n| self.regclass_oid(&n))
                    .map_or(Cell::Null, Cell::Int),
                "oid",
            ),
            "regclass_name" => value(
                int(0)
                    .and_then(|oid| self.relation_by_oid(oid))
                    .map_or_else(
                        || int(0).map_or(Cell::Null, Cell::Int),
                        |r| Cell::Text(r.name.clone()),
                    ),
                "text",
            ),
            "regtype_oid" | "to_regtype" => {
                let name = text(0).unwrap_or_default().to_lowercase();
                let name = name.trim_start_matches("pg_catalog.");
                value(
                    TYPES
                        .iter()
                        .find(|t| t.name == name || type_sql_name(t.oid, -1) == name)
                        .map_or(Cell::Null, |t| Cell::Int(i64::from(t.oid))),
                    "oid",
                )
            }
            "pg_my_temp_schema" => value(Cell::Int(0), "oid"),
            "pg_get_keywords" => None,
            _ => None,
        }
    }
}

/// `name` quoted as an identifier if PostgreSQL would need it to be.
fn quote_ident(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

#[cfg(test)]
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
}
