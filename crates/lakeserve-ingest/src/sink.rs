//! The engine as ingest sees it: a sink that commits appends, and a gate that holds them back.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;

use crate::error::{IngestError, Result};

/// The name of a table, as its parts: catalog, namespaces and table.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableId(Arc<[String]>);

impl TableId {
    /// A table name of at least one part, none of them empty.
    pub fn new<I, S>(parts: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let parts: Vec<String> = parts.into_iter().map(Into::into).collect();
        if parts.is_empty() || parts.iter().any(String::is_empty) {
            return Err(IngestError::InvalidInput(
                "a table name needs at least one part, and no empty part".to_string(),
            ));
        }
        Ok(Self(parts.into()))
    }

    pub fn parts(&self) -> &[String] {
        &self.0
    }

    /// The name of the table's journal directory: the parts joined by `.`, with every byte
    /// outside `[A-Za-z0-9_-]` percent-encoded, so that [`TableId::from_directory_name`] reads it
    /// back.
    pub(crate) fn directory_name(&self) -> Result<String> {
        let mut name = String::new();
        for (i, part) in self.0.iter().enumerate() {
            if i > 0 {
                name.push('.');
            }
            for byte in part.bytes() {
                if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
                    name.push(char::from(byte));
                } else {
                    name.push_str(&format!("%{byte:02X}"));
                }
            }
        }
        if name.len() > MAX_DIRECTORY_NAME {
            return Err(IngestError::InvalidInput(format!(
                "the name of {self} is too long for a journal directory"
            )));
        }
        Ok(name)
    }

    pub(crate) fn from_directory_name(name: &str) -> Option<Self> {
        let mut parts = Vec::new();
        for encoded in name.split('.') {
            let bytes = encoded.as_bytes();
            let mut part = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                match bytes[i] {
                    b'%' => {
                        let hex = encoded.get(i + 1..i + 3)?;
                        if !hex
                            .bytes()
                            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
                        {
                            return None;
                        }
                        part.push(u8::from_str_radix(hex, 16).ok()?);
                        i += 3;
                    }
                    byte if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' => {
                        part.push(byte);
                        i += 1;
                    }
                    _ => return None,
                }
            }
            parts.push(String::from_utf8(part).ok()?);
        }
        Self::new(parts).ok()
    }
}

const MAX_DIRECTORY_NAME: usize = 255;

impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, part) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            if part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                f.write_str(part)?;
            } else {
                write!(f, "`{}`", part.replace('`', "``"))?;
            }
        }
        Ok(())
    }
}

/// The table writes that ingest needs from the engine.
///
/// Exactly-once delivery rests on three promises of the implementation:
///
/// - [`append`](IngestSink::append) commits the rows and records `through` in one atomic table
///   commit: after a crash or an error, either both are in the table or neither is.
/// - [`committed_sequence`](IngestSink::committed_sequence) reads the table's current state, not
///   a cache, and returns the `through` of the last such commit whatever happened to the table
///   since (compaction, snapshot expiry, other writers' commits).
/// - [`append`](IngestSink::append) is a compare-and-set on the committed sequence: it commits
///   only onto a table whose committed sequence is exactly `after`, and refuses with
///   [`IngestError::SequenceConflict`] otherwise. The comparison belongs to the commit itself:
///   an implementation that retries its commit on a newer table state compares again each
///   time. This is what stops a second writer, and a commit that was still on its way to a
///   remote catalog when the process that sent it died.
#[async_trait]
pub trait IngestSink: Send + Sync + 'static {
    /// The table's current schema. [`IngestError::TableNotFound`] when it does not exist.
    async fn schema(&self, table: &TableId) -> Result<SchemaRef>;

    /// Highest journal sequence already committed to the table, if any.
    async fn committed_sequence(&self, table: &TableId) -> Result<Option<u64>>;

    /// Atomically appends the batches and moves the committed sequence from `after` to
    /// `through`, in one table commit. `after` is the sequence the publisher holds to be
    /// committed, `None` when it holds that none is; `through` is above it. When the table's
    /// committed sequence is not exactly `after`, nothing is committed and the error is
    /// [`IngestError::SequenceConflict`].
    ///
    /// The batches have the schema that [`schema`](IngestSink::schema) last returned: when the
    /// table has changed since, fail rather than guess.
    async fn append(
        &self,
        table: &TableId,
        batches: Vec<RecordBatch>,
        after: Option<u64>,
        through: u64,
    ) -> Result<()>;
}

/// How far behind a table's maintenance is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pressure {
    #[default]
    None,
    Soft,
    /// Publication to the table slows down: larger commits, at most
    /// `IngestConfig::throttled_publish_age` apart.
    Hard,
    /// Publication to the table pauses until maintenance catches up.
    Stop,
}

/// Lets maintenance hold back publication to a table.
pub trait PublishGate: Send + Sync + 'static {
    fn pressure(&self, table: &TableId) -> Pressure;
}

/// A gate that never holds publication back.
#[derive(Clone, Copy, Debug, Default)]
pub struct OpenGate;

impl PublishGate for OpenGate {
    fn pressure(&self, _table: &TableId) -> Pressure {
        Pressure::None
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn directory_names_round_trip() {
        for parts in [
            vec!["main", "traces", "spans"],
            vec!["a.b", "c d", "é%/\\"],
            vec!["UPPER", "with-dash_and_underscore"],
        ] {
            let table = TableId::new(parts).unwrap();
            let name = table.directory_name().unwrap();
            assert!(!name.contains('/'));
            assert_eq!(TableId::from_directory_name(&name), Some(table));
        }
        assert_eq!(
            TableId::new(["a.b", "c"])
                .unwrap()
                .directory_name()
                .unwrap(),
            "a%2Eb.c"
        );
    }

    #[test]
    fn names_that_no_table_wrote_are_not_directories_of_tables() {
        for name in ["", "a..b", "a%2", "a%zz", "a%2e", "a b", "a/b"] {
            assert_eq!(TableId::from_directory_name(name), None, "{name}");
        }
        assert!(TableId::new(Vec::<String>::new()).is_err());
        assert!(TableId::new(["a", ""]).is_err());
        assert!(
            TableId::new(["x".repeat(300)])
                .unwrap()
                .directory_name()
                .is_err()
        );
    }

    #[test]
    fn display_quotes_the_parts_that_need_it() {
        let table = TableId::new(["main", "my db", "t`x"]).unwrap();
        assert_eq!(table.to_string(), "main.`my db`.`t``x`");
    }
}
