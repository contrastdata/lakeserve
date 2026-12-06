//! Counters of one ingest service. The glue exports a [`MetricsSnapshot`] as it likes.

use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($(#[doc = $doc:literal])* $name:ident,)*) => {
        #[derive(Debug, Default)]
        pub(crate) struct Metrics {
            $(pub(crate) $name: AtomicU64,)*
        }

        /// The counters since the service started. All of them only grow.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
        pub struct MetricsSnapshot {
            $($(#[doc = $doc])* pub $name: u64,)*
        }

        impl Metrics {
            pub(crate) fn snapshot(&self) -> MetricsSnapshot {
                MetricsSnapshot {
                    $($name: self.$name.load(Ordering::Relaxed),)*
                }
            }
        }

        impl MetricsSnapshot {
            /// Every counter with its name, for an exporter that walks them.
            pub fn counters(&self) -> Vec<(&'static str, u64)> {
                vec![$((stringify!($name), self.$name),)*]
            }

            /// Every counter with its name and what it counts, for an exporter that says so.
            pub fn described(&self) -> Vec<(&'static str, &'static str, u64)> {
                vec![$((stringify!($name), concat!($($doc),*).trim_ascii(), self.$name),)*]
            }
        }
    };
}

counters! {
    /// Appends acknowledged.
    appends,
    /// Rows in acknowledged appends.
    rows_appended,
    /// Bytes of encoded batches in acknowledged appends.
    bytes_appended,
    /// Appends refused as busy.
    appends_busy,
    /// Appends refused because the rows did not fit the table's schema, or because their JSON
    /// lines could not be decoded with it.
    appends_rejected,
    /// Appends that failed on the journal.
    appends_failed,
    /// Commit groups written to a journal.
    commit_groups,
    /// Journal syncs.
    journal_syncs,
    /// Bytes written to journals, frame headers included.
    journal_bytes_written,
    /// Journal writes or syncs that failed.
    journal_errors,
    /// Journal segments created.
    segments_created,
    /// Journal segments deleted after their frames were published.
    segments_deleted,
    /// Frames found above the committed sequence when a table started, and replayed.
    frames_replayed,
    /// Bytes of torn tail cut from journals when tables started.
    torn_bytes_truncated,
    /// Frames read back from a journal for publication.
    frames_read_back,
    /// Publications committed.
    publications,
    /// Frames in committed publications.
    frames_published,
    /// Rows in committed publications.
    rows_published,
    /// Bytes of encoded batches in committed publications.
    bytes_published,
    /// Publication attempts that failed.
    publish_failures,
    /// Failed publication attempts that the table turned out to have committed.
    publish_recovered,
    /// Columns that a publication left out because the table no longer has them.
    columns_dropped,
    /// Times a publication found stop pressure and waited.
    publish_pauses,
    /// Publications made under hard pressure, at the throttled pace.
    publications_throttled,
}

impl Metrics {
    pub(crate) fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }
}
