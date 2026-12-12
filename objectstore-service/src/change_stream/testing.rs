//! A [`ChangeStream`] that records every call, for tests.
//!
//! [`RecordingStream`] keeps each call as a [`Record`] with all of its arguments, so tests
//! can assert exactly what a component reported, including `begin_*` calls and the
//! [`RecordOrder`], without going through a real sink.
//!
//! # Example
//!
//! ```ignore
//! use std::sync::Arc;
//!
//! use crate::change_stream::testing::{Record, RecordingStream};
//!
//! let stream = Arc::new(RecordingStream::default());
//! // Hand `stream.clone()` to the component under test, exercise it, then:
//! assert_eq!(stream.take(), [/* expected records */]);
//! ```

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use objectstore_types::time::Timestamp;

use crate::change_stream::{ChangeStream, ChangeStreamError, RecordOrder};
use crate::id::StoragePath;

/// One call reported to a [`RecordingStream`], with all of its arguments.
///
/// Paths are kept in their string form, as [`StoragePath`] borrows its ID.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Record {
    /// A [`ChangeStream::begin_write`] call.
    BeginWrite {
        path: String,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    },
    /// A [`ChangeStream::commit_write`] call.
    CommitWrite {
        path: String,
        order: RecordOrder,
        size: u64,
        expires_at: Option<Timestamp>,
    },
    /// A [`ChangeStream::begin_update`] call.
    BeginUpdate {
        path: String,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    },
    /// A [`ChangeStream::commit_update`] call.
    CommitUpdate {
        path: String,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    },
    /// A [`ChangeStream::commit_delete`] call.
    CommitDelete { path: String, order: RecordOrder },
}

/// A [`ChangeStream`] that records every call as a [`Record`].
///
/// With [`set_fail_begin`](Self::set_fail_begin), `begin_*` calls fail with
/// [`ChangeStreamError::Unavailable`] and are not recorded.
#[derive(Debug, Default)]
pub(crate) struct RecordingStream {
    records: Mutex<Vec<Record>>,
    fail_begin: AtomicBool,
}

impl RecordingStream {
    /// Drains and returns the records reported so far, in call order.
    pub(crate) fn take(&self) -> Vec<Record> {
        std::mem::take(&mut self.records.lock().unwrap())
    }

    /// Makes subsequent `begin_*` calls fail (`true`) or succeed (`false`).
    pub(crate) fn set_fail_begin(&self, fail: bool) {
        self.fail_begin.store(fail, Ordering::Relaxed);
    }

    fn push(&self, record: Record) {
        self.records.lock().unwrap().push(record);
    }

    fn begin(&self, record: Record) -> Result<(), ChangeStreamError> {
        if self.fail_begin.load(Ordering::Relaxed) {
            return Err(ChangeStreamError::Unavailable("sink down".into()));
        }
        self.push(record);
        Ok(())
    }
}

#[async_trait::async_trait]
impl ChangeStream for RecordingStream {
    async fn begin_write(
        &self,
        path: StoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.begin(Record::BeginWrite {
            path: path.to_string(),
            order,
            expires_at,
        })
    }

    async fn commit_write(
        &self,
        path: StoragePath<'_>,
        order: RecordOrder,
        size: u64,
        expires_at: Option<Timestamp>,
    ) {
        self.push(Record::CommitWrite {
            path: path.to_string(),
            order,
            size,
            expires_at,
        });
    }

    async fn begin_update(
        &self,
        path: StoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) -> Result<(), ChangeStreamError> {
        self.begin(Record::BeginUpdate {
            path: path.to_string(),
            order,
            expires_at,
        })
    }

    async fn commit_update(
        &self,
        path: StoragePath<'_>,
        order: RecordOrder,
        expires_at: Option<Timestamp>,
    ) {
        self.push(Record::CommitUpdate {
            path: path.to_string(),
            order,
            expires_at,
        });
    }

    async fn commit_delete(&self, path: StoragePath<'_>, order: RecordOrder) {
        self.push(Record::CommitDelete {
            path: path.to_string(),
            order,
        });
    }

    async fn join(&self, _timeout: Duration) {}
}
