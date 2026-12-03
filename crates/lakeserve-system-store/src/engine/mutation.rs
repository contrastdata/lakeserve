//! System store mutations.

use chrono::{DateTime, Utc};

use crate::SystemEvent;
use crate::access::{StoreReader, StoreWriter};
use crate::catalog::{OptionRow, SessionRow};
use crate::event::is_session_deleted;
use crate::model::{OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable};

type WriteResult<W> = Result<(), <W as StoreReader>::Error>;

/// Writes an event using only the backend-neutral typed writer surface.
pub fn write_event<W>(writer: &mut W, event: SystemEvent) -> WriteResult<W>
where
    W: StoreWriter,
{
    match event {
        SystemEvent::OptionCreated { key, value } => write_option_created_event(writer, key, value),
        SystemEvent::OptionUpdated { key, value } => write_option_updated_event(writer, key, value),
        SystemEvent::SessionCreated {
            session_id,
            user_id,
            status,
            created_at,
        } => write_session_created_event(writer, session_id, user_id, status, created_at),
        SystemEvent::SessionUpdated {
            session_id,
            status,
            updated_at,
        } => write_session_updated_event(writer, session_id, status, updated_at),
        SystemEvent::SessionRemoved { session_id } => writer
            .table_mut::<SessionTable>()
            .delete(&SessionPrimaryKey { session_id }),
    }
}

fn write_option_created_event<W: StoreWriter>(
    writer: &mut W,
    key: String,
    value: String,
) -> WriteResult<W> {
    writer.table_mut::<OptionTable>().put(
        OptionPrimaryKey { key: key.clone() },
        OptionRow { key, value },
    )
}

fn write_option_updated_event<W: StoreWriter>(
    writer: &mut W,
    key: String,
    value: String,
) -> WriteResult<W> {
    write_option_created_event(writer, key, value)
}

fn write_session_created_event<W: StoreWriter>(
    writer: &mut W,
    session_id: String,
    user_id: String,
    status: String,
    created_at: DateTime<Utc>,
) -> WriteResult<W> {
    writer
        .table_mut::<SessionTable>()
        .insert_if_absent(
            SessionPrimaryKey {
                session_id: session_id.clone(),
            },
            SessionRow {
                session_id,
                user_id,
                status,
                created_at,
                deleted_at: None,
            },
        )
        .map(|_| ())
}

fn write_session_updated_event<W: StoreWriter>(
    writer: &mut W,
    session_id: String,
    status: String,
    updated_at: DateTime<Utc>,
) -> WriteResult<W> {
    writer
        .table_mut::<SessionTable>()
        .update_if_present(&SessionPrimaryKey { session_id }, |row| {
            row.status = status;
            if row.deleted_at.is_none() && is_session_deleted(&row.status) {
                row.deleted_at = Some(updated_at);
            }
        })
        .map(|_| ())
}
