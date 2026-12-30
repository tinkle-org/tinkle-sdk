use crate::{Storage, StorageError};
use rusqlite::{params, Connection, OpenFlags, Transaction};
use std::{fs::OpenOptions, path::Path, sync::Arc};

const PURPOSE_KEY: &str = "bot_inbox_purpose";
const PURPOSE_VALUE: &str = "protected-bot-inbox-v1";

/// Dedicated storage owner. It cannot be converted to a human cache handle.
#[derive(Clone)]
pub struct BotInboxDatabase(Arc<Storage>);

impl BotInboxDatabase {
    /// Borrow the application storage for internal incoming stream transactions.
    #[doc(hidden)]
    pub fn storage(&self) -> &Storage {
        &self.0
    }
}

#[derive(Default)]
pub(super) struct DatabaseMarkers {
    pub(super) encoding: Option<String>,
    bot_purpose: Option<bool>,
}

impl DatabaseMarkers {
    pub(super) fn read(conn: &Connection) -> Result<Self, StorageError> {
        Ok(conn.query_row(
            "SELECT (SELECT value FROM meta WHERE key='media_encoding'),
                    (SELECT value IS ?2 FROM meta WHERE key=?1)",
            params![PURPOSE_KEY, PURPOSE_VALUE],
            |row| {
                Ok(Self {
                    encoding: row.get(0)?,
                    bot_purpose: row.get(1)?,
                })
            },
        )?)
    }

    pub(super) fn matches_purpose(&self, database: OpenDatabase<'_>) -> bool {
        match database {
            OpenDatabase::Cache(_) => self.bot_purpose.is_none(),
            OpenDatabase::CreateBot | OpenDatabase::ReopenBot => self.bot_purpose == Some(true),
        }
    }
}

pub(super) fn stamp_purpose(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute(
        "INSERT INTO meta(key,value) VALUES(?1,?2)",
        params![PURPOSE_KEY, PURPOSE_VALUE],
    )?;
    Ok(())
}

pub(super) fn require_inbox_purpose(tx: &Transaction<'_>, bot: bool) -> Result<(), StorageError> {
    let database = if bot {
        OpenDatabase::ReopenBot
    } else {
        OpenDatabase::Cache(None)
    };
    let markers = DatabaseMarkers::read(tx)?;
    if !markers.matches_purpose(database)
        || markers.encoding.as_deref() != Some(database.encoding())
    {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum OpenDatabase<'a> {
    Cache(Option<&'a str>),
    CreateBot,
    ReopenBot,
}

impl OpenDatabase<'_> {
    pub(super) const fn encoding(self) -> &'static str {
        match self {
            Self::Cache(_) => env!("TINKLE_SCHEMA_WIRE_ID"),
            // Older human cache readers must also reject this file.
            Self::CreateBot | Self::ReopenBot => {
                concat!("protected-bot:", env!("TINKLE_SCHEMA_WIRE_ID"))
            }
        }
    }
}

/// SDK-internal constructor; never adopt or replace an existing file.
pub fn create_bot_inbox(path: &Path) -> Result<BotInboxDatabase, StorageError> {
    validate(path)?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| StorageError::Unavailable("cannot create bot database".into()))?;
    open(path, OpenDatabase::CreateBot)
}

/// SDK-internal constructor; require the original bot purpose and wire marker.
pub fn reopen_bot_inbox(path: &Path) -> Result<BotInboxDatabase, StorageError> {
    validate(path)?;
    open(path, OpenDatabase::ReopenBot)
}

fn validate(path: &Path) -> Result<(), StorageError> {
    if path.as_os_str().is_empty() || path == Path::new(":memory:") {
        return Err(StorageError::InvalidInput(
            "bot inbox requires a durable file path".into(),
        ));
    }
    Ok(())
}

fn open(path: &Path, database: OpenDatabase<'_>) -> Result<BotInboxDatabase, StorageError> {
    // No SQLite URIs: the caller provisions a protected file, not open settings.
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    Ok(BotInboxDatabase(Arc::new(Storage::from_connection(
        conn, database,
    )?)))
}
