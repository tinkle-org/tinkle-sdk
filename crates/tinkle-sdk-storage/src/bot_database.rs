use crate::{Storage, StorageError};
use rusqlite::{params, Connection, OpenFlags, Transaction};
use std::{fs, io, path::Path, sync::Arc};

#[cfg(test)]
mod tests;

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
/// The host must exclusively control a fresh, protected parent directory.
pub fn create_bot_inbox(path: &Path) -> Result<BotInboxDatabase, StorageError> {
    validate(path)?;
    require_unused(path)?;
    let name = path.file_name().ok_or_else(|| {
        StorageError::InvalidInput("bot inbox requires a durable file path".into())
    })?;
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    #[cfg(unix)]
    let publish_dir = fs::File::open(parent).map_err(create_error)?;
    let staging = tempfile::tempdir_in(parent).map_err(create_error)?;
    let staged_path = staging.path().join(name);
    let identity = initialize_staged(&staged_path)?;
    publish(&staged_path, path)?;
    drop(staging);

    // The destination now holds a complete database. Do not remove it if sync or reopen fails.
    #[cfg(unix)]
    publish_dir.sync_all().map_err(create_error)?;
    open_existing(path, Some(&identity))
}

/// SDK-internal constructor; require the original bot purpose and wire marker.
pub fn reopen_bot_inbox(path: &Path) -> Result<BotInboxDatabase, StorageError> {
    validate(path)?;
    open_existing(path, None)
}

fn validate(path: &Path) -> Result<(), StorageError> {
    if path.as_os_str().is_empty() || path == Path::new(":memory:") {
        return Err(StorageError::InvalidInput(
            "bot inbox requires a durable file path".into(),
        ));
    }
    Ok(())
}

/// Initialize and checkpoint before publishing just the main file, with no live SQLite handles.
fn initialize_staged(path: &Path) -> Result<String, StorageError> {
    let conn = connect(path, OpenFlags::SQLITE_OPEN_CREATE)?;
    let storage = Storage::from_connection(conn, OpenDatabase::CreateBot)?;
    let conn = storage
        .inner
        .into_inner()
        .map_err(|_| StorageError::Corrupt("storage lock poisoned during init".into()))?;
    let identity = Storage::authored_database_id(&conn)?;
    let checkpoint: (i64, i64, i64) =
        conn.query_row("PRAGMA main.wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    if checkpoint != (0, 0, 0) {
        return Err(StorageError::Unavailable(
            "cannot checkpoint bot database".into(),
        ));
    }
    conn.close().map_err(|(_, error)| error)?;
    Ok(identity)
}

fn require_unused(path: &Path) -> Result<(), StorageError> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut entry = path.as_os_str().to_owned();
        entry.push(suffix);
        if !matches!(fs::symlink_metadata(entry), Err(error) if error.kind() == io::ErrorKind::NotFound)
        {
            return Err(StorageError::Unavailable(
                "bot database path or sidecar is not available".into(),
            ));
        }
    }
    Ok(())
}

fn publish(staged: &Path, path: &Path) -> Result<(), StorageError> {
    require_unused(path)?;
    tempfile::TempPath::try_from_path(staged)
        .map_err(create_error)?
        .persist_noclobber(path)
        .map_err(|error| create_error(error.error))
}

fn create_error(_: io::Error) -> StorageError {
    StorageError::Unavailable("cannot create bot database".into())
}

fn open_existing(path: &Path, expected: Option<&str>) -> Result<BotInboxDatabase, StorageError> {
    let conn = connect(path, OpenFlags::empty())?;
    if let Some(expected) = expected {
        if Storage::authored_database_id(&conn)? != expected {
            return Err(StorageError::CacheScopeChanged);
        }
    }
    Ok(BotInboxDatabase(Arc::new(Storage::from_connection(
        conn,
        OpenDatabase::ReopenBot,
    )?)))
}

fn connect(path: &Path, flags: OpenFlags) -> Result<Connection, StorageError> {
    // No SQLite URIs: the caller provisions a protected file, not open settings.
    Ok(Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX | flags,
    )?)
}
