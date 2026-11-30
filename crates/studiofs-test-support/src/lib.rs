//! Shared test helpers for StudioFS workspace crates.
#![forbid(unsafe_code)]

use std::fs::OpenOptions;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

const TARGET_TEST_DIR: &str = "studiofs-tests";
const REDB_MAGIC: [u8; 9] = *b"redb\x1a\n\xa9\r\n";

/// A disposable PostgreSQL schema. Keep the guard alive while using its DSN.
/// Dropping the guard removes the schema and all its objects.
pub struct IsolatedPgSchema {
    base_dsn: String,
    name: String,
    dsn: String,
}

impl IsolatedPgSchema {
    /// Creates an empty schema in the database selected by `base_dsn`.
    ///
    /// # Panics
    ///
    /// Panics if the database is unreachable or schema creation fails.
    #[must_use]
    pub fn new(base_dsn: &str) -> Self {
        let name = format!("sfs_test_{}", uuid::Uuid::new_v4().simple());
        let dsn = search_path_dsn(base_dsn, &name);
        execute_schema_sql(base_dsn, format!("CREATE SCHEMA {name}"))
            .unwrap_or_else(|error| panic!("create isolated PostgreSQL schema: {error}"));
        Self {
            base_dsn: base_dsn.to_owned(),
            name,
            dsn,
        }
    }

    /// A PostgreSQL DSN with its search path confined to this schema.
    #[must_use]
    pub fn dsn(&self) -> &str {
        &self.dsn
    }
}

impl Drop for IsolatedPgSchema {
    fn drop(&mut self) {
        // A cleanup failure must not mask a test panic during unwinding.
        if let Err(error) =
            execute_schema_sql(&self.base_dsn, format!("DROP SCHEMA {} CASCADE", self.name))
        {
            eprintln!(
                "failed to drop isolated PostgreSQL schema {}: {error}",
                self.name
            );
        }
    }
}

/// Seed the volume sequence before inserting fixtures into an isolated schema.
/// PostgreSQL advisory locks are database-wide, so reserve IDs from the
/// `2^20`-wide range keyed by the schema's database-local OID.
///
/// # Errors
///
/// Returns the PostgreSQL error if the schema or volume sequence is unavailable.
pub async fn seed_isolated_pg_volume_ids(
    client: &tokio_postgres::Client,
) -> Result<(), tokio_postgres::Error> {
    client
        .query_one(
            "SELECT setval(pg_get_serial_sequence('volumes', 'vol'),
                           (1::bigint << 52) + (oid::bigint << 20), false)
             FROM pg_namespace WHERE nspname = current_schema()",
            &[],
        )
        .await?;
    Ok(())
}

fn search_path_dsn(dsn: &str, schema: &str) -> String {
    if dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
        let separator = if dsn.contains('?') { '&' } else { '?' };
        format!("{dsn}{separator}options=-csearch_path%3D{schema}")
    } else {
        format!("{dsn} options='-csearch_path={schema}'")
    }
}

fn execute_schema_sql(dsn: &str, statement: String) -> Result<(), String> {
    // A separate runtime lets Drop complete even inside a Tokio test.
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| "build PostgreSQL test runtime".to_owned())?
                    .block_on(async {
                        let (client, connection) =
                            tokio_postgres::connect(dsn, tokio_postgres::NoTls)
                                .await
                                .map_err(|_| "connect to PostgreSQL test database".to_owned())?;
                        tokio::spawn(connection);
                        // A leaked lock holder fails the drop instead of hanging the test.
                        let statement = format!("SET lock_timeout = '5s'; {statement}");
                        client.batch_execute(&statement).await.map_err(|error| {
                            error.code().map_or_else(
                                || "execute PostgreSQL schema statement".to_owned(),
                                |code| format!("PostgreSQL SQLSTATE {}", code.code()),
                            )
                        })
                    })
            })
            .map_err(|_| "start PostgreSQL test thread".to_owned())?
            .join()
            .map_err(|_| "PostgreSQL test thread panicked".to_owned())?
    })
}

/// Copies a file's contents to a new destination without copying its permissions.
pub fn copy_file_contents(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> io::Result<u64> {
    let mut source = std::fs::File::open(source)?;
    let mut destination = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    io::copy(&mut source, &mut destination)
}

/// Marks a cleanly closed redb file as requiring recovery on its next open.
pub fn mark_redb_repair_required(path: impl AsRef<Path>) -> io::Result<()> {
    const REDB_GOD_BYTE_OFFSET: u64 = REDB_MAGIC.len() as u64;
    const REDB_RECOVERY_REQUIRED: u8 = 2;
    const REDB_TWO_PHASE_COMMIT: u8 = 4;

    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut magic = [0; REDB_MAGIC.len()];
    file.read_exact(&mut magic)?;
    if magic != REDB_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "target file does not have a valid redb magic number",
        ));
    }
    file.seek(SeekFrom::Start(REDB_GOD_BYTE_OFFSET))?;
    let mut flags = [0u8; 1];
    file.read_exact(&mut flags)?;
    flags[0] |= REDB_RECOVERY_REQUIRED;
    flags[0] &= !REDB_TWO_PHASE_COMMIT;
    file.seek(SeekFrom::Start(REDB_GOD_BYTE_OFFSET))?;
    file.write_all(&flags)?;
    file.sync_all()
}

/// First byte-range lock id of the redb lock-protocol generation after the one
/// redb 5.0.0 uses (`BASE + 5`). A holder of this id looks, to redb 5.0.0, like a
/// process running an incompatible lock protocol on the same file.
const REDB_NEXT_LOCK_PROTOCOL_ID: u64 = (1 << 62) + 6;

/// Holds the lock an incompatible redb lock-protocol peer would hold on `path`.
///
/// While the returned backend is alive, redb 5.0.0 opens of `path` report
/// `LockProtocolMismatch`. Dropping it releases the lock.
pub fn hold_foreign_redb_lock_protocol(
    path: impl AsRef<Path>,
) -> io::Result<redb::backends::FileBackend> {
    use redb::StorageBackend;
    use std::ops::Bound::Included;

    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let holder = redb::backends::FileBackend::new(file);
    let id = Included(REDB_NEXT_LOCK_PROTOCOL_ID);
    if holder.try_lock_range(id, id)? {
        Ok(holder)
    } else {
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "foreign redb lock-protocol range is already held",
        ))
    }
}

/// Waits for `command` to exit within `deadline`, capturing stdout and stderr.
///
/// On timeout the child is killed and reaped before this panics, so a test that
/// holds a lock the child is waiting on fails instead of hanging.
pub fn output_within(
    command: &mut std::process::Command,
    deadline: std::time::Duration,
) -> std::process::Output {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    const POLL_INTERVAL: Duration = Duration::from_millis(10);

    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn child process");
    let drain = |pipe: Option<Box<dyn Read + Send>>| {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                pipe.read_to_end(&mut bytes).expect("read child output");
            }
            bytes
        })
    };
    let stdout = drain(
        child
            .stdout
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn Read + Send>),
    );
    let stderr = drain(
        child
            .stderr
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn Read + Send>),
    );
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child process") {
            break status;
        }
        if started.elapsed() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child process did not exit within {deadline:?}");
        }
        std::thread::sleep(POLL_INTERVAL);
    };
    std::process::Output {
        status,
        stdout: stdout.join().expect("join stdout reader"),
        stderr: stderr.join().expect("join stderr reader"),
    }
}

/// Returns the StudioFS workspace root for helper calls made from this crate.
#[must_use]
pub fn workspace_root() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(resolve_workspace_root).as_path()
}

/// Creates a temporary directory under the Cargo target directory.
///
/// `CARGO_TARGET_DIR` is honored when set; otherwise the workspace `target/`
/// directory is used.
///
/// The returned [`tempfile::TempDir`] removes its directory when dropped.
pub fn workspace_target_tempdir(prefix: &str) -> tempfile::TempDir {
    let temp_root = workspace_target_test_root();
    std::fs::create_dir_all(temp_root).expect("create workspace target test dir");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(temp_root)
        .expect("create workspace target tempdir")
}

/// Returns a unique path under the Cargo target directory.
///
/// `CARGO_TARGET_DIR` is honored when set; otherwise the workspace `target/`
/// directory is used.
///
/// This is for tests that need to hand an artifact root path to code that
/// creates the directory itself instead of owning a [`tempfile::TempDir`].
#[must_use]
pub fn workspace_target_temp_path(prefix: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_root = workspace_target_test_root();
    std::fs::create_dir_all(temp_root).expect("create workspace target test dir");
    temp_root.join(format!(
        "{prefix}{}-{}-{count}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default()
    ))
}

fn resolve_workspace_root() -> PathBuf {
    if let Some(root) = std::env::var_os("CARGO_WORKSPACE_DIR") {
        return PathBuf::from(root);
    }

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    if manifest_dir.exists() {
        return manifest_dir
            .parent()
            .and_then(Path::parent)
            .expect("studiofs-test-support is nested under workspace crates/")
            .to_path_buf();
    }

    std::env::current_dir()
        .ok()
        .and_then(discover_workspace_root_from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn discover_workspace_root_from(mut current: PathBuf) -> Option<PathBuf> {
    loop {
        let manifest = current.join("Cargo.toml");
        match std::fs::read_to_string(&manifest) {
            Ok(content) if content.contains("[workspace]") => return Some(current),
            _ => {}
        }

        if !current.pop() {
            return None;
        }
    }
}

fn workspace_target_test_root() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        cargo_target_dir(std::env::var_os("CARGO_TARGET_DIR")).join(TARGET_TEST_DIR)
    })
    .as_path()
}

fn cargo_target_dir(cargo_target_dir: Option<std::ffi::OsString>) -> PathBuf {
    let path = cargo_target_dir
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace_root().join("target"));
    if path.is_relative() {
        workspace_root().join(path)
    } else {
        path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_path_dsn_confines_url_and_key_value_dsns() {
        for dsn in [
            "postgres://user@127.0.0.1:5432/db",
            "postgres://user@127.0.0.1:5432/db?sslmode=disable",
            "host=127.0.0.1 port=5432 user=postgres dbname=db sslmode=disable",
            "postgresql://user@127.0.0.1:5432/db?options=-csearch_path%3Dpublic",
            "host=127.0.0.1 user=postgres dbname=db options='-csearch_path=public'",
        ] {
            let config: tokio_postgres::Config = search_path_dsn(dsn, "sfs_test_x")
                .parse()
                .unwrap_or_else(|error| panic!("{dsn}: {error}"));
            assert_eq!(
                config.get_options(),
                Some("-csearch_path=sfs_test_x"),
                "{dsn}"
            );
            assert_eq!(config.get_dbname(), Some("db"), "{dsn}");
        }
    }

    #[test]
    fn copy_file_contents_keeps_destination_writable_for_read_only_source() {
        let temp = workspace_target_tempdir("helper-copy-");
        let source = temp.path().join("source");
        let destination = temp.path().join("destination");
        std::fs::write(&source, b"fixture").unwrap();
        let original_permissions = std::fs::metadata(&source).unwrap().permissions();
        let mut read_only_permissions = original_permissions.clone();
        read_only_permissions.set_readonly(true);
        std::fs::set_permissions(&source, read_only_permissions).unwrap();

        let copy_result = copy_file_contents(&source, &destination);
        let _ = std::fs::set_permissions(&source, original_permissions);
        assert_eq!(copy_result.unwrap(), 7);
        assert_eq!(std::fs::read(&destination).unwrap(), b"fixture");

        let mut copied_file = std::fs::OpenOptions::new()
            .append(true)
            .open(&destination)
            .unwrap();
        copied_file.write_all(b"!").unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"fixture!");
    }

    #[test]
    fn mark_redb_repair_required_validates_magic_and_sets_recovery_flags() {
        let temp = workspace_target_tempdir("helper-redb-marker-");
        let redb_path = temp.path().join("valid.redb");
        let mut header = REDB_MAGIC.to_vec();
        header.push(0b101);
        std::fs::write(&redb_path, header).unwrap();

        mark_redb_repair_required(&redb_path).unwrap();
        assert_eq!(std::fs::read(&redb_path).unwrap()[9], 0b011);

        let other_path = temp.path().join("other-file");
        let other_file = b"not a redb database";
        std::fs::write(&other_path, other_file).unwrap();
        let error = mark_redb_repair_required(&other_path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&other_path).unwrap(), other_file);
    }

    #[test]
    fn workspace_target_tempdir_creates_dir_under_workspace_target() {
        let temp = workspace_target_tempdir("helper-");

        assert!(temp.path().starts_with(workspace_target_test_root()));
    }

    #[test]
    fn workspace_target_temp_path_returns_path_under_workspace_target() {
        let path = workspace_target_temp_path("helper-");

        assert!(path.starts_with(workspace_target_test_root()));
    }

    #[test]
    fn workspace_target_temp_path_returns_unique_paths() {
        let first = workspace_target_temp_path("helper-");
        let second = workspace_target_temp_path("helper-");

        assert_ne!(first, second);
    }

    #[test]
    fn cargo_target_dir_prefers_absolute_cargo_target_dir_override() {
        let override_dir = workspace_root().join("custom-target");

        assert_eq!(
            cargo_target_dir(Some(override_dir.clone().into_os_string())),
            override_dir
        );
    }

    #[test]
    fn cargo_target_dir_resolves_relative_override_from_workspace_root() {
        let override_dir = PathBuf::from("custom-target");

        assert_eq!(
            cargo_target_dir(Some(override_dir.clone().into_os_string())),
            workspace_root().join(override_dir)
        );
    }

    #[test]
    fn cargo_target_dir_defaults_to_workspace_target() {
        assert_eq!(cargo_target_dir(None), workspace_root().join("target"));
    }

    #[test]
    fn discover_workspace_root_walks_up_from_crate_directory() {
        let temp = workspace_target_tempdir("workspace-discovery-");
        let workspace = temp.path();
        let crate_dir = workspace.join("crates").join("member");
        std::fs::create_dir_all(&crate_dir).expect("create fake crate dir");
        std::fs::write(workspace.join("Cargo.toml"), "[workspace]\n").expect("write manifest");
        std::fs::write(
            crate_dir.join("Cargo.toml"),
            "[package]\nname = \"member\"\n",
        )
        .expect("write crate manifest");

        assert_eq!(
            discover_workspace_root_from(crate_dir).as_deref(),
            Some(workspace)
        );
    }
}
