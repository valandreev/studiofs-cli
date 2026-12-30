//! External attachment control through the live mount. The mount validates the
//! source, permissions and path. This side only collects input, and collects
//! credentials only after the mount reports that it could accept them.
use super::{mounted_runtime::normalize_path_for_compare, utils};
use crate::diagnostics::{
    ByosAttachmentStatus, ByosFailure, ByosOperation, LocalDiagnosticsClient,
    LocalDiagnosticsDiscovery, discover_local_sessions_read_only,
};
use anyhow::{Context, Result, anyhow, ensure};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

const ACCESS_KEY_ENV: &str = "STUDIOFS_BYOS_ACCESS_KEY";
const SECRET_KEY_ENV: &str = "STUDIOFS_BYOS_SECRET_KEY";
/// Two provider keys and their line endings.
const MAX_CREDENTIALS_BYTES: u64 = 16 * 1024;

#[derive(clap::Args)]
#[command(after_long_help = "\
CREDENTIALS
  Use a separate key pair with list and read access to the prefix only. Give it
  in exactly one of these ways:

    --credentials-file <PATH>   first line access key, second line secret key;
                                use - to read the two lines from stdin
    STUDIOFS_BYOS_ACCESS_KEY and STUDIOFS_BYOS_SECRET_KEY
    --access-key and --secret-key

  WARNING: command-line arguments are visible to other local users in the
  process list and usually stay in the shell history. Prefer a private file or
  stdin on shared machines.

  The keys are stored encrypted with the volume and are never shown again.")]
pub(crate) struct ByosConnectArgs {
    /// Absolute path of a new entry inside a live mount
    #[arg(value_name = "mounted-path")]
    path: PathBuf,

    /// S3 endpoint origin, for example <https://s3.eu-central-003.backblazeb2.com>
    #[arg(long)]
    endpoint: String,

    /// Source bucket
    #[arg(long)]
    bucket: String,

    /// Source prefix; the whole bucket if omitted
    #[arg(long, default_value = "")]
    prefix: String,

    /// S3 region (defaults to us-east-1 for S3-compatible services)
    #[arg(long, default_value = "")]
    region: String,

    /// S3 access key ID (visible in the process list and shell history)
    #[arg(long, requires = "secret_key", conflicts_with = "credentials_file")]
    access_key: Option<String>,

    /// S3 secret access key (visible in the process list and shell history)
    #[arg(long, requires = "access_key", conflicts_with = "credentials_file")]
    secret_key: Option<String>,

    /// File with the access key and the secret key on two lines, or - for stdin
    #[arg(long, value_name = "PATH")]
    credentials_file: Option<PathBuf>,
}

#[derive(clap::Args)]
pub(crate) struct ByosPathArgs {
    /// Absolute path of the attachment inside a live mount
    #[arg(value_name = "mounted-path")]
    path: PathBuf,
}

impl std::fmt::Debug for ByosConnectArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ByosConnectArgs").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ByosPathArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ByosPathArgs").finish_non_exhaustive()
    }
}

#[derive(Clone, Copy)]
enum Control {
    Change,
    Refresh,
}

fn live_target(path: &Path, control: Control) -> Result<(LocalDiagnosticsClient, String)> {
    let sessions = discover_local_sessions_read_only()
        .map_err(|_| anyhow!("BYOS unavailable. Check live mount discovery."))?;
    let (session, path) = target(path, sessions, control)?;
    Ok((LocalDiagnosticsClient::new(session), path))
}

impl ByosConnectArgs {
    pub(super) fn execute(&self) -> Result<i32> {
        let (client, path) = live_target(&self.path, Control::Change)?;
        let row = crate::runtime_bridge::block_on(async {
            client.byos(ByosOperation::Check).await?;
            let (access_key, secret_key) = self.credentials(|name| std::env::var(name).ok())?;
            client
                .byos(ByosOperation::Connect {
                    path,
                    endpoint: self.endpoint.clone(),
                    region: self.region.clone(),
                    bucket: self.bucket.clone(),
                    prefix: self.prefix.clone(),
                    access_key,
                    secret_key,
                })
                .await
        })?;
        println!("{}", report("Connected", &row.ok_or_else(unanswered)?));
        Ok(0)
    }

    // Never include file content or a parser position in an error.
    fn credentials(&self, env: impl Fn(&str) -> Option<String>) -> Result<(String, String)> {
        if let (Some(access), Some(secret)) = (&self.access_key, &self.secret_key) {
            return Ok((access.clone(), secret.clone()));
        }
        if let Some(path) = &self.credentials_file {
            if path.as_os_str() == "-" {
                return pair(std::io::stdin().lock());
            }
            let file = std::fs::File::open(path).context("open the credentials file")?;
            return pair(file);
        }
        match (env(ACCESS_KEY_ENV), env(SECRET_KEY_ENV)) {
            (Some(access), Some(secret)) => Ok((access, secret)),
            (Some(_), None) | (None, Some(_)) => {
                Err(anyhow!("Set both {ACCESS_KEY_ENV} and {SECRET_KEY_ENV}."))
            }
            (None, None) => Err(anyhow!(
                "No credentials given. Use --credentials-file, {ACCESS_KEY_ENV} with \
                     {SECRET_KEY_ENV}, or --access-key with --secret-key."
            )),
        }
    }
}

fn pair(source: impl Read) -> Result<(String, String)> {
    let mut text = String::new();
    source
        .take(MAX_CREDENTIALS_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|_| anyhow!("Could not read the credentials."))?;
    ensure!(
        text.len() <= MAX_CREDENTIALS_BYTES as usize,
        "Credentials file is too large."
    );
    let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    match (lines.next(), lines.next(), lines.next()) {
        (Some(access), Some(secret), None) => Ok((access.into(), secret.into())),
        _ => Err(anyhow!(
            "Credentials need exactly two lines: the access key, then the secret key."
        )),
    }
}

impl ByosPathArgs {
    pub(super) fn refresh(&self) -> Result<i32> {
        let (client, path) = live_target(&self.path, Control::Refresh)?;
        crate::runtime_bridge::block_on(client.byos(ByosOperation::Refresh { path }))?;
        println!(
            "Cleared this mount's cached listings and file metadata. Reopen the directory to see changes."
        );
        Ok(0)
    }

    pub(super) fn disconnect(&self) -> Result<i32> {
        let (client, path) = live_target(&self.path, Control::Change)?;
        let row = crate::runtime_bridge::block_on(client.byos(ByosOperation::Disconnect { path }))?;
        println!("{}", report("Disconnected", &row.ok_or_else(unanswered)?));
        println!(
            "External objects were not changed. Revoke the provider key if it is no longer needed."
        );
        Ok(0)
    }
}

fn unanswered() -> anyhow::Error {
    ByosFailure::Unknown.error().into()
}

fn report(action: &str, row: &ByosAttachmentStatus) -> String {
    let mut text = format!(
        "{action} {:?}  id={} generation={} bucket={:?} prefix={:?}",
        row.path, row.attachment_id, row.generation, row.bucket, row.prefix
    );
    if row.skipped_incompatible_names > 0 {
        text.push_str(&format!(
            "\nSkipped {} incompatible or ambiguous names. See `studiofs status`.",
            row.skipped_incompatible_names
        ));
    }
    text
}

// Match lexically. Even canonicalizing a parent could trigger mounted IO.
fn target(
    path: &Path,
    sessions: Vec<LocalDiagnosticsDiscovery>,
    control: Control,
) -> Result<(LocalDiagnosticsDiscovery, String)> {
    let invalid = || anyhow!("BYOS unavailable. Specify an absolute path inside a live mount.");
    ensure!(
        path.is_absolute() && !path.components().any(|c| c == Component::ParentDir),
        invalid()
    );
    let normalized = normalize_path_for_compare(path).ok_or_else(invalid)?;
    let (depth, session) = sessions
        .into_iter()
        .filter_map(|session| {
            let base = normalize_path_for_compare(Path::new(&session.mount_point))?;
            Path::new(&normalized)
                .starts_with(&base)
                .then(|| (Path::new(&base).components().count(), session))
        })
        .max_by_key(|(depth, session)| {
            (*depth, utils::is_live_session(session), !session.read_only)
        })
        .ok_or_else(invalid)?;
    ensure!(utils::is_live_session(&session), invalid());
    ensure!(
        matches!(control, Control::Refresh) || !session.read_only,
        "Changing attachments requires a writable live mount."
    );
    let original = utils::normalize_mount_point(path.to_str().ok_or_else(invalid)?);
    let components: Vec<_> = Path::new(&original)
        .components()
        .skip(depth)
        .filter_map(|part| match part {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    ensure!(!components.is_empty(), invalid());
    Ok((session, components.join("/")))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::diagnostics::LocalDiagnosticsEndpoint;

    fn arguments(extra: &[&str]) -> ByosConnectArgs {
        use clap::Parser;
        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            args: ByosConnectArgs,
        }
        let base = [
            "byos-connect",
            "/mount/slot",
            "--endpoint",
            "http://e",
            "--bucket",
            "b",
        ];
        Wrapper::parse_from(base.iter().chain(extra)).args
    }

    #[test]
    fn byos_credentials_come_from_one_source_and_never_reach_errors() {
        let dir = studiofs_test_support::workspace_target_tempdir("byos-keys-");
        let file = dir.path().join("keys");
        let none = |_: &str| None;
        let env = |name: &str| Some(format!("env-{}", name.len()));
        let expected = |a: &str, b: &str| (a.to_owned(), b.to_owned());

        let argv = arguments(&["--access-key", "ak", "--secret-key", "sk"]);
        assert_eq!(argv.credentials(env).unwrap(), expected("ak", "sk"));
        assert!(!format!("{argv:?}").contains("sk"));

        let args = arguments(&["--credentials-file", file.to_str().unwrap()]);
        std::fs::write(&file, "ak\r\nsecret/with+signs=\r\n\n").unwrap();
        assert_eq!(
            args.credentials(env).unwrap(),
            expected("ak", "secret/with+signs=")
        );
        for content in ["", "only-one", "a\nsecret-marker\nc"] {
            std::fs::write(&file, content).unwrap();
            let error = format!("{:#}", args.credentials(env).unwrap_err());
            assert!(
                error.contains("two lines") && !error.contains("marker"),
                "{error}"
            );
        }

        // Oversized credentials file must be rejected rather than silently truncated.
        let oversized = format!("ak\n{}\n", "s".repeat(MAX_CREDENTIALS_BYTES as usize + 64));
        std::fs::write(&file, oversized).unwrap();
        let error = format!("{:#}", args.credentials(env).unwrap_err());
        assert!(!error.contains("ssss"), "{error}");

        // Setting only one of the two env vars reports a clear error.
        let only_access = |name: &str| (name == ACCESS_KEY_ENV).then(|| "ak".to_owned());
        let error = arguments(&[])
            .credentials(only_access)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(ACCESS_KEY_ENV)
                && error.contains(SECRET_KEY_ENV)
                && error.contains("both"),
            "{error}"
        );

        assert_eq!(
            arguments(&[]).credentials(env).unwrap(),
            expected("env-24", "env-24")
        );
        let error = arguments(&[]).credentials(none).unwrap_err().to_string();
        assert!(error.contains("--credentials-file") && error.contains(ACCESS_KEY_ENV));
    }

    #[test]
    fn byos_routes_only_inside_the_deepest_writable_live_mount() {
        let mut session = LocalDiagnosticsDiscovery {
            protocol_version: 5,
            session_id: "session".into(),
            volume: "volume".into(),
            volume_uuid: "id".into(),
            bridge: "test".into(),
            mount_point: "/mount".into(),
            pid: 1,
            cache_path: "/cache/id".into(),
            read_only: false,
            started_unix_ms: 0,
            endpoint: LocalDiagnosticsEndpoint::UnixSocket {
                path: "unused".into(),
            },
            auth_token: "fixture".into(),
        };
        for path in ["slot", "/mount", "/mount2/slot", "/mount/../slot"] {
            assert!(target(Path::new(path), vec![session.clone()], Control::Change).is_err());
        }
        // Same-depth tie prefers the live writable session over a stale or read-only duplicate.
        let mut stale_same_depth = session.clone();
        stale_same_depth.read_only = true;
        stale_same_depth.session_id = "ro".into();
        let (picked, rel) = target(
            Path::new("/mount/slot"),
            vec![session.clone(), stale_same_depth],
            Control::Change,
        )
        .unwrap();
        assert_eq!(
            (picked.session_id.as_str(), rel.as_str()),
            ("session", "slot")
        );

        let outer = session.clone();
        session.mount_point = "/mount/nested".into();
        let path = Path::new("/mount/nested/Renders/Slot ");
        let resolve = |inner| target(path, vec![inner, outer.clone()], Control::Change);
        assert_eq!(resolve(session.clone()).unwrap().1, "Renders/Slot ");
        session.read_only = true;
        assert!(target(path, vec![session.clone()], Control::Refresh).is_ok());
        assert!(resolve(session.clone()).is_err());
        session.read_only = false;
        session.cache_path = "/cache/snapshot-v2/mount-runtime/smount-test".into();
        assert!(target(path, vec![session.clone()], Control::Refresh).is_err());
        assert!(resolve(session).is_err());
    }
}
