use super::*;
use crate::cli::mounted_runtime::MountedRuntimeInfo;
use crate::diagnostics::LocalDiagnosticsDiscovery;
use std::path::Path;

fn separator(byte: u8, windows: bool) -> bool {
    byte == b'/' || (windows && byte == b'\\')
}

fn drive_prefix(bytes: &[u8]) -> bool {
    bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
}

fn check(raw: &[u8], windows: bool) -> Result<(), Failure> {
    let drive = raw.strip_prefix(br"\\?\").unwrap_or(raw);
    if raw.is_empty()
        || raw.contains(&0)
        || raw
            .split(|b| separator(*b, windows))
            .any(|part| part == b"..")
        || (windows && drive_prefix(drive) && !drive.get(2).is_some_and(|b| separator(*b, true)))
    {
        return Err(Failure::Invalid);
    }
    Ok(())
}

fn components(raw: &[u8], windows: bool) -> Vec<&[u8]> {
    let mut parts: Vec<_> = raw
        .split(|b| separator(*b, windows))
        .filter(|p| !p.is_empty() && *p != b".")
        .collect();
    if windows && raw.starts_with(br"\\?\") {
        parts.remove(0);
        if parts
            .first()
            .is_some_and(|p| p.eq_ignore_ascii_case(b"UNC"))
        {
            parts.remove(0);
        }
    }
    parts
}

fn relative(parts: &[&[u8]], windows: bool) -> Result<Vec<u8>, Failure> {
    if parts
        .iter()
        .any(|part| part.len() > 255 || (windows && part.contains(&b':')))
    {
        return Err(Failure::Invalid);
    }
    if parts.is_empty() {
        return Ok(b".".to_vec());
    }
    Ok(parts.join(&b'/'))
}

fn deepest<'a>(
    raw: &[u8],
    mounts: &'a [MountedRuntimeInfo],
    windows: bool,
) -> Result<(&'a MountedRuntimeInfo, Vec<u8>), Failure> {
    let target = components(raw, windows);
    let mut best = None;
    for mount in mounts {
        let base = mount.mount_point.as_os_str().as_encoded_bytes();
        let prefix = components(base, windows);
        if prefix.len() > target.len() || base.is_empty() {
            continue;
        }
        let matches = prefix.iter().zip(&target).all(|(left, right)| {
            left == right
                || (windows
                    && String::from_utf8_lossy(left).to_lowercase()
                        == String::from_utf8_lossy(right).to_lowercase())
        });
        if matches && best.is_none_or(|(_, depth)| prefix.len() > depth) {
            best = Some((mount, prefix.len()));
        }
    }
    let (mount, depth) = best.ok_or(Failure::Gone)?;
    Ok((mount, relative(&target[depth..], windows)?))
}

pub(super) async fn resolve(
    root: &Path,
    target: &Path,
    subpath: Option<&Path>,
) -> Result<(LocalDiagnosticsDiscovery, Vec<u8>), Failure> {
    let windows = cfg!(windows);
    let raw = target.as_os_str().as_encoded_bytes();
    check(raw, windows)?;
    if raw == b"." || raw.iter().any(|b| separator(*b, windows)) {
        if subpath.is_some() {
            return Err(Failure::Invalid);
        }
        // Lexical only. In particular, never resolve a symlink via the kernel.
        let absolute = std::path::absolute(target).map_err(|_| Failure::Invalid)?;
        let mounts = path_sync::locked_mounts(root).map_err(|err| {
            if err.exit == 3 {
                Failure::Gone
            } else {
                Failure::Search
            }
        })?;
        let (mount, path) = deepest(absolute.as_os_str().as_encoded_bytes(), &mounts, windows)?;
        let d = LocalEvidenceReader::path_session(root, &mount.volume)
            .await
            .ok_or(Failure::Gone)?;
        if d.pid != mount.pid || Path::new(&d.mount_point) != mount.mount_point {
            return Err(Failure::Gone);
        }
        return Ok((d, path));
    }
    let volume = target.to_str().ok_or(Failure::Invalid)?;
    utils::validate_volume_name(volume).map_err(|_| Failure::Invalid)?;
    let raw = subpath
        .map(|p| p.as_os_str().as_encoded_bytes())
        .unwrap_or(b".");
    check(raw, windows)?;
    if separator(raw[0], windows) || (windows && drive_prefix(raw)) {
        return Err(Failure::Invalid);
    }
    let path = relative(&components(raw, windows), windows)?;
    let d = LocalEvidenceReader::path_session(root, volume)
        .await
        .ok_or(Failure::Gone)?;
    Ok((d, path))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mount(point: &str) -> MountedRuntimeInfo {
        MountedRuntimeInfo {
            mount_point: point.into(),
            pid: 1,
            volume: "shots".into(),
            cache_path: None,
        }
    }

    #[test]
    fn deepest_match_preserves_raw_spelling_and_component_boundaries() {
        let mounts = [
            mount("/render"),
            mount("/render/seq"),
            mount("/render/sequence"),
        ];
        let (m, path) = deepest(b"/render//seq/./Frame\xff.exr", &mounts, false).unwrap();
        assert_eq!(m.mount_point, Path::new("/render/seq"));
        assert_eq!(path, b"Frame\xff.exr");
        assert_eq!(deepest(b"/render/seq2", &mounts, false).unwrap().1, b"seq2");
        assert!(deepest(b"/render-old/seq", &mounts, false).is_err());
        assert_eq!(deepest(b"/render/x\\a", &mounts, false).unwrap().1, b"x\\a");
    }

    #[test]
    fn windows_drive_and_unc_prefixes_retain_search_spelling() {
        let mounts = [
            mount("C:"),
            mount(r"C:\Render"),
            mount(r"\\Server\Share\Render"),
        ];
        for target in [
            br"c:\RENDER/Shot\Frame".as_slice(),
            br"\\?\C:\render\Shot\Frame",
            br"\\?\UNC\server\share\RENDER\Shot\Frame",
            br"//Server/Share/Render/Shot/Frame",
        ] {
            assert_eq!(deepest(target, &mounts, true).unwrap().1, b"Shot/Frame");
        }
        assert_eq!(deepest(br"c:\", &mounts, true).unwrap().1, b".");
        for bad in [
            br"c:".as_slice(),
            br"D:relative",
            br"C:\a\..\b",
            br"\\?\C:relative",
            br"c:/..\b",
        ] {
            assert!(check(bad, true).is_err(), "{bad:?}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bare_names_and_explicit_paths_never_fall_back_to_each_other() {
        use crate::diagnostics::{sample_discovery, test_endpoint};
        use std::fs;
        let dir = studiofs_test_support::workspace_target_tempdir("find-target-");
        let records = dir.path().join("mounts");
        fs::create_dir(&records).unwrap();
        let cwd = std::env::current_dir().unwrap();
        let register = |point: PathBuf, volume: &str| {
            let mut d = sample_discovery(5);
            d.mount_point = point.to_str().unwrap().to_owned();
            d.volume = volume.to_owned();
            d.volume_uuid = format!("id-{volume}");
            d.endpoint = test_endpoint(&records, &d.mount_point, d.pid);
            let file =
                |suffix| utils::mount_record_path_in_mounts_dir(&records, &d.mount_point, suffix);
            let lock = fs::File::create(file("lock")).unwrap();
            lock.lock().unwrap();
            let record = serde_json::json!({"volume":volume,"pid":d.pid,"mount_point":point,"status":"mounted","diagnostics":d});
            fs::write(file("json"), record.to_string()).unwrap();
            lock
        };
        let _outer = register(cwd.clone(), "outer");
        let _inner = register(cwd.join("seq"), "inner");
        for (arg, subpath, volume, rel) in [
            (".", None, "outer", "."),
            ("inner", None, "inner", "."),
            ("./inner", None, "outer", "inner"),
            ("seq/Take", None, "inner", "Take"),
            ("./seq", None, "inner", "."),
            ("outer", Some("seq/Take"), "outer", "seq/Take"),
        ] {
            let (d, path) = resolve(dir.path(), Path::new(arg), subpath.map(Path::new))
                .await
                .unwrap();
            assert_eq!(d.volume, volume);
            assert_eq!(path, rel.as_bytes());
        }
        assert!(matches!(
            resolve(dir.path(), Path::new("seq"), None).await,
            Err(Failure::Gone)
        ));
    }
}
