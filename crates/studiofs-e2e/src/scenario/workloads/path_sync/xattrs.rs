//! Probe the public command-line tools against the mount, then copy off-mount
//! so a leaked reserved name cannot be hidden by StudioFS on the destination.
use super::*;
use crate::infra::{CommandOutput, CommandSpec};

const CONTROL: &str = "user.sfs-control";
const NAMES: [&str; 4] = [
    "user.studiofs.sync_state",
    "user.studiofs.logical_bytes",
    "user.studiofs.cached_bytes",
    "user.studiofs.pending_bytes",
];

fn tool(program: &str, args: &[&str], path: &Path) -> Check<CommandOutput> {
    let mut args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    args.push(path.display().to_string());
    SystemCommandExecutor
        .run(&CommandSpec {
            program: program.into(),
            args,
            env: vec![("LC_ALL".into(), "C".into())],
            cwd: None,
            timeout: Some(Duration::from_secs(30)),
        })
        .map_err(|e| fail(format!("{program} failed to run ({})", e.kind())))
}

fn success(program: &str, args: &[&str], path: &Path) -> Check<String> {
    let out = tool(program, args, path)?;
    if out.status != 0 {
        return Err(fail(format!("{program} exited {}", out.status)));
    }
    Ok(out.stdout)
}

fn read(path: &Path, name: &str) -> Check<String> {
    #[cfg(target_os = "linux")]
    return success("getfattr", &["--only-values", "-n", name], path);
    #[cfg(target_os = "macos")]
    {
        let printed = success("xattr", &["-p", name], path)?;
        Ok(printed.strip_suffix('\n').unwrap_or(&printed).to_owned())
    }
}

fn listing_ok(output: &str) -> bool {
    output.lines().any(|line| line == CONTROL)
        && !output
            .lines()
            .any(|line| line.starts_with("user.studiofs."))
}

fn ordinary(path: &Path, value: &str) -> Check {
    #[cfg(target_os = "linux")]
    let listing = success("getfattr", &["--absolute-names", "-m", "-"], path)?;
    #[cfg(target_os = "macos")]
    let listing = success("xattr", &[], path)?;
    if !listing_ok(&listing) || read(path, CONTROL)? != value {
        return Err(fail("reserved xattr listed or ordinary xattr lost"));
    }
    Ok(())
}

fn mutations(path: &Path, value: &str) -> Check {
    #[cfg(target_os = "linux")]
    success("setfattr", &["-n", CONTROL, "-v", value], path)?;
    #[cfg(target_os = "macos")]
    success("xattr", &["-w", CONTROL, value], path)?;
    for name in NAMES
        .into_iter()
        .chain(["user.studiofs.scratch", "user.studiofs.future"])
    {
        #[cfg(target_os = "linux")]
        let attempts = [
            tool("setfattr", &["-n", name, "-v", "overwrite"], path)?,
            tool("setfattr", &["-x", name], path)?,
        ];
        #[cfg(target_os = "macos")]
        let attempts = [
            tool("xattr", &["-w", name, "overwrite"], path)?,
            tool("xattr", &["-d", name], path)?,
        ];
        for (verb, out) in ["set", "remove"].into_iter().zip(attempts) {
            if out.status == 0 || !out.stderr.contains("Operation not permitted") {
                return Err(fail(format!("{verb} {name} did not return EPERM")));
            }
        }
    }
    ordinary(path, value)
}

fn sample(ctx: &ScenarioContext, path: &Path, size: usize, state: &str) -> Check {
    let deadline = Instant::now() + LIMIT;
    loop {
        let [sync, logical, cached, pending] = NAMES.map(|name| read(path, name));
        let sync = sync?;
        let logical = logical?;
        let cached = cached?;
        let pending = pending?;
        // This isolated tree has a single small, fully resident object.
        let matched = sync == state
            && logical == size.to_string()
            && cached == size.to_string()
            && pending
                == if state == "local" {
                    size.to_string()
                } else {
                    "0".into()
                };
        if matched || Instant::now() >= deadline {
            record(
                ctx,
                "xattrs",
                json!({"expected":state, "directory":size==0, "matched":matched,
                "logical":logical.parse::<u64>().ok(),"cached":cached.parse::<u64>().ok(),
                "pending":pending.parse::<u64>().ok()}),
            )?;
            return if matched {
                Ok(())
            } else {
                Err(fail(format!("virtual attributes did not reach {state}")))
            };
        }
        thread::sleep(POLL);
    }
}

fn rsync_flags(mut dry_run: impl FnMut(&[&str]) -> Check<i32>) -> Check<Vec<&'static str>> {
    let standard = vec!["-aX"];
    let short_status = dry_run(&standard)?;
    if short_status == 0 {
        return Ok(standard);
    }
    // Apple openrsync supports the long option. -E can mean executability.
    let extended = vec!["-a", "--extended-attributes"];
    let long_status = dry_run(&extended)?;
    if long_status == 0 {
        return Ok(extended);
    }
    Err(fail(format!(
        "rsync xattr dry runs failed (-aX exited {short_status}, -a --extended-attributes exited {long_status})"
    )))
}

pub(super) fn probe(f: &mut Fixture<'_>) -> Check {
    let metadata = metadata_service_name(f.ctx);
    let tree = f.clients.client_at(0)?.mount_point.join(TREE);
    let file = tree.join("sample.bin");
    let payload = b"one resident object\0with an odd EOF";
    f.stop(RUSTFS_SERVICE_NAME)?;
    f.stop(metadata)?;
    write_mounted_file_with_readback(file.clone(), payload, "xattr fixture", true)?;
    mutations(&tree, "directory")?;
    mutations(&file, "file")?;
    record(
        f.ctx,
        "reserved-mutations-denied",
        json!({"set":"EPERM","remove":"EPERM"}),
    )?;
    sample(f.ctx, &tree, 0, "local")?;
    sample(f.ctx, &file, payload.len(), "local")?;
    f.start(RUSTFS_SERVICE_NAME)?;
    f.start(metadata)?;
    Wait::spawn(f, TREE, 180)?.finish("xattr-barrier", 0)?;
    sample(f.ctx, &tree, 0, "synced")?;
    sample(f.ctx, &file, payload.len(), "synced")?;
    ordinary(&tree, "directory")?;
    ordinary(&file, "file")?;

    // Probe only empty off-mount directories. Never retry a failed mount copy.
    let rsync = rsync_flags(|flags| {
        let src = tempfile::tempdir_in(&f.ctx.scenario_dir)?;
        let dst = tempfile::tempdir_in(&f.ctx.scenario_dir)?;
        let mut args = flags.to_vec();
        let source = src.path().display().to_string();
        args.extend(["-n", &source]);
        Ok(tool("rsync", &args, dst.path())?.status)
    })?;
    let source = tree.display().to_string();
    for (program, mut args) in [("cp", vec!["-a"]), ("rsync", rsync)] {
        let destination = f.ctx.scenario_dir.join(program);
        fs::create_dir(&destination)?;
        args.push(&source);
        success(program, &args, &destination)?;
        let copy = destination.join(TREE);
        ordinary(&copy, "directory")?;
        ordinary(&copy.join("sample.bin"), "file")?;
        if fs::read(copy.join("sample.bin"))? != payload {
            return Err(fail(format!("{program} changed payload or EOF")));
        }
        record(
            f.ctx,
            "copy",
            json!({"tool":program,"ordinary":true,"reserved":false}),
        )?;
    }
    record(
        f.ctx,
        "copies-verified",
        json!({"sha256":bytes_sha256(payload)}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rsync_prefers_standard_xattrs() {
        assert_eq!(rsync_flags(|_| Ok(0)).unwrap(), ["-aX"]);
    }

    #[test]
    fn rsync_accepts_openrsync_extended_attributes() {
        let flags = rsync_flags(|args| match args {
            ["-a", "--extended-attributes"] => Ok(0),
            _ => Ok(1),
        });
        assert_eq!(flags.unwrap(), ["-a", "--extended-attributes"]);
    }

    #[test]
    fn rsync_rejects_executability_alone() {
        let flags = rsync_flags(|args| match args {
            ["-aE"] | ["-a", "-E"] => Ok(0),
            _ => Ok(1),
        });
        assert!(flags.is_err());
    }

    #[test]
    fn rsync_propagates_probe_errors() {
        let flags = rsync_flags(|args| match args {
            ["-aX"] => Err(fail("probe failed")),
            _ => Ok(0),
        });
        assert!(flags.is_err());
    }

    #[test]
    fn listing_needs_a_control_and_hides_the_whole_prefix() {
        assert!(listing_ok(
            "# file: example\nuser.sfs-control\nuser.studiofs2.tag\n"
        ));
        assert!(!listing_ok(""));
        assert!(!listing_ok("user.sfs-control\nuser.studiofs.future\n"));
        assert!(!listing_ok("user.sfs-control\nuser.studiofs.sync_state\n"));
    }
}
