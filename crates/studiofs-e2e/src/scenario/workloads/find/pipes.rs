//! The usual command executor decodes stdout as UTF-8. Own these raw pipes
//! through EOF, including the two intentionally paused consumers.
use super::*;
use crate::process_job::{ChildJob, wait_for_child_exit};
use std::process::{Child, ChildStdout, Command, Stdio};

struct Process {
    child: Child,
    job: ChildJob,
}

impl Process {
    fn spawn(mut cmd: Command) -> Check<Self> {
        ChildJob::prepare_command(&mut cmd)?;
        let mut child = cmd.spawn()?;
        match ChildJob::assign_to_child(&child) {
            Ok(job) => Ok(Self { child, job }),
            Err(e) => {
                let _ = child.kill();
                let _ = wait_for_child_exit(&mut child, CHILD_TERMINATION_GRACE);
                Err(e.into())
            }
        }
    }

    fn search(p: &Probe, path: &str, flags: &[&str]) -> Check<(Self, ChildStdout)> {
        let mut cmd = Command::new(&p.cli.program);
        cmd.args(["find", &p.volume, path, "--print0"])
            .args(flags)
            .envs(p.cli.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        let mut process = Self::spawn(cmd)?;
        let pipe = process
            .child
            .stdout
            .take()
            .ok_or_else(|| fail("missing Find pipe"))?;
        Ok((process, pipe))
    }

    fn finish(mut self) -> Check {
        if !wait_for_child_exit(&mut self.child, LIMIT)? || !self.child.wait()?.success() {
            return Err(fail("Find or stat process timed out or failed"));
        }
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.job.force_kill();
            let _ = wait_for_child_exit(&mut self.child, CHILD_TERMINATION_GRACE);
        }
    }
}

fn drain(mut pipe: ChildStdout) -> Check<Vec<u8>> {
    run_bounded_mounted_io("consume Find pipe", LIMIT, move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes)?;
        Ok(bytes)
    })
}

pub(super) fn check_nul(output: &[u8], expected: &[&[u8]]) -> Check {
    let Some(body) = output.strip_suffix(&[0]) else {
        return Err(fail("missing final NUL"));
    };
    if !body.split(|b| *b == 0).eq(expected.iter().copied()) {
        return Err(fail("wrong NUL-delimited path bytes or count"));
    }
    Ok(())
}

pub(super) fn print0(p: &Probe, root: &str, files: &[&str]) -> Check {
    let expected: Vec<_> = files
        .iter()
        .map(|name| p.mount.join(root).join(PathBuf::from_iter(name.split('/'))))
        .collect();
    #[cfg(unix)]
    let expected = {
        use std::os::unix::ffi::OsStrExt;
        let mut expected = expected;
        let raw = p
            .mount
            .join(root)
            .join(std::ffi::OsStr::from_bytes(b"take \xff\n.exr"));
        write_mounted_file_with_readback(raw.clone(), b"raw frame", "raw Unix file", true)?;
        expected.push(raw);
        expected
    };
    let (process, pipe) = Process::search(p, root, &["--type", "f"])?;
    let bytes = drain(pipe)?;
    process.finish()?;
    let names: Vec<_> = expected
        .iter()
        .map(|path| path.as_os_str().as_encoded_bytes())
        .collect();
    check_nul(&bytes, &names)?;
    // Check every byte before passing the records to an external tool.
    let path = p.dir.join("paths.nul");
    fs::write(&path, bytes)?;
    #[cfg(unix)]
    {
        let mut stat = Command::new("xargs");
        stat.args(["-0", "stat"])
            .stdin(fs::File::open(path)?)
            .stdout(Stdio::null());
        Process::spawn(stat)?.finish()?;
    }
    #[cfg(windows)]
    for path in &expected {
        bounded_mounted_metadata(
            path.clone(),
            "stat native path",
            MOUNTED_WRITE_READBACK_TIMEOUT,
        )?;
    }
    p.record(
        "print0",
        json!({"files":expected.len(),"raw_unix":cfg!(unix)}),
    )
}

// Over one traversal batch. Long names fill the CLI pipe and diagnostics
// socket even on hosts with large buffers. Exit 6 proves overlap.
pub(super) const COUNT: usize = 4608;
fn name(i: usize) -> String {
    format!("frame-{i:04}-{:096}", 0)
}

fn pause(p: &Probe) -> Check<(Process, ChildStdout)> {
    let (process, mut pipe) = Process::search(p, "crowd", &["--relative", "--maxdepth", "1"])?;
    let pipe = run_bounded_mounted_io("first Find record", LIMIT, move || {
        let mut root = [0; 2];
        pipe.read_exact(&mut root)?;
        if &root != b".\0" {
            return Err(io::Error::other("invalid first Find record"));
        }
        Ok(pipe)
    })?;
    Ok((process, pipe))
}

pub(super) fn concurrent(p: &Probe) -> Check {
    let crowd = p.mount.join("crowd");
    let root = crowd.clone();
    run_bounded_mounted_io("create wide Find tree", LIMIT, move || {
        fs::create_dir(&root)?;
        for i in 0..COUNT {
            fs::create_dir(root.join(name(i)))?;
        }
        write_parented(root.join("z-old"), b"moving take")
    })?;
    let searches = [pause(p)?, pause(p)?];
    run_bounded_mounted_io(
        "rename between Find batches",
        MOUNTED_WRITE_READBACK_TIMEOUT,
        move || {
            fs::rename(crowd.join("z-old"), crowd.join("z-new"))?;
            if crowd.join("z-old").try_exists()? || fs::read(crowd.join("z-new"))? != b"moving take"
            {
                return Err(io::Error::other("rename did not preserve bytes"));
            }
            Ok(())
        },
    )?;
    p.find("busy", "crowd", &["--maxdepth", "0"], 6)?;
    for (process, pipe) in searches {
        let bytes = drain(pipe)?;
        process.finish()?;
        let mut records = bytes.split(|b| *b == 0);
        for i in 0..COUNT {
            if records.next() != Some(name(i).as_bytes()) {
                return Err(fail(format!("long Find lost or repeated frame {i}")));
            }
        }
        // The last entry may have been read on either side of the rename.
        if !matches!(records.next(), Some(b"z-old" | b"z-new"))
            || records.next() != Some(b"")
            || records.next().is_some()
        {
            return Err(fail("unexpected rename result or long Find count"));
        }
    }
    p.record("rename", json!({"completed":2, "paths_each":COUNT+2}))?;
    p.query(
        "reclaimed",
        "crowd",
        &["--name", "z-*"],
        &["z-new"],
        COUNT + 2,
    )?;
    Ok(())
}
