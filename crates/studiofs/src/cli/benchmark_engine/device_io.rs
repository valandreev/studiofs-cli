//! Whole-device Linux block statistics, sampled outside the timed workload.
use std::collections::BTreeMap;
use std::path::Path;

type Sample = BTreeMap<u64, (u64, u64)>;

pub(super) async fn capture() -> Option<Sample> {
    tokio::task::spawn_blocking(|| sample(Path::new("/sys/block")))
        .await
        .ok()?
}

fn sample(root: &Path) -> Option<Sample> {
    use std::fs;
    let mut devices = Sample::new();
    for (index, entry) in fs::read_dir(root).ok()?.enumerate() {
        // Bound work even on hosts with very large numbers of loop devices.
        if index >= 256 {
            return None;
        }
        let disk = entry.ok()?.path();
        if !disk.join("device").try_exists().ok()? {
            continue;
        }
        if fs::read_dir(disk.join("slaves"))
            .ok()?
            .next()
            .transpose()
            .ok()?
            .is_some()
        {
            continue;
        }
        // The sequence changes when a device name is recycled.
        let sequence = || {
            fs::read_to_string(disk.join("diskseq"))
                .ok()?
                .trim()
                .parse::<u64>()
                .ok()
        };
        let id = sequence()?;
        let stat = fs::read_to_string(disk.join("stat")).ok()?;
        let mut fields = stat.split_whitespace();
        let read = fields.nth(2)?.parse().ok()?;
        let written = fields.nth(3)?.parse().ok()?;
        if sequence()? != id || devices.insert(id, (read, written)).is_some() {
            return None;
        }
    }
    (!devices.is_empty()).then_some(devices)
}

pub(super) fn delta(before: Sample, after: Sample) -> Option<(u64, u64)> {
    if before.is_empty() || before.len() != after.len() {
        return None;
    }
    // Linux block statistics always count 512-byte sectors.
    before
        .into_iter()
        .try_fold((0u64, 0u64), |(read, written), (id, (r, w))| {
            let (end_r, end_w) = after.get(&id)?;
            Some((
                read.checked_add(end_r.checked_sub(r)?.checked_mul(512)?)?,
                written.checked_add(end_w.checked_sub(w)?.checked_mul(512)?)?,
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sfs1365_device_window_requires_complete_matching_counters() {
        let before = Sample::from([(2, (10, 20)), (3, (4, 5))]);
        let change = |after| delta(before.clone(), after);
        assert_eq!(change(before.clone()), Some((0, 0)));
        assert_eq!(
            change(Sample::from([(2, (11, 20)), (3, (5, 8))])),
            Some((1024, 1536))
        );
        assert_eq!(change(Sample::from([(2, (9, 20)), (3, (9, 8))])), None);
        assert_eq!(change(Sample::from([(2, (11, 20)), (4, (5, 8))])), None);
        assert_eq!(change(Sample::from([(2, (11, 20))])), None);
        assert_eq!(
            change(Sample::from([(2, (u64::MAX, 20)), (3, (4, 5))])),
            None
        );
        assert_eq!(delta(Sample::new(), Sample::new()), None);
    }

    #[test]
    fn sfs1365_device_sample_excludes_stacked_and_fails_closed() {
        use std::fs;
        let temp = studiofs_test_support::workspace_target_tempdir("device-window-");
        let root = temp.path();
        fs::create_dir_all(root.join("dm-0")).unwrap();
        fs::create_dir_all(root.join("disk/device")).unwrap();
        fs::create_dir_all(root.join("disk/slaves")).unwrap();
        let disk = root.join("disk");
        fs::write(disk.join("diskseq"), "12\n").unwrap();
        fs::write(disk.join("stat"), "1 2 3 4 5 6 7 8 9 10 11\n").unwrap();
        let valid = sample(root);
        fs::write(disk.join("stat"), "1 2").unwrap();
        let truncated = sample(root);
        assert_eq!(valid, Some(Sample::from([(12, (3, 7))])));
        assert_eq!(truncated, None);
    }
}
