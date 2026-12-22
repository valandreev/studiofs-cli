//! What one icon says about all mounted volumes.
use std::fmt::Write as _;

/// Windows stores 128 UTF-16 units including the terminator.
#[cfg(any(windows, test))]
const NATIVE_TOOLTIP_MAX_UTF16: usize = 127;
const NAME_MAX_CHARS: usize = 32;
/// A longer list does not fit on a small screen.
const MAX_LINES: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TrayPulseMode {
    Booting,
    Unavailable,
    Idle,
    Active,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TrayActivity {
    pub(super) mode: TrayPulseMode,
    pub(super) pending_upload_bytes: Option<u64>,
    pub(super) reason: Option<&'static str>,
}

impl TrayActivity {
    pub(super) const fn new(mode: TrayPulseMode) -> Self {
        Self {
            mode,
            pending_upload_bytes: None,
            reason: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MountStatus {
    pub(super) volume: String,
    pub(super) activity: TrayActivity,
}

/// Pending work on one volume outweighs everything else. Only fresh confirmation
/// for every volume gives the flag.
pub(super) fn combined_mode(mounts: &[MountStatus]) -> TrayPulseMode {
    let is = |mode| move |mount: &MountStatus| mount.activity.mode == mode;
    if mounts.iter().any(is(TrayPulseMode::Active)) {
        TrayPulseMode::Active
    } else if !mounts.is_empty() && mounts.iter().all(is(TrayPulseMode::Idle)) {
        TrayPulseMode::Idle
    } else {
        TrayPulseMode::Unavailable
    }
}

/// The combined state, then one line per volume. Volumes that need attention come
/// first.
pub(super) fn tooltip(mounts: &[MountStatus]) -> String {
    let mut text = headline(mounts).to_owned();
    let mut sorted: Vec<_> = mounts.iter().collect();
    sorted.sort_by_key(|mount| {
        let rank = match mount.activity.mode {
            TrayPulseMode::Active => 0,
            TrayPulseMode::Unavailable => 1,
            TrayPulseMode::Booting => 2,
            TrayPulseMode::Idle => 3,
        };
        (rank, &mount.volume)
    });
    for mount in sorted.iter().take(MAX_LINES) {
        // Writing to a string cannot fail.
        let _ = write!(
            text,
            "\n{}: {}",
            short_name(&mount.volume),
            describe(mount.activity)
        );
    }
    if let Some(more) = sorted.len().checked_sub(MAX_LINES).filter(|more| *more > 0) {
        let _ = write!(text, "\n{more} more in the dashboard");
    }
    text
}

/// For a host that would cut a longer text in the middle of a state.
#[cfg(any(windows, test))]
pub(super) fn native_tooltip(mounts: &[MountStatus]) -> String {
    let text = tooltip(mounts);
    if text.encode_utf16().count() <= NATIVE_TOOLTIP_MAX_UTF16 {
        text
    } else {
        format!(
            "{}\n{} volumes, see the dashboard",
            headline(mounts),
            mounts.len()
        )
    }
}

fn headline(mounts: &[MountStatus]) -> &'static str {
    match combined_mode(mounts) {
        TrayPulseMode::Active => "StudioFS: changes pending; keep this computer on",
        TrayPulseMode::Idle => "StudioFS: all changes synchronized; safe to shut down",
        TrayPulseMode::Unavailable | TrayPulseMode::Booting => "StudioFS: sync unconfirmed",
    }
}

fn describe(activity: TrayActivity) -> String {
    let mut text = match activity.mode {
        TrayPulseMode::Booting => "starting",
        TrayPulseMode::Unavailable => "sync unconfirmed",
        TrayPulseMode::Idle => "synchronized",
        TrayPulseMode::Active => "changes pending",
    }
    .to_owned();
    if let Some(bytes) = activity.pending_upload_bytes {
        let _ = write!(text, " ({} left)", format_bytes(bytes));
    }
    let reason = activity.reason.or_else(|| {
        (activity.mode == TrayPulseMode::Unavailable).then_some("status unavailable, check mount")
    });
    if let Some(reason) = reason {
        let _ = write!(text, "; {reason}");
    }
    text
}

fn short_name(name: &str) -> String {
    if name.chars().count() <= NAME_MAX_CHARS {
        return name.to_owned();
    }
    let mut short: String = name.chars().take(NAME_MAX_CHARS - 1).collect();
    short.push('\u{2026}');
    short
}

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;

    if bytes == 0 {
        "0".to_string()
    } else if bytes >= GB {
        format!("{:.1}GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{}MB", bytes / MB)
    } else if bytes >= KB {
        format!("{}KB", bytes / KB)
    } else {
        format!("{bytes}B")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use TrayPulseMode::{Active, Booting, Idle, Unavailable};

    fn mounts(modes: &[TrayPulseMode]) -> Vec<MountStatus> {
        modes
            .iter()
            .enumerate()
            .map(|(index, mode)| MountStatus {
                volume: format!("volume-{index}"),
                activity: TrayActivity::new(*mode),
            })
            .collect()
    }

    #[test]
    fn combined_state_needs_every_volume_for_the_flag_and_one_for_red() {
        let cases: [(&[TrayPulseMode], TrayPulseMode); 11] = [
            (&[], Unavailable),
            (&[Idle], Idle),
            (&[Active], Active),
            (&[Unavailable], Unavailable),
            (&[Booting], Unavailable),
            (&[Idle, Idle, Idle], Idle),
            (&[Idle, Active, Idle], Active),
            (&[Unavailable, Booting, Active], Active),
            (&[Idle, Unavailable], Unavailable),
            (&[Idle, Booting], Unavailable),
            (&[Unavailable, Unavailable], Unavailable),
        ];
        for (modes, expected) in cases {
            assert_eq!(combined_mode(&mounts(modes)), expected, "{modes:?}");
        }
    }

    #[test]
    fn combined_state_follows_a_removed_volume() {
        let mut mounts = mounts(&[Idle, Active, Unavailable]);
        assert_eq!(combined_mode(&mounts), Active);
        mounts.remove(1);
        assert_eq!(combined_mode(&mounts), Unavailable);
        mounts.remove(1);
        assert_eq!(combined_mode(&mounts), Idle);
    }

    #[test]
    fn tooltip_lists_every_volume_with_the_urgent_ones_first() {
        let mut mounts = mounts(&[Idle, Booting, Unavailable, Active, Active]);
        for (mount, name) in mounts
            .iter_mut()
            .zip(["archive", "backup", "clips", "projects", "media"])
        {
            mount.volume = name.into();
        }
        mounts[0].activity.reason = Some("catching up with shared changes");
        mounts[3].activity.pending_upload_bytes = Some(42 * 1024 * 1024);
        mounts[3].activity.reason = Some("retrying uploads, check network");
        assert_eq!(
            tooltip(&mounts),
            "StudioFS: changes pending; keep this computer on\n\
             media: changes pending\n\
             projects: changes pending (42MB left); retrying uploads, check network\n\
             clips: sync unconfirmed; status unavailable, check mount\n\
             backup: starting\n\
             archive: synchronized; catching up with shared changes"
        );
    }

    #[test]
    fn tooltip_promises_a_safe_shutdown_only_for_all_volumes() {
        for (modes, safe) in [
            (&[Idle, Idle][..], true),
            (&[Idle, Unavailable], false),
            (&[Idle, Booting], false),
            (&[Idle, Active], false),
        ] {
            assert_eq!(
                tooltip(&mounts(modes)).contains("safe to shut down"),
                safe,
                "{modes:?}"
            );
        }
    }

    #[test]
    fn tooltip_stays_readable_with_long_names_and_many_volumes() {
        let mut many = mounts(&[Idle; MAX_LINES + 3]);
        many[MAX_LINES + 2] = MountStatus {
            volume: "\u{1F408}".repeat(60),
            activity: TrayActivity::new(Active),
        };
        let text = tooltip(&many);
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), MAX_LINES + 2);
        assert_eq!(
            lines[1],
            format!("{}\u{2026}: changes pending", "\u{1F408}".repeat(31))
        );
        assert_eq!(lines[MAX_LINES + 1], "3 more in the dashboard");
    }

    #[test]
    fn native_tooltip_never_cuts_a_state() {
        let one = mounts(&[Idle]);
        assert_eq!(native_tooltip(&one), tooltip(&one));
        let mut many = mounts(&[Unavailable; 9]);
        many[8].activity.mode = Active;
        let text = native_tooltip(&many);
        assert_eq!(
            text,
            "StudioFS: changes pending; keep this computer on\n9 volumes, see the dashboard"
        );
        assert!(text.encode_utf16().count() <= NATIVE_TOOLTIP_MAX_UTF16);
    }

    #[test]
    fn pending_bytes_have_a_readable_unit() {
        for (bytes, expected) in [
            (0, "0"),
            (512, "512B"),
            (1536, "1KB"),
            (3 * 1024 * 1024, "3MB"),
            (7 * 1024 * 1024 * 1024, "7.0GB"),
        ] {
            assert_eq!(format_bytes(bytes), expected);
        }
    }
}
