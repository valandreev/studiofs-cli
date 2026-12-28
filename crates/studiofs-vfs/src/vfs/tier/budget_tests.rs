use super::*;
const TB: u64 = 1_000_000_000_000;
fn step(hot: u64, unresolved: u64, draining: bool) -> Decision {
    decide(
        6 * TB,
        hot,
        unresolved,
        Duration::from_secs(1),
        Duration::from_secs(30),
        draining,
    )
}

#[test]
fn soft_band_drains_towards_target_and_stays_quiet_inside_band() {
    assert_eq!(step(76 * TB / 10, 0, false), Decision::Drain(19 * TB / 10));
    assert_eq!(step(66 * TB / 10, 0, false), Decision::Hold);
    assert_eq!(step(65 * TB / 10, 0, true), Decision::Drain(8 * TB / 10));
    assert_eq!(step(6 * TB, 0, false), Decision::Hold);
    assert_eq!(
        step(54 * TB / 10, TB / 10, false),
        Decision::RecallRoom(TB / 2)
    );
}

#[test]
fn uncertainty_is_reserved_and_never_a_reason_to_demote() {
    assert_eq!(step(65 * TB / 10, TB / 2, false), Decision::Refresh);
    assert_eq!(step(7 * TB, TB / 2, false), Decision::Drain(13 * TB / 10));
    assert_eq!(step(7 * TB, TB, false), Decision::Refresh);
    assert_eq!(step(55 * TB / 10, TB / 2, false), Decision::Hold);
}

#[test]
fn stale_disabled_and_overflow_fail_closed() {
    let age = Duration::from_secs(30);
    assert_eq!(decide(60, 76, 0, age, age, false), Decision::Refresh);
    assert_eq!(step(u64::MAX, 1, false), Decision::Refresh);
    assert_eq!(
        decide(0, 76, 0, Duration::ZERO, age, false),
        Decision::Refresh
    );
    assert_eq!(
        decide(u64::MAX, u64::MAX, 0, Duration::ZERO, age, false),
        Decision::Hold
    );
}

#[test]
fn drained_volume_has_room_for_selective_recall() {
    let mut hot = 76;
    let mut draining = false;
    for _ in 0..10 {
        match decide(60, hot, 0, Duration::ZERO, Duration::from_secs(1), draining) {
            Decision::Drain(n) => {
                hot -= n.min(5);
                draining = true;
            }
            Decision::RecallRoom(room) => {
                assert_eq!((hot, room), (57, 3));
                return;
            }
            _ => panic!("no selective recall capacity at {hot}"),
        }
    }
    panic!("budget did not converge")
}

#[test]
fn only_fresh_settled_remote_service_earns_credit() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(500);
    let mut sample = Observation {
        at: now,
        placement: Placement::Transitioned,
        restore: RestoreState::Absent,
        selected: Ok(true),
    };
    let classify = |s: &Observation, state| service(s, state, now, Duration::from_secs(60));
    assert_eq!(classify(&sample, History::Settled), Service::Remote);
    for state in [History::PendingOrUnknown, History::Restored] {
        assert_eq!(classify(&sample, state), Service::Unresolved);
    }
    for restore in [
        RestoreState::Pending,
        RestoreState::DeadlinePassed,
        RestoreState::Temporary(now),
        RestoreState::Unknown,
    ] {
        sample.restore = restore;
        assert_eq!(classify(&sample, History::Settled), Service::Unresolved);
    }
    sample.restore = RestoreState::Temporary(now + Duration::from_secs(20));
    assert_eq!(classify(&sample, History::Restored), Service::Hot);
    sample.restore = RestoreState::Absent;
    sample.at = now - Duration::from_secs(60);
    assert_eq!(classify(&sample, History::Settled), Service::Unresolved);
    sample.at = now + Duration::from_secs(1);
    assert_eq!(classify(&sample, History::Settled), Service::Unresolved);
    sample.at = now;
    sample.placement = Placement::Standard;
    assert_eq!(classify(&sample, History::Settled), Service::Hot);
    assert_eq!(
        classify(&sample, History::PendingOrUnknown),
        Service::Unresolved
    );
    sample.placement = Placement::Unknown;
    assert_eq!(classify(&sample, History::Settled), Service::Unresolved);
}
