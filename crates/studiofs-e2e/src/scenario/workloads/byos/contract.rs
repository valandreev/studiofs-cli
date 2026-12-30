use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    Seed,
    Connect,
    DiscoverPeer,
    Attached,
    Read,
    Seek,
    Copy,
    Proxy,
    Published,
    Replace,
    Maintenance,
    Disconnect,
    Detached,
    OldHandle,
    Copies,
    Reconnect,
    Reattached,
    FreshRead,
    Cleanup,
}
pub(super) use Step::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Binding {
    pub(super) id: u128,
    pub(super) generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Observation {
    Pending,
    Done,
    Peers(Binding, Binding),
    Bytes([u8; 32]),
    Ordinary([u8; 32], [u8; 32]),
    AbsentOnBoth,
    Denied,
}

pub(super) fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub(super) fn source(version: u8) -> Vec<u8> {
    (0..131_103u32)
        .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8 ^ version)
        .collect()
}

pub(super) fn read_and_export(
    input: &mut (impl std::io::Read + std::io::Seek),
    step: Step,
    mut output: impl std::io::Write,
) -> std::io::Result<Observation> {
    use std::io::{Error, SeekFrom};
    let (offset, len) = match step {
        Read | FreshRead | Copy => (0, 131_103),
        Seek => (65529, 38),
        Proxy => (0, 4096),
        _ => return Err(Error::other("unexpected file operation")),
    };
    input.seek(SeekFrom::Start(offset))?;
    let mut bytes = vec![0; len];
    input.read_exact(&mut bytes)?;
    if matches!(step, Read | FreshRead | Copy) && input.read(&mut [0])? != 0 {
        return Err(Error::other("unexpected trailing bytes"));
    }
    if matches!(step, Copy | Proxy) {
        output.write_all(&bytes)?;
        output.flush()?;
        Ok(Observation::Done)
    } else {
        Ok(Observation::Bytes(digest(&bytes)))
    }
}

pub(super) fn exercise(
    endpoint: SocketAddr,
    budget: Duration,
    mut probe: impl FnMut(Step, Instant) -> Result<Observation, &'static str>,
) -> Result<(), String> {
    if !endpoint.ip().is_loopback() || endpoint.port() == 0 {
        return Err("expected a bound loopback fixture".into());
    }
    let original = source(1);
    let full = digest(&original);
    let proxy = digest(&original[..4096]);
    let range = digest(&original[65529..65567]);
    let replacement = digest(&source(2));
    let mut first = None;
    // Only observations may be retried. The adapter must bound each child
    // operation by the supplied deadline, including potentially blocking IO.
    let mut run = |step| -> Result<(), String> {
        let start = Instant::now();
        let deadline = start.checked_add(budget).ok_or("invalid timeout")?;
        let mut attempts = 0;
        let observed = loop {
            attempts += 1;
            let result = probe(step, deadline)
                .map_err(|_| format!("{step:?} probe failed on attempt {attempts}"))?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!("{step:?} timeout after {attempts} attempts"));
            }
            if result != Observation::Pending
                || !matches!(step, Attached | Published | Detached | Reattached)
            {
                break result;
            }
            std::thread::park_timeout(remaining.min(Duration::from_millis(50)));
            if Instant::now() >= deadline {
                return Err(format!("{step:?} timeout after {attempts} attempts"));
            }
        };
        use Observation::*;
        let valid = match (step, observed) {
            (Attached, Peers(a, b)) if a == b && a.id != 0 && a.generation != 0 => {
                first = Some(a);
                true
            }
            (Reattached, Peers(a, b)) => {
                a == b
                    && a.id != 0
                    && first.is_some_and(|old| old.id != a.id && old.generation < a.generation)
            }
            (Read, Bytes(value)) => value == full,
            (Seek, Bytes(value)) => value == range,
            (FreshRead, Bytes(value)) => value == replacement,
            (Replace, Bytes(value)) => value == digest(&source(3)),
            (Published | Copies, Ordinary(copy, preview)) => copy == full && preview == proxy,
            (Detached, AbsentOnBoth)
            | (OldHandle, Denied)
            | (
                Seed | Connect | DiscoverPeer | Copy | Proxy | Disconnect | Reconnect | Maintenance
                | Cleanup,
                Done,
            ) => true,
            _ => false,
        };
        if valid {
            Ok(())
        } else {
            Err(format!(
                "{step:?} unexpected {observed:?} after {attempts} attempts"
            ))
        }
    };
    let result = [
        Seed,
        Connect,
        DiscoverPeer,
        Attached,
        Read,
        Seek,
        Copy,
        Proxy,
        Published,
        Replace,
        Disconnect,
        Detached,
        OldHandle,
        Copies,
        Reconnect,
        Reattached,
        OldHandle,
        FreshRead,
        Maintenance,
    ]
    .into_iter()
    .try_for_each(&mut run);
    match (result, run(Cleanup)) {
        (Err(primary), Err(cleanup)) => Err(format!("{primary}, also {cleanup}")),
        (result, cleanup) => result.and(cleanup),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Observation::*;

    const FIRST: Binding = Binding {
        id: 1,
        generation: 1,
    };
    const NEXT: Binding = Binding {
        id: 2,
        generation: 2,
    };

    fn sample(step: Step) -> Observation {
        let data = source(1);
        match step {
            Attached => Peers(FIRST, FIRST),
            Read => Bytes(digest(&data)),
            Seek => Bytes(digest(&data[65529..65567])),
            Published | Copies => Ordinary(digest(&data), digest(&data[..4096])),
            Detached => AbsentOnBoth,
            OldHandle => Denied,
            Reattached => Peers(NEXT, NEXT),
            FreshRead => Bytes(digest(&source(2))),
            Replace => Bytes(digest(&source(3))),
            _ => Done,
        }
    }

    fn simulate(mut observe: impl FnMut(Step) -> Observation) -> Result<(), String> {
        exercise(
            "127.0.0.1:9000".parse().unwrap(),
            Duration::from_secs(2),
            |step, _| Ok(observe(step)),
        )
    }

    #[test]
    fn byos_contract_orders_actions_without_replaying_mutations() {
        let mut steps = vec![];
        simulate(|step| {
            steps.push(step);
            if step == Attached && steps.len() == 4 {
                Pending
            } else {
                sample(step)
            }
        })
        .unwrap();
        assert_eq!(
            steps,
            [
                Seed,
                Connect,
                DiscoverPeer,
                Attached,
                Attached,
                Read,
                Seek,
                Copy,
                Proxy,
                Published,
                Replace,
                Disconnect,
                Detached,
                OldHandle,
                Copies,
                Reconnect,
                Reattached,
                OldHandle,
                FreshRead,
                Maintenance,
                Cleanup
            ]
        );
    }

    #[test]
    fn byos_contract_rejects_stale_or_incomplete_evidence() {
        for (bad, value) in [
            (Attached, Peers(FIRST, NEXT)),
            (Read, Bytes([0; 32])),
            (Seek, Bytes([0; 32])),
            (Published, Done),
            (Replace, Bytes([0; 32])),
            (Maintenance, Pending),
            (Detached, Done),
            (OldHandle, Done),
            (Copies, Done),
            (Reattached, Peers(FIRST, FIRST)),
            (FreshRead, Bytes(digest(&source(1)))),
            (Connect, Pending),
            (Cleanup, Pending),
        ] {
            let mut last = None;
            let error = simulate(|step| {
                last = Some(step);
                if step == bad { value } else { sample(step) }
            })
            .unwrap_err();
            assert_eq!(last, Some(Cleanup));
            assert!(error.contains(&format!("{bad:?}")), "{error}");
        }
    }

    #[test]
    fn byos_contract_limits_endpoint_and_waits() {
        for address in ["192.0.2.1:9000", "127.0.0.1:0"] {
            assert!(
                exercise(
                    address.parse().unwrap(),
                    Duration::from_secs(1),
                    |_, _| panic!()
                )
                .unwrap_err()
                .contains("loopback")
            );
        }
        let mut calls = vec![];
        let error = exercise(
            "[::1]:9000".parse().unwrap(),
            Duration::from_millis(5),
            |step, _| {
                calls.push(step);
                Ok(if step == Attached { Pending } else { Done })
            },
        )
        .unwrap_err();
        assert!(
            error.contains("Attached") && error.contains("timeout"),
            "{error}"
        );
        assert_eq!(calls.last(), Some(&Cleanup));
    }

    #[test]
    fn byos_contract_reads_and_exports_from_same_open_file() {
        let data = source(1);
        let mut file = std::io::Cursor::new(&data);
        for step in [Read, Seek, Copy, Proxy] {
            let mut output = Vec::new();
            assert_eq!(
                read_and_export(&mut file, step, &mut output).unwrap(),
                sample(step)
            );
            match step {
                Copy => assert_eq!(output, data),
                Proxy => assert_eq!(output, &data[..4096]),
                _ => assert!(output.is_empty()),
            }
        }
        assert!(read_and_export(&mut std::io::Cursor::new([1]), Seek, std::io::sink()).is_err());
    }

    #[test]
    fn byos_contract_keeps_both_failures_without_raw_output() {
        let error = exercise(
            "127.0.0.1:9000".parse().unwrap(),
            Duration::from_secs(1),
            |_, _| Err("raw output"),
        )
        .unwrap_err();
        assert!(
            error.contains("Seed") && error.contains("Cleanup") && !error.contains("raw output")
        );
    }
}
