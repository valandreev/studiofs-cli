//! macOS-specific host statistics for the shared memory sampler.
use std::mem::MaybeUninit;
pub(super) use studiofs_bridge::memory_sampler::SystemMemorySampler;

/// Page counts the kernel can hand to file data without compressing or
/// swapping anonymous memory.
#[derive(Clone, Copy, Debug)]
struct ReclaimablePages {
    free: u64,
    speculative: u64,
    inactive: u64,
}

/// Bytes available for kernel file caching.
///
/// `sysinfo` subtracts compressor pages from this sum and saturates to zero on
/// ordinary Macs with an active compressor, which would disable kernel caching
/// for every file. Compressed anonymous memory does not occupy the reclaimable
/// queues, so it is not subtracted here. Purgeable pages are excluded because
/// they are also counted in the active/inactive queues.
fn reclaimable_bytes(pages: ReclaimablePages, page_size: u64) -> u64 {
    pages
        .free
        .saturating_add(pages.speculative)
        .saturating_add(pages.inactive)
        .saturating_mul(page_size)
}

/// Host VM statistics through `host_statistics64`, reusing one host port.
struct HostMemory {
    host: libc::mach_port_t,
    page_size: u64,
}

impl HostMemory {
    fn new() -> Option<Self> {
        // SAFETY: `mach_host_self` takes no arguments and returns this task's
        // host name port; the sampler keeps it for its lifetime like `sysinfo`.
        #[expect(
            deprecated,
            reason = "libc defers Mach host APIs to mach2; one host-port lookup does not justify a new dependency"
        )]
        let host = unsafe { libc::mach_host_self() };
        // SAFETY: `sysconf` reads a process-wide constant and has no pointer arguments.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page_size = u64::try_from(page_size).ok().filter(|size| *size > 0)?;
        // `MACH_PORT_NULL` is declared as `i32` while ports are `u32`.
        (host != libc::MACH_PORT_NULL as libc::mach_port_t).then_some(Self { host, page_size })
    }

    fn sample(&self) -> Option<u64> {
        let mut stats = MaybeUninit::<libc::vm_statistics64>::zeroed();
        let mut count = libc::HOST_VM_INFO64_COUNT;
        // SAFETY: `stats` is a writable `vm_statistics64` and `count` is its
        // size in `integer_t` words; the kernel writes at most `count` words.
        let status = unsafe {
            libc::host_statistics64(
                self.host,
                libc::HOST_VM_INFO64,
                stats.as_mut_ptr().cast(),
                &mut count,
            )
        };
        if status != libc::KERN_SUCCESS {
            return None;
        }
        // SAFETY: the buffer was zero-initialized, every field is an integer,
        // and a successful call wrote a valid prefix.
        let stats = unsafe { stats.assume_init() };
        Some(reclaimable_bytes(
            ReclaimablePages {
                free: u64::from(stats.free_count),
                speculative: u64::from(stats.speculative_count),
                inactive: u64::from(stats.inactive_count),
            },
            self.page_size,
        ))
    }
}

/// Sample host RAM once on the caller, then keep sampling on a worker.
///
/// The first measurement is published before the mount serves callbacks,
/// so early opens do not inherit a startup fallback for their lifetime.
pub(super) fn system() -> SystemMemorySampler {
    match HostMemory::new() {
        Some(host) => SystemMemorySampler::started(move || host.sample()),
        None => {
            tracing::error!(
                "macFUSE host memory statistics are unavailable; read-only opens use direct I/O"
            );
            SystemMemorySampler::started(|| None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reclaimable_bytes_ignore_compressor_occupancy() {
        // Counts captured from a 16 GiB Mac where `sysinfo` reported zero:
        // free 9412, inactive 246247, purgeable 15619, compressor 298047.
        let pages = ReclaimablePages {
            free: 9412,
            speculative: 1497,
            inactive: 246_247,
        };

        assert_eq!(
            reclaimable_bytes(pages, 16 * 1024),
            (9412 + 1497 + 246_247) * 16 * 1024
        );
    }

    #[test]
    fn reclaimable_bytes_saturate_instead_of_overflowing() {
        let pages = ReclaimablePages {
            free: u64::MAX,
            speculative: 1,
            inactive: 1,
        };

        assert_eq!(reclaimable_bytes(pages, 16 * 1024), u64::MAX);
    }

    #[test]
    #[ignore = "requires a macOS host with nonzero reclaimable memory"]
    fn host_memory_reports_nonzero_reclaimable_bytes() {
        let host = HostMemory::new().expect("host statistics port");

        assert!(host.sample().is_some_and(|bytes| bytes > 0));
    }
}
