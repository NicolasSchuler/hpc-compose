//! Linux `perf_event_open` hardware-counter capability probing and synthetic
//! measurement workload.

#![deny(unsafe_op_in_unsafe_fn, clippy::undocumented_unsafe_blocks)]

#[cfg(target_os = "linux")]
use std::path::Path;
use std::time::Duration;

#[cfg(target_os = "linux")]
use super::read_trimmed;
use super::{PerfEventOpenCapability, PerfMeasurement};

#[cfg(target_os = "linux")]
fn perf_event_paranoid_value() -> Option<String> {
    read_trimmed(Path::new("/proc/sys/kernel/perf_event_paranoid"))
}

#[cfg(target_os = "linux")]
pub(super) trait PerfEventSource {
    fn open_counter(
        &self,
        config: u64,
        group_fd: i32,
        disabled: bool,
    ) -> std::result::Result<i32, i32>;
}

#[cfg(target_os = "linux")]
struct LinuxPerfEventSource;

#[cfg(target_os = "linux")]
impl PerfEventSource for LinuxPerfEventSource {
    fn open_counter(
        &self,
        config: u64,
        group_fd: i32,
        disabled: bool,
    ) -> std::result::Result<i32, i32> {
        linux_perf::open_counter(config, group_fd, disabled)
    }
}

#[cfg(target_os = "linux")]
pub(super) fn probe_perf(duration: Duration) -> (PerfEventOpenCapability, Option<PerfMeasurement>) {
    probe_perf_with_source(&LinuxPerfEventSource, duration, perf_event_paranoid_value())
}

#[cfg(target_os = "linux")]
pub(super) fn probe_perf_with_source(
    source: &dyn PerfEventSource,
    duration: Duration,
    perf_event_paranoid: Option<String>,
) -> (PerfEventOpenCapability, Option<PerfMeasurement>) {
    let leader = match source.open_counter(linux_perf::PERF_COUNT_HW_CPU_CYCLES, -1, true) {
        Ok(fd) => fd,
        Err(errno) => {
            return (
                perf_unavailable_from_errno(errno, perf_event_paranoid, "CPU cycles counter"),
                None,
            );
        }
    };

    let instructions =
        match source.open_counter(linux_perf::PERF_COUNT_HW_INSTRUCTIONS, leader, false) {
            Ok(fd) => fd,
            Err(errno) => {
                linux_perf::close_fd(leader);
                return (
                    perf_unavailable_from_errno(errno, perf_event_paranoid, "instructions counter"),
                    None,
                );
            }
        };

    let measured = linux_perf::measure_group(leader, instructions, duration);
    linux_perf::close_fd(instructions);
    linux_perf::close_fd(leader);

    match measured {
        Ok(measurement) => (
            PerfEventOpenCapability {
                available: true,
                perf_event_paranoid,
                errno: None,
                errno_name: None,
                note: Some(
                    "opened grouped hardware counters for user-space cycles and instructions"
                        .to_string(),
                ),
            },
            Some(measurement),
        ),
        Err(errno) => (
            perf_unavailable_from_errno(errno, perf_event_paranoid, "counter read/ioctl"),
            None,
        ),
    }
}

#[cfg(not(target_os = "linux"))]
pub(super) fn probe_perf(
    _duration: Duration,
) -> (PerfEventOpenCapability, Option<PerfMeasurement>) {
    (
        PerfEventOpenCapability {
            available: false,
            perf_event_paranoid: None,
            errno: None,
            errno_name: None,
            note: Some("perf_event_open is only available on Linux".to_string()),
        },
        None,
    )
}

#[cfg(target_os = "linux")]
pub(super) fn perf_unavailable_from_errno(
    errno: i32,
    perf_event_paranoid: Option<String>,
    stage: &str,
) -> PerfEventOpenCapability {
    let errno_name = errno_name(errno).map(str::to_string);
    let note = match errno {
        libc::EACCES | libc::EPERM => format!(
            "perf_event_open denied while opening {stage}; check perf_event_paranoid or CAP_PERFMON"
        ),
        libc::ENOENT => format!("perf_event_open could not find the requested {stage} event"),
        libc::EOPNOTSUPP => format!("perf_event_open does not support the requested {stage} event"),
        libc::ENOSYS => "perf_event_open syscall is not available on this kernel".to_string(),
        libc::E2BIG => "perf_event_open rejected the perf_event_attr size".to_string(),
        _ => format!("perf_event_open failed while opening {stage}"),
    };
    PerfEventOpenCapability {
        available: false,
        perf_event_paranoid,
        errno: Some(errno),
        errno_name,
        note: Some(note),
    }
}

#[cfg(target_os = "linux")]
fn errno_name(errno: i32) -> Option<&'static str> {
    match errno {
        libc::EACCES => Some("EACCES"),
        libc::EPERM => Some("EPERM"),
        libc::ENOENT => Some("ENOENT"),
        libc::EOPNOTSUPP => Some("EOPNOTSUPP"),
        libc::ENOSYS => Some("ENOSYS"),
        libc::E2BIG => Some("E2BIG"),
        libc::EIO => Some("EIO"),
        _ => None,
    }
}

#[cfg(target_os = "linux")]
mod linux_perf {
    use std::io;
    use std::mem;
    use std::time::{Duration, Instant};

    use super::super::PerfMeasurement;

    pub(super) const PERF_COUNT_HW_CPU_CYCLES: u64 = 0;
    pub(super) const PERF_COUNT_HW_INSTRUCTIONS: u64 = 1;

    const PERF_TYPE_HARDWARE: u32 = 0;
    const PERF_FORMAT_TOTAL_TIME_ENABLED: u64 = 1 << 0;
    const PERF_FORMAT_TOTAL_TIME_RUNNING: u64 = 1 << 1;
    const PERF_FORMAT_GROUP: u64 = 1 << 3;
    const PERF_ATTR_DISABLED: u64 = 1 << 0;
    const PERF_ATTR_EXCLUDE_KERNEL: u64 = 1 << 5;
    const PERF_ATTR_EXCLUDE_HV: u64 = 1 << 6;
    const PERF_FLAG_FD_CLOEXEC: libc::c_ulong = 1 << 3;
    const PERF_IOC_FLAG_GROUP: libc::c_ulong = 1;
    const PERF_EVENT_IOC_ENABLE: libc::Ioctl = ioctl_none(b'$', 0);
    const PERF_EVENT_IOC_DISABLE: libc::Ioctl = ioctl_none(b'$', 1);
    const PERF_EVENT_IOC_RESET: libc::Ioctl = ioctl_none(b'$', 3);

    const fn ioctl_none(kind: u8, nr: u8) -> libc::Ioctl {
        (((kind as u64) << 8) | nr as u64) as libc::Ioctl
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct PerfEventAttr {
        type_: u32,
        size: u32,
        config: u64,
        sample_period_or_freq: u64,
        sample_type: u64,
        read_format: u64,
        flags: u64,
        wakeup_events_or_watermark: u32,
        bp_type: u32,
        config1: u64,
        config2: u64,
        branch_sample_type: u64,
        sample_regs_user: u64,
        sample_stack_user: u32,
        clockid: i32,
        sample_regs_intr: u64,
        aux_watermark: u32,
        sample_max_stack: u16,
        reserved_2: u16,
        aux_sample_size: u32,
        reserved_3: u32,
        sig_data: u64,
        config3: u64,
    }

    impl PerfEventAttr {
        fn hardware(config: u64, disabled: bool) -> Self {
            Self {
                type_: PERF_TYPE_HARDWARE,
                size: mem::size_of::<Self>() as u32,
                config,
                sample_period_or_freq: 0,
                sample_type: 0,
                read_format: PERF_FORMAT_GROUP
                    | PERF_FORMAT_TOTAL_TIME_ENABLED
                    | PERF_FORMAT_TOTAL_TIME_RUNNING,
                flags: if disabled { PERF_ATTR_DISABLED } else { 0 }
                    | PERF_ATTR_EXCLUDE_KERNEL
                    | PERF_ATTR_EXCLUDE_HV,
                wakeup_events_or_watermark: 0,
                bp_type: 0,
                config1: 0,
                config2: 0,
                branch_sample_type: 0,
                sample_regs_user: 0,
                sample_stack_user: 0,
                clockid: 0,
                sample_regs_intr: 0,
                aux_watermark: 0,
                sample_max_stack: 0,
                reserved_2: 0,
                aux_sample_size: 0,
                reserved_3: 0,
                sig_data: 0,
                config3: 0,
            }
        }
    }

    pub(super) fn open_counter(
        config: u64,
        group_fd: i32,
        disabled: bool,
    ) -> std::result::Result<i32, i32> {
        let mut attr = PerfEventAttr::hardware(config, disabled);
        // SAFETY: `attr` is a valid, initialized `#[repr(C)]` `perf_event_attr`
        // struct whose `size` field matches `mem::size_of::<PerfEventAttr>()` and
        // remains alive for the duration of `SYS_perf_event_open`.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_perf_event_open,
                &mut attr as *mut PerfEventAttr,
                0,
                -1,
                group_fd,
                PERF_FLAG_FD_CLOEXEC,
            )
        };
        if fd < 0 {
            Err(last_errno())
        } else {
            Ok(fd as i32)
        }
    }

    pub(super) fn measure_group(
        leader: i32,
        _instructions: i32,
        duration: Duration,
    ) -> std::result::Result<PerfMeasurement, i32> {
        if ioctl(leader, PERF_EVENT_IOC_RESET, PERF_IOC_FLAG_GROUP) < 0 {
            return Err(last_errno());
        }
        if ioctl(leader, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP) < 0 {
            return Err(last_errno());
        }
        let started = Instant::now();
        let iterations = run_probe_workload(duration);
        let elapsed_ns = started.elapsed().as_nanos();
        if ioctl(leader, PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP) < 0 {
            return Err(last_errno());
        }

        let mut values = [0_u64; 5];
        let expected = mem::size_of_val(&values);
        // SAFETY: `values` provides `expected` writable bytes properly aligned
        // for `u64`, and `leader` is a valid open perf_event file descriptor.
        let read_bytes =
            unsafe { libc::read(leader, values.as_mut_ptr().cast::<libc::c_void>(), expected) };
        if read_bytes < 0 {
            return Err(last_errno());
        }
        if read_bytes as usize != expected || values[0] < 2 {
            return Err(libc::EIO);
        }

        let cycles = values[3];
        let instructions = values[4];
        Ok(PerfMeasurement {
            cycles,
            instructions,
            elapsed_ns,
            time_enabled_ns: values[1],
            time_running_ns: values[2],
            ipc: (cycles > 0).then(|| instructions as f64 / cycles as f64),
            workload_iterations: iterations,
        })
    }

    fn run_probe_workload(duration: Duration) -> u64 {
        let started = Instant::now();
        let mut iterations = 0_u64;
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        loop {
            for _ in 0..1024 {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                std::hint::black_box(state);
                iterations = iterations.wrapping_add(1);
            }
            if duration.is_zero() || started.elapsed() >= duration {
                break;
            }
        }
        std::hint::black_box(state);
        iterations
    }

    fn ioctl(fd: i32, request: libc::Ioctl, arg: libc::c_ulong) -> i32 {
        // SAFETY: `fd` is a valid perf_event descriptor and `request` is one of
        // the `PERF_EVENT_IOC_*` ioctls taking a single scalar flag argument.
        unsafe { libc::ioctl(fd, request, arg) }
    }

    pub(super) fn close_fd(fd: i32) {
        // SAFETY: `fd` is an owned file descriptor returned by `open_counter`
        // and closed exactly once.
        unsafe {
            libc::close(fd);
        }
    }

    fn last_errno() -> i32 {
        io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO)
    }
}
