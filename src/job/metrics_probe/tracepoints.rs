//! Kernel tracefs and tracepoint visibility checks for the native metrics probe.

use std::fs;
use std::path::{Path, PathBuf};

use super::{TracepointCapability, TracepointProbe, read_trimmed};

pub(super) fn probe_tracepoints() -> TracepointCapability {
    let tracing_root = find_tracing_root();
    let unprivileged_bpf_disabled =
        read_trimmed(Path::new("/proc/sys/kernel/unprivileged_bpf_disabled"));
    let Some(root) = tracing_root else {
        return TracepointCapability {
            tracing_root: None,
            available_events_readable: false,
            unprivileged_bpf_disabled,
            selected_tracepoints: selected_tracepoint_names()
                .iter()
                .map(|name| TracepointProbe {
                    name: (*name).to_string(),
                    available: false,
                    id: None,
                    note: Some("tracing filesystem is not visible".to_string()),
                })
                .collect(),
            note: Some(
                "no tracing filesystem found at /sys/kernel/tracing or /sys/kernel/debug/tracing"
                    .to_string(),
            ),
        };
    };

    let available_events_path = root.join("available_events");
    let available_events = fs::read_to_string(&available_events_path);
    let available_events_readable = available_events.is_ok();
    let available_events = available_events.unwrap_or_default();
    let selected_tracepoints = selected_tracepoint_names()
        .iter()
        .map(|name| probe_tracepoint(&root, &available_events, name))
        .collect::<Vec<_>>();
    let note = (!available_events_readable).then(|| {
        format!(
            "could not read {}; tracepoint IDs may still reveal partial capability",
            available_events_path.display()
        )
    });

    TracepointCapability {
        tracing_root: Some(root),
        available_events_readable,
        unprivileged_bpf_disabled,
        selected_tracepoints,
        note,
    }
}

fn find_tracing_root() -> Option<PathBuf> {
    [
        Path::new("/sys/kernel/tracing"),
        Path::new("/sys/kernel/debug/tracing"),
    ]
    .into_iter()
    .find(|path| path.is_dir())
    .map(Path::to_path_buf)
}

fn selected_tracepoint_names() -> [&'static str; 6] {
    [
        "syscalls/sys_enter_read",
        "syscalls/sys_exit_read",
        "block/block_rq_issue",
        "block/block_rq_complete",
        "net/net_dev_queue",
        "net/netif_receive_skb",
    ]
}

pub(super) fn probe_tracepoint(root: &Path, available_events: &str, name: &str) -> TracepointProbe {
    let event_name = name.replace('/', ":");
    let listed = available_events
        .lines()
        .any(|line| line.trim() == event_name);
    let id_path = root.join("events").join(name).join("id");
    let id = read_trimmed(&id_path).and_then(|value| value.parse::<u64>().ok());
    let available = listed || id.is_some();
    TracepointProbe {
        name: name.to_string(),
        available,
        id,
        note: (!available).then(|| {
            format!(
                "not found in available_events and no readable id at {}",
                id_path.display()
            )
        }),
    }
}
